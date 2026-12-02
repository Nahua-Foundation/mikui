//! Поиск подстроки по сырым байтам сообщения.
//!
//! Одно условие из запроса — одна игла; как запрос делится на условия, знает
//! [`super::query`], а этот модуль отвечает за то, как ОДНА игла ищется в одном
//! куске байт.
//!
//! Смысл в том, чтобы не декодировать тело в UTF-8 и ничего не аллоцировать:
//! фильтр прогоняется по всему буферу на каждое изменение запроса, и любая
//! аллокация на сообщение здесь превращается в десятки тысяч аллокаций.
//!
//! Поэтому запрос готовится один раз — в [`Needle`], — а дальше по сообщениям
//! ходит уже разобранная игла, которая знает свой режим и не выбирает его
//! заново на каждом стоге.
//!
//! Вторая забота иглы — ПРОБЕЛЫ. Тело показывается отформатированным, с
//! отступами и переносами, а лежит оно сжатым: скопированный из модалки
//! `"key": "value",` в сыром теле выглядит как `"key":"value",` и буквально не
//! находится. Расхождение неочевидное и целиком наше: пользователь искал ровно
//! то, что видел. Поэтому у иглы есть второй, «нежёсткий» вид — см. [`Loose`].

use memchr::memmem;

/// Края, к которым условие привязано: `^` и `$` из запроса.
///
/// Край — это край ТОГО КУСКА, в котором идёт поиск, а не всего сообщения:
/// ключа целиком, одного имени или значения заголовка, тела целиком. Иначе
/// `^` в поиске по заголовкам нечему было бы соответствовать — заголовки не
/// лежат одной строкой.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Anchors {
    pub start: bool,
    pub end: bool,
}

/// Подготовленный поисковый запрос.
///
/// Режим выбирается один раз при разборе запроса, а не на каждом сообщении:
/// от него зависит, каким алгоритмом идти, и решать это внутри цикла по
/// десяткам тысяч тел значило бы платить за один и тот же вывод многократно.
pub struct Needle {
    exact: Exact,
    /// Тот же запрос, но с пробелами JSON на правах необязательных. `None` —
    /// пробелам в этом запросе взяться неоткуда, и второй проход был бы
    /// повторением первого.
    loose: Option<Loose>,
    anchors: Anchors,
}

/// Буквальный поиск — тот, что был здесь всегда.
enum Exact {
    /// Пустое условие совпадает всегда.
    ///
    /// Разбор запроса такого условия не выдаёт — огрызок вроде `!` он
    /// отбрасывает целиком, — но байтовые пути ниже начинаются с `needle[0]`,
    /// и ветка остаётся тем, чем была: страховкой от пустой иглы, а не
    /// рабочим режимом.
    Empty,
    Sensitive(Vec<u8>),
    /// Игла целиком ASCII: работает быстрый байтовый путь.
    ///
    /// Он корректен и на UTF-8-стогах, а не только на ASCII: все байты
    /// многобайтовой последовательности `>= 0x80`, поэтому ASCII-байт никогда
    /// не встречается ВНУТРИ символа и байтовое совпадение не может оказаться
    /// обрывком чужой буквы.
    AsciiInsensitive(Vec<u8>),
    /// В игле есть не-ASCII: складывать регистр придётся по символам.
    ///
    /// Храним символами, а не байтами, потому что фолдинг посимвольный, и
    /// раскладывать UTF-8 обратно на каждом сравнении было бы лишней работой.
    UnicodeInsensitive(Vec<char>),
}

impl Needle {
    pub fn new(text: &str, case_sensitive: bool, anchors: Anchors) -> Self {
        let exact = if text.is_empty() {
            Exact::Empty
        } else if case_sensitive {
            Exact::Sensitive(text.as_bytes().to_vec())
        } else if text.is_ascii() {
            Exact::AsciiInsensitive(text.as_bytes().to_vec())
        } else {
            Exact::UnicodeInsensitive(text.chars().collect())
        };
        Self {
            loose: Loose::compile(text, case_sensitive),
            exact,
            anchors,
        }
    }

    /// `#[inline]` здесь не украшение: иглу вызывают через замыкание из
    /// [`super::query`], и без подсказки вызов не раскрывается в цикл по
    /// буферу. Замерено — полмиллисекунды на пятьдесят тысяч сообщений, то
    /// есть треть всей стоимости обычного запроса.
    #[inline]
    pub fn matches(&self, haystack: &[u8]) -> bool {
        if self.exact.matches(haystack, self.anchors) {
            return true;
        }
        // Нежёсткий проход — ТОЛЬКО на промахе буквального. Так запрос, который
        // и так находится, не платит за него ничего, и ни одно совпадение,
        // работавшее раньше, не может пропасть: буквальный путь остался первым
        // и нетронутым.
        self.loose
            .as_ref()
            .is_some_and(|loose| loose.matches(haystack, self.anchors))
    }
}

impl Exact {
    /// Поиск без якорей — тот самый горячий путь, по которому идёт почти
    /// каждое условие.
    ///
    /// Отдельной функцией, а не веткой в общем `match`: с якорями вариантов
    /// вчетверо больше, и сложенные в одно тело они перестают помещаться в
    /// порог инлайна. Это стоило замеренных полутора миллисекунд на буфер в
    /// пятьдесят тысяч сообщений — ровно на ровном месте, потому что работа
    /// при этом не менялась.
    #[inline]
    fn contains(&self, haystack: &[u8]) -> bool {
        match self {
            Exact::Empty => true,
            // SIMD-ускоренный путь.
            Exact::Sensitive(n) => n.len() <= haystack.len() && memmem::find(haystack, n).is_some(),
            Exact::AsciiInsensitive(n) => ascii_contains(haystack, n),
            Exact::UnicodeInsensitive(n) => unicode_contains(haystack, n),
        }
    }

    fn matches(&self, haystack: &[u8], anchors: Anchors) -> bool {
        if !anchors.start && !anchors.end {
            return self.contains(haystack);
        }
        match self {
            Exact::Empty => true,
            Exact::Sensitive(n) => match (anchors.start, anchors.end) {
                (true, false) => haystack.starts_with(n),
                (false, true) => haystack.ends_with(n),
                _ => haystack == n.as_slice(),
            },
            Exact::AsciiInsensitive(n) => match (anchors.start, anchors.end) {
                (true, false) => {
                    edge(haystack, n.len(), true).is_some_and(|e| e.eq_ignore_ascii_case(n))
                }
                (false, true) => {
                    edge(haystack, n.len(), false).is_some_and(|e| e.eq_ignore_ascii_case(n))
                }
                _ => haystack.eq_ignore_ascii_case(n),
            },
            Exact::UnicodeInsensitive(n) => unicode_anchored(haystack, n, anchors),
        }
    }
}

/// Ровно `len` байт с нужного края. `None` — их там столько нет.
fn edge(haystack: &[u8], len: usize, start: bool) -> Option<&[u8]> {
    if len > haystack.len() {
        return None;
    }
    Some(match start {
        true => &haystack[..len],
        false => &haystack[haystack.len() - len..],
    })
}

/// Знаки, вокруг которых JSON-форматирование ставит пробелы по своему
/// усмотрению. Всё расхождение между показанным телом и лежащим в топике — в
/// них: `"key": "value",` против `"key":"value",`.
const STRUCTURAL: [char; 6] = ['{', '}', '[', ']', ':', ','];

/// Запрос, в котором пробелы вокруг знаков JSON объявлены необязательными.
///
/// Работает в обе стороны, и это главное. Скопированный из модалки
/// `"key": "value"` находится в сжатом теле, потому что пробел после `:` стал
/// необязательным; набранный руками `"key":"value"` находится в отформатированном
/// теле, потому что необязательный пробел разрешён и там, где в запросе его не
/// было. Одно правило вместо двух: пробел между кусками запроса и пробел в
/// стоге равноправны.
///
/// Чего это правило НЕ касается — содержимого строковых литералов. `"hello
/// world"` ищется как есть, вместе со своим пробелом: пробел внутри строки
/// JSON значащий, и склеивать по нему `"helloworld"` было бы уже не поиском, а
/// догадкой. Поэтому запрос разбирается с оглядкой на кавычки.
struct Loose {
    /// Первый кусок — всегда текст. По нему идёт быстрый отсев кандидатов,
    /// прежде чем проверять остальное.
    head: String,
    pieces: Vec<Piece>,
    sensitive: bool,
}

enum Piece {
    Text(String),
    /// Пробелы. `required` — был ли пробел в самом запросе ВНЕ знаков JSON;
    /// тогда он обязателен, иначе `hello world` находило бы `helloworld`.
    Gap {
        required: bool,
    },
}

impl Loose {
    /// `None` — пробелам в этом запросе взяться неоткуда, и второй проход был
    /// бы точным повторением первого.
    fn compile(text: &str, sensitive: bool) -> Option<Self> {
        let mut pieces: Vec<Piece> = Vec::new();
        let mut current = String::new();
        let mut in_string = false;
        let mut escaped = false;

        for c in text.chars() {
            // Внутри строкового литерала всё буквально, включая пробелы и
            // запятые. Закрывающая кавычка — только неэкранированная.
            if in_string {
                current.push(c);
                if escaped {
                    escaped = false;
                } else if c == '\\' {
                    escaped = true;
                } else if c == '"' {
                    in_string = false;
                }
                continue;
            }
            if c == '"' {
                in_string = true;
                current.push(c);
            } else if c.is_whitespace() {
                flush(&mut current, &mut pieces);
                push_gap(&mut pieces, true);
            } else if STRUCTURAL.contains(&c) {
                flush(&mut current, &mut pieces);
                // Пробел разрешён с обеих сторон знака — и когда его в запросе
                // не было тоже. Ровно это и делает правило двусторонним.
                push_gap(&mut pieces, false);
                pieces.push(Piece::Text(c.to_string()));
                push_gap(&mut pieces, false);
            } else {
                current.push(c);
            }
        }
        flush(&mut current, &mut pieces);

        // Пробел на краю запроса не с чем соотнести: он не разделяет куски, а
        // требует пробела там, где кончается совпадение.
        while matches!(pieces.first(), Some(Piece::Gap { .. })) {
            pieces.remove(0);
        }
        while matches!(pieces.last(), Some(Piece::Gap { .. })) {
            pieces.pop();
        }

        if !pieces.iter().any(|p| matches!(p, Piece::Gap { .. })) {
            return None;
        }
        let Some(Piece::Text(head)) = pieces.first() else {
            return None;
        };
        Some(Self {
            head: head.clone(),
            pieces,
            sensitive,
        })
    }

    fn matches(&self, haystack: &[u8], anchors: Anchors) -> bool {
        // По валидным кускам, как и `unicode_matches`: запрос — валидный
        // UTF-8, значит его вхождение не может пересекать негодный байт.
        //
        // Якорь при этом смотрит на край ВСЕГО среза, а не куска: кусок,
        // который до нужного края не дотягивается, заякоренному совпадению не
        // подходит, сколько бы оно в нём ни находилось.
        let mut at = 0usize;
        for chunk in haystack.utf8_chunks() {
            let valid = chunk.valid();
            let fits =
                (!anchors.start || at == 0) && (!anchors.end || at + valid.len() == haystack.len());
            if fits && self.matches_in(valid, anchors) {
                return true;
            }
            // С нулевого байта начинается только первый кусок — дальше якорю
            // начала искать негде.
            if anchors.start {
                return false;
            }
            at += valid.len() + chunk.invalid().len();
        }
        false
    }

    fn matches_in(&self, haystack: &str, anchors: Anchors) -> bool {
        if anchors.start {
            return self
                .matches_at(haystack)
                .is_some_and(|len| !anchors.end || len == haystack.len());
        }
        let mut from = 0usize;
        while from <= haystack.len() {
            let tail = &haystack[from..];
            let Some(at) = self.find_head(tail) else {
                return false;
            };
            let start = from + at;
            // При якоре конца годится не любое совпадение, а только доходящее
            // до края, — поэтому кандидаты перебираются дальше первого
            // удачного, а не только дальше первого неудачного.
            if let Some(len) = self.matches_at(&haystack[start..]) {
                if !anchors.end || start + len == haystack.len() {
                    return true;
                }
            }
            // Следующий кандидат — с следующего символа, а не байта: резать
            // строку посреди символа нельзя.
            let step = haystack[start..].chars().next().map_or(1, char::len_utf8);
            from = start + step;
        }
        false
    }

    /// Где в `haystack` может начинаться совпадение. Только отсев: полную
    /// проверку делает `matches_at`.
    fn find_head(&self, haystack: &str) -> Option<usize> {
        if self.sensitive {
            return memmem::find(haystack.as_bytes(), self.head.as_bytes());
        }
        let first = self.head.chars().next()?;
        if first.is_ascii() {
            // Тот же отсев, что в `ascii_contains`: два байта-кандидата.
            let byte = first as u8;
            let (lower, upper) = (byte.to_ascii_lowercase(), byte.to_ascii_uppercase());
            return match lower == upper {
                true => memchr::memchr(lower, haystack.as_bytes()),
                false => memchr::memchr2(lower, upper, haystack.as_bytes()),
            };
        }
        haystack
            .char_indices()
            .find(|(_, c)| eq_fold(*c, first))
            .map(|(i, _)| i)
    }

    /// Сколько байт стога съело совпадение, начавшееся здесь. `None` — не
    /// совпало.
    ///
    /// Длина нужна якорю конца: зазоры растяжимые, поэтому по длине запроса её
    /// не вычислить, а знать, доехало ли совпадение до края, иначе нельзя.
    fn matches_at(&self, haystack: &str) -> Option<usize> {
        let mut rest = haystack;
        for piece in &self.pieces {
            match piece {
                Piece::Text(text) => {
                    let len = self.consume(rest, text)?;
                    rest = &rest[len..];
                }
                Piece::Gap { required } => {
                    let skipped = rest.len() - rest.trim_start().len();
                    if *required && skipped == 0 {
                        return None;
                    }
                    rest = &rest[skipped..];
                }
            }
        }
        Some(haystack.len() - rest.len())
    }

    /// Сколько байт стога съел кусок запроса. `None` — не съел вовсе.
    fn consume(&self, haystack: &str, text: &str) -> Option<usize> {
        if self.sensitive {
            return haystack.starts_with(text).then_some(text.len());
        }
        fold_prefix_len(haystack, text.chars())
    }
}

fn flush(current: &mut String, pieces: &mut Vec<Piece>) {
    if !current.is_empty() {
        pieces.push(Piece::Text(std::mem::take(current)));
    }
}

/// Добавляет пробельный кусок, сливая его с предыдущим таким же.
///
/// При слиянии побеждает необязательность: если пробел разрешено опустить хотя
/// бы по одной причине, значит его можно опустить.
fn push_gap(pieces: &mut Vec<Piece>, required: bool) {
    match pieces.last_mut() {
        Some(Piece::Gap { required: had }) => *had &= required,
        _ => pieces.push(Piece::Gap { required }),
    }
}

/// Регистронезависимо по ASCII. Аллоцировать lowercase-копию haystack на
/// каждое сообщение слишком дорого, поэтому идём по кандидатам первого байта в
/// обоих регистрах и досравниваем окно.
fn ascii_contains(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.len() > haystack.len() {
        return false;
    }

    let first = needle[0];
    let lower = first.to_ascii_lowercase();
    let upper = first.to_ascii_uppercase();
    let last_start = haystack.len() - needle.len();

    let mut offset = 0usize;
    while offset <= last_start {
        let window = &haystack[offset..=last_start];
        let found = if lower == upper {
            memchr::memchr(lower, window)
        } else {
            memchr::memchr2(lower, upper, window)
        };

        let Some(pos) = found else { return false };
        let start = offset + pos;
        if haystack[start..start + needle.len()].eq_ignore_ascii_case(needle) {
            return true;
        }
        offset = start + 1;
    }
    false
}

/// Регистронезависимо по символам — для игл с кириллицей и прочим не-ASCII.
///
/// Тело сообщения валидным UTF-8 быть не обязано (protobuf на проводе — не
/// текст), поэтому идём по его валидным кускам. Ничего при этом не теряем:
/// игла — валидный UTF-8, значит её вхождение не может пересекать невалидный
/// байт, и искать через границу куска нечего.
fn unicode_contains(haystack: &[u8], needle: &[char]) -> bool {
    // Длину сверяем в символах, а не в байтах: фолдинг меняет длину UTF-8
    // (`İ` занимает два байта, `i` — один), и байтовая отсечка дала бы ложный
    // промах. Символ — минимум один байт, так что это по-прежнему верхняя
    // граница и по-прежнему бесплатно.
    if haystack.len() < needle.len() {
        return false;
    }
    haystack
        .utf8_chunks()
        .any(|chunk| str_contains_fold(chunk.valid(), needle))
}

/// То же, но с привязкой к краю среза.
fn unicode_anchored(haystack: &[u8], needle: &[char], anchors: Anchors) -> bool {
    if haystack.len() < needle.len() {
        return false;
    }
    let chars = || needle.iter().copied();
    match (anchors.start, anchors.end) {
        (true, false) => fold_prefix_len(first_valid(haystack), chars()).is_some(),
        (false, true) => last_valid(haystack).is_some_and(|tail| ends_with_fold(tail, needle)),
        // Совпало ровно столько байт, сколько их в срезе, — значит он весь
        // оказался валидным и весь ушёл в иглу.
        _ => fold_prefix_len(first_valid(haystack), chars()) == Some(haystack.len()),
    }
}

/// Валидный кусок в самом начале среза — единственное, где может начаться
/// заякоренное в начало совпадение. Пустой, если срез начинается с негодного
/// байта: символа там нет, и совпадать нечему.
fn first_valid(haystack: &[u8]) -> &str {
    haystack.utf8_chunks().next().map_or("", |c| c.valid())
}

/// Валидный кусок, доходящий до самого конца среза. `None` — срез кончается
/// негодными байтами, и символа на его конце попросту нет.
fn last_valid(haystack: &[u8]) -> Option<&str> {
    let last = haystack.utf8_chunks().last()?;
    last.invalid().is_empty().then(|| last.valid())
}

fn str_contains_fold(haystack: &str, needle: &[char]) -> bool {
    let first = needle[0];
    // Отсев по первому символу вместо `memchr` по его ведущим байтам:
    // множество символов, складывающихся в данный, шире, чем {сам, нижний,
    // верхний} — есть U+212A KELVIN SIGN, U+017F ſ и титульные диграфы вроде
    // U+01C5. Байтовый отсев по трём вариантам молча терял бы такие совпадения.
    haystack.char_indices().any(|(i, c)| {
        eq_fold(c, first) && fold_prefix_len(&haystack[i..], needle.iter().copied()).is_some()
    })
}

/// Сколько байт стога покрыла игла, приложенная к его началу. `None` — не
/// сошлась.
fn fold_prefix_len(haystack: &str, needle: impl Iterator<Item = char>) -> Option<usize> {
    let mut chars = haystack.char_indices();
    let mut eaten = 0usize;
    for wanted in needle {
        let (at, c) = chars.next()?;
        if !eq_fold(c, wanted) {
            return None;
        }
        eaten = at + c.len_utf8();
    }
    Some(eaten)
}

/// То же с конца. Длину тут считать не нужно: якорю конца важно только то, что
/// игла легла вплотную к краю.
fn ends_with_fold(haystack: &str, needle: &[char]) -> bool {
    let mut chars = haystack.chars().rev();
    needle
        .iter()
        .rev()
        .all(|&n| chars.next().is_some_and(|c| eq_fold(c, n)))
}

/// Равны ли символы с точностью до регистра.
///
/// Сравнение посимвольное, поэтому раскрывающиеся отображения (`ß` → `ss`)
/// друг с другом не сойдутся. Для задачи — поиск по телам Kafka, где не-ASCII
/// это прежде всего кириллица, — этого достаточно, а полный fold потребовал бы
/// нормализации и аллокаций на каждом сообщении.
fn eq_fold(a: char, b: char) -> bool {
    a == b || a.to_lowercase().eq(b.to_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Старый фасад функции: тесты ниже — регрессионная сетка на байтовые пути,
    /// и переписывать их под подготовленную иглу значило бы переписать сетку
    /// вместе с тем, что она стережёт.
    fn contains(haystack: &[u8], needle: &str, case_sensitive: bool) -> bool {
        Needle::new(needle, case_sensitive, Anchors::default()).matches(haystack)
    }

    /// Заякоренный вариант того же фасада: `start`/`end` — это `^` и `$`.
    fn anchored(
        haystack: &[u8],
        needle: &str,
        start: bool,
        end: bool,
        case_sensitive: bool,
    ) -> bool {
        Needle::new(needle, case_sensitive, Anchors { start, end }).matches(haystack)
    }

    #[test]
    fn empty_needle_always_matches() {
        assert!(contains(b"anything", "", true));
        assert!(contains(b"", "", false));
    }

    #[test]
    fn needle_longer_than_haystack_never_matches() {
        assert!(!contains(b"ab", "abc", true));
        assert!(!contains(b"ab", "abc", false));
    }

    #[test]
    fn case_sensitive_search() {
        assert!(contains(b"hello world", "world", true));
        assert!(!contains(b"hello world", "World", true));
    }

    #[test]
    fn case_insensitive_search() {
        assert!(contains(b"hello world", "World", false));
        assert!(contains(b"HELLO WORLD", "world", false));
        assert!(contains(b"MiXeD", "mIxEd", false));
        assert!(!contains(b"hello", "xyz", false));
    }

    #[test]
    fn matches_at_the_very_end() {
        assert!(contains(b"abcdef", "def", true));
        assert!(contains(b"abcdef", "DEF", false));
    }

    #[test]
    fn matches_at_the_very_start() {
        assert!(contains(b"abcdef", "abc", true));
        assert!(contains(b"abcdef", "ABC", false));
    }

    #[test]
    fn retries_after_a_false_candidate() {
        // Первая 'a' не начинает совпадение — поиск обязан пойти дальше,
        // а не сдаться на первом кандидате.
        assert!(contains(b"axxabc", "ABC", false));
        assert!(contains(b"aaaaab", "AB", false));
    }

    #[test]
    fn works_on_non_utf8_bytes() {
        let haystack = [0xff, 0x00, b'k', b'e', b'y', 0xfe];
        assert!(contains(&haystack, "key", true));
        assert!(contains(&haystack, "KEY", false));
    }

    #[test]
    fn digits_and_symbols_have_no_case() {
        assert!(contains(b"id-12345", "12345", false));
        assert!(contains(b"a-b-c", "-B-", false));
    }

    // --- Не-ASCII ------------------------------------------------------------

    #[test]
    fn cyrillic_folds_both_ways() {
        assert!(contains("Привет".as_bytes(), "привет", false));
        assert!(contains("привет".as_bytes(), "ПРИВЕТ", false));
        assert!(contains("ПРИВЕТ".as_bytes(), "привет", false));
        assert!(contains("ПрИвЕт".as_bytes(), "пРиВеТ", false));
    }

    #[test]
    fn cyrillic_stays_exact_when_case_sensitive() {
        assert!(contains("Привет".as_bytes(), "Привет", true));
        assert!(!contains("Привет".as_bytes(), "привет", true));
    }

    #[test]
    fn cyrillic_inside_a_longer_body() {
        let body = "{\"name\":\"Сбербанк\",\"id\":42}".as_bytes();
        assert!(contains(body, "сбербанк", false));
        assert!(contains(body, "СБЕРБАНК", false));
        assert!(!contains(body, "газпром", false));
    }

    #[test]
    fn cyrillic_found_inside_non_utf8_payload() {
        // Ровно случай protobuf: строковое поле лежит на проводе непрерывным
        // UTF-8, а вокруг — служебные байты, которые UTF-8 не образуют.
        let mut haystack = vec![0x0a, 0x0c, 0xff];
        haystack.extend_from_slice("Тинькофф".as_bytes());
        haystack.extend_from_slice(&[0xfe, 0x10]);
        assert!(contains(&haystack, "тинькофф", false));
        assert!(contains(&haystack, "ТИНЬКОФФ", false));
    }

    #[test]
    fn match_may_not_straddle_an_invalid_byte() {
        // «При» и «вет» лежат по разные стороны мусорного байта — это не
        // «Привет», и склеивать куски мы не имеем права.
        let mut haystack = Vec::from("При".as_bytes());
        haystack.push(0xff);
        haystack.extend_from_slice("вет".as_bytes());
        assert!(!contains(&haystack, "привет", false));
        // А по отдельности половинки обязаны находиться.
        assert!(contains(&haystack, "при", false));
        assert!(contains(&haystack, "ВЕТ", false));
    }

    #[test]
    fn ascii_needle_does_not_false_positive_on_cyrillic() {
        // У «р» (U+0440) второй байт 0x80, у «А» (U+0410) — 0x90; ни один
        // ASCII-байт внутрь многобайтового символа попасть не может.
        let haystack = "рАЯЪёЭ".as_bytes();
        for needle in ["a", "p", "e", "A", "P", "E"] {
            assert!(!contains(haystack, needle, false), "ложное на {needle}");
        }
    }

    #[test]
    fn needle_longer_in_chars_than_haystack() {
        // Стог короче иглы В СИМВОЛАХ, но не в байтах: «аб» — четыре байта,
        // и байтовая отсечка здесь бы не сработала.
        assert!(!contains("аб".as_bytes(), "абвг", false));
    }

    #[test]
    fn matches_at_chunk_boundaries() {
        // В начале валидного куска.
        let mut head = vec![0xff];
        head.extend_from_slice("Юг".as_bytes());
        assert!(contains(&head, "юг", false));

        // И в самом его конце.
        let mut tail = Vec::from("Юг".as_bytes());
        tail.push(0xff);
        assert!(contains(&tail, "юг", false));
    }

    #[test]
    fn retries_after_a_false_candidate_in_unicode() {
        // Первая «а» кандидат, но продолжение не то — обязаны идти дальше.
        assert!(contains("аха-абв".as_bytes(), "АБВ", false));
    }

    #[test]
    fn mixed_ascii_and_cyrillic_needle() {
        assert!(contains("id-Москва-01".as_bytes(), "id-москва-01", false));
        assert!(contains("ID-МОСКВА-01".as_bytes(), "id-Москва-01", false));
    }

    // --- Пробелы JSON --------------------------------------------------------
    //
    // Тело показывается отформатированным, а лежит сжатым. Ни та ни другая
    // сторона расхождения пользователю не видна, поэтому запрос обязан
    // находиться в обоих видах.

    const COMPACT: &[u8] = br#"{"id":42,"name":"Alice","tags":["a","b"]}"#;
    const PRETTY: &[u8] = br#"{
  "id": 42,
  "name": "Alice",
  "tags": [
    "a",
    "b"
  ]
}"#;

    /// Ровно тот случай, из-за которого всё это и заведено: пару ключ-значение
    /// скопировали из модалки, где тело отформатировано.
    #[test]
    fn a_pair_copied_from_the_formatted_body_is_found_in_the_compact_one() {
        assert!(contains(COMPACT, r#""name": "Alice""#, true));
        assert!(contains(COMPACT, r#""id": 42,"#, true));
        assert!(contains(COMPACT, r#""name": "alice""#, false));
    }

    /// И наоборот: набранный руками сжатый запрос обязан находиться в
    /// отформатированном теле. Правило одно и работает в обе стороны.
    #[test]
    fn a_compact_query_is_found_in_a_formatted_body() {
        assert!(contains(PRETTY, r#""name":"Alice""#, true));
        assert!(contains(PRETTY, r#""id":42,"#, true));
        assert!(contains(PRETTY, r#"["a","b"]"#, true));
    }

    /// Перенос строки с отступом — такой же пробел, как один пробел.
    #[test]
    fn indentation_counts_as_whitespace() {
        assert!(contains(PRETTY, "{\"id\": 42", true));
        assert!(contains(PRETTY, r#""tags": ["a""#, true));
    }

    /// Пробел ВНУТРИ строки JSON значащий, и склеивать по нему нельзя.
    #[test]
    fn whitespace_inside_a_string_literal_stays_exact() {
        let body = br#"{"name":"Alice Smith"}"#;
        assert!(contains(body, r#""name": "Alice Smith""#, true));
        // Внутри литерала пробел обязателен — иначе это другое значение.
        assert!(!contains(body, r#""name": "AliceSmith""#, true));
        assert!(!contains(body, r#""name":"Alice  Smith""#, true));
    }

    /// Обычный текстовый запрос от послаблений не меняется: пробел вне знаков
    /// JSON по-прежнему обязателен.
    #[test]
    fn plain_text_still_requires_its_spaces() {
        assert!(!contains(b"helloworld", "hello world", false));
        assert!(contains(b"hello world", "hello world", false));
        // А вот через перенос строки — то же самое слово через пробел.
        assert!(contains(b"hello\n  world", "hello world", false));
    }

    #[test]
    fn a_needle_without_json_punctuation_takes_the_exact_path_only() {
        // Нечего послаблять — второй проход не строится вовсе.
        assert!(Loose::compile("hello", false).is_none());
        assert!(Loose::compile(r#""hello world""#, false).is_none());
        // А здесь есть.
        assert!(Loose::compile(r#""a": 1"#, false).is_some());
        assert!(Loose::compile("a,b", false).is_some());
    }

    /// Пробел на краю запроса не с чем соотнести, и требовать его нельзя:
    /// иначе скопированная с отступом строка не нашлась бы в сжатом теле.
    #[test]
    fn leading_and_trailing_whitespace_is_dropped() {
        assert!(contains(COMPACT, "  \"name\": \"Alice\",\n", true));
    }

    #[test]
    fn the_loose_pass_folds_case_in_cyrillic_too() {
        let body = r#"{"город":"Москва"}"#.as_bytes();
        assert!(contains(body, r#""город": "москва""#, false));
        assert!(contains(body, r#""ГОРОД": "МОСКВА""#, false));
        assert!(!contains(body, r#""город": "москва""#, true));
        assert!(contains(body, r#""город": "Москва""#, true));
    }

    /// Послабление касается пробелов, а не текста: сами куски сравниваются
    /// буквально, и чужое значение не подойдёт.
    #[test]
    fn loosening_whitespace_does_not_loosen_anything_else() {
        assert!(!contains(COMPACT, r#""name": "Bob""#, true));
        assert!(!contains(COMPACT, r#""nam": "Alice""#, true));
        assert!(!contains(COMPACT, r#""id": 43,"#, true));
    }

    /// Незакрытая кавычка — обычное дело для скопированного куска. Разбор
    /// обязан это пережить, а не потерять запрос.
    #[test]
    fn an_unbalanced_quote_does_not_break_the_query() {
        assert!(contains(COMPACT, r#""name": "Alice"#, true));
        assert!(contains(COMPACT, r#""tags": ["#, true));
    }

    /// Совпадение ищется дальше первого неудачного кандидата и на нежёстком
    /// пути тоже.
    #[test]
    fn the_loose_pass_retries_after_a_false_candidate() {
        let body = br#"{"a":1,"aa":{"b": 2}}"#;
        assert!(contains(body, r#""aa": {"b":2}"#, true));
    }

    // --- Якоря ---------------------------------------------------------------
    //
    // `^` и `$` привязывают условие к краям того куска, в котором идёт поиск.

    #[test]
    fn anchors_pin_the_match_to_an_edge() {
        assert!(anchored(b"order-42", "order", true, false, true));
        assert!(!anchored(b"my-order-42", "order", true, false, true));
        assert!(anchored(b"order-42", "42", false, true, true));
        assert!(!anchored(b"order-42-x", "42", false, true, true));
        // Оба якоря сразу — это равенство целиком, а не «начинается и
        // заканчивается».
        assert!(anchored(b"order", "order", true, true, true));
        assert!(!anchored(b"order-42", "order", true, true, true));
        assert!(!anchored(b"xorderx", "order", true, true, true));
    }

    #[test]
    fn anchors_fold_case_in_ascii_and_cyrillic() {
        assert!(anchored(b"Order-42", "order", true, false, false));
        assert!(!anchored(b"Order-42", "order", true, false, true));
        assert!(anchored(
            "Москва-01".as_bytes(),
            "москва",
            true,
            false,
            false
        ));
        assert!(anchored("Москва-01".as_bytes(), "01", false, true, false));
        assert!(anchored("МОСКВА".as_bytes(), "москва", true, true, false));
        assert!(!anchored(
            "МОСКВА-1".as_bytes(),
            "москва",
            true,
            true,
            false
        ));
    }

    #[test]
    fn an_anchored_needle_longer_than_the_haystack_never_matches() {
        assert!(!anchored(b"ab", "abc", true, false, true));
        assert!(!anchored(b"ab", "abc", false, true, true));
        assert!(!anchored(b"ab", "abc", true, false, false));
        assert!(!anchored("аб".as_bytes(), "абвг", false, true, false));
    }

    /// Якорь смотрит на край ВСЕГО тела, а не валидного куска внутри него:
    /// кириллица в начале protobuf-сообщения стоит не в начале сообщения.
    #[test]
    fn anchors_look_at_the_edge_of_the_whole_haystack() {
        let mut head = vec![0xff];
        head.extend_from_slice("Юг".as_bytes());
        assert!(!anchored(&head, "юг", true, false, false));
        assert!(anchored(&head, "юг", false, true, false));

        let mut tail = Vec::from("Юг".as_bytes());
        tail.push(0xff);
        assert!(anchored(&tail, "юг", true, false, false));
        assert!(!anchored(&tail, "юг", false, true, false));

        // То же для ASCII-пути.
        let mut ascii = vec![0xff];
        ascii.extend_from_slice(b"key");
        assert!(!anchored(&ascii, "key", true, false, false));
        assert!(anchored(&ascii, "key", false, true, false));
    }

    /// Якоря работают и на нежёстком проходе: послабление касается пробелов
    /// внутри совпадения, а не того, где оно начинается и кончается.
    #[test]
    fn anchors_hold_on_the_loose_pass_too() {
        assert!(anchored(COMPACT, r#"{"id": 42,"#, true, false, true));
        assert!(!anchored(COMPACT, r#""id": 42,"#, true, false, true));
        assert!(anchored(
            COMPACT,
            r#""tags": ["a", "b"]}"#,
            false,
            true,
            true
        ));
        assert!(!anchored(
            COMPACT,
            r#""tags": ["a", "b"]"#,
            false,
            true,
            true
        ));
        assert!(anchored(PRETTY, "{\"id\": 42,", true, false, true));
    }

    /// При якоре конца перебор кандидатов не может остановиться на первом
    /// совпадении: до края доходит второе.
    #[test]
    fn the_loose_pass_keeps_looking_for_a_candidate_that_reaches_the_end() {
        // Тело сжатое, а запрос с пробелом: буквальный путь здесь не при чём,
        // проверяется именно перебор на нежёстком.
        let body = br#"{"a":1,"a":2}"#;
        assert!(anchored(body, r#""a": 2}"#, false, true, true));
        // А это совпадение есть, но до края не доходит.
        assert!(!anchored(body, r#""a": 1,"#, false, true, true));
    }
}
