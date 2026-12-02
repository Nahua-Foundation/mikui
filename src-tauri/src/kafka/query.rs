//! Разбор поискового запроса по сообщениям.
//!
//! Правила те же, что у фильтра списка топиков (`topicFilter.ts` на фронте), и
//! то же главное свойство: НЕВАЛИДНОГО ВВОДА НЕ СУЩЕСТВУЕТ. Любая строка
//! что-то да значит, недописанное условие не сужает выдачу, и состояния «пока
//! не дописал — на экране пусто» не бывает.
//!
//!   qa        содержит qa
//!   ^qa       начинается с qa
//!   qa$       заканчивается на qa
//!   !qa       НЕ содержит qa
//!   a|b       a или b
//!   пробел    все условия сразу
//!
//! Разница с топиками ровно одна, и она в пробеле. В имени топика его быть не
//! может, поэтому там пробел всегда разделитель; в теле сообщения он
//! встречается сплошь и рядом, и различать два его смысла приходится здесь.
//! Различаются они двумя правилами.
//!
//! Первое: пробел рядом со знаком JSON (`{ } [ ] : ,`) и пробел внутри
//! строкового литерала `"…"` условия НЕ разделяют. Это не послабление ради
//! удобства, а свойство грамматики: в валидном JSON всякий пробел вне
//! строкового литерала стоит рядом со структурным знаком. Значит кусок,
//! скопированный из модалки, под разделение не попадает НИКОГДА и означает
//! ровно то же, что означал раньше, — `"name": "Alice"` по-прежнему ищется
//! целиком, вместе со своими кавычками, и по-прежнему находится в сжатом теле
//! (как именно — см. [`super::filter`]).
//!
//! Второе: обратные кавычки. `` `hello world` `` — одно условие с пробелом
//! внутри, и операторов внутри них нет вовсе. Это же и единственный способ
//! поискать буквальные `!`, `^`, `$` и `|` — в отличие от имени топика, в теле
//! они попадаются, и без выхода из синтаксиса их было бы не найти.
//!
//! Почему обратные, а не обычные: обычные в этом поле уже заняты. Они значащая
//! часть запроса к JSON — именно кавычки отличают `"id": 42` от `"uuid": 42`,
//! — и начать их срезать значило бы молча ослабить самый частый запрос.

use super::filter::{Anchors, Needle};

/// Разобранный запрос: группы соединены через И, условия внутри группы — через
/// ИЛИ.
///
/// Пустой список групп — «не фильтровать», и такой разбор даёт не только
/// пустая строка, но и огрызок вроде `!` или `^`, набранный по дороге к
/// настоящему условию.
pub struct Query {
    groups: Vec<Vec<Term>>,
}

struct Term {
    needle: Needle,
    negated: bool,
}

impl Query {
    pub fn new(input: &str, case_sensitive: bool) -> Self {
        let mut groups: Vec<Vec<Term>> = scan(input)
            .into_iter()
            .filter_map(|group| {
                let terms: Vec<Term> = group
                    .into_iter()
                    .filter_map(|raw| Term::parse(raw, case_sensitive))
                    .collect();
                (!terms.is_empty()).then_some(terms)
            })
            .collect();

        // Группы с отрицанием — в конец. Группы соединены через И, порядок на
        // результат не влияет, а на работу влияет: `!qa` подходит почти
        // каждому сообщению и отсечь по нему ничего не удаётся, тогда как
        // обычное условие чаще всего не подходит и обрывает проверку сразу.
        // Сортировка стабильная, так что внутри каждого вида порядок остаётся
        // тем, в котором условия написаны.
        groups.sort_by_key(|group| group.iter().any(|term| term.negated));
        Self { groups }
    }

    /// Пуст ли запрос, то есть «не фильтровать».
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// Проходит ли сообщение через запрос.
    ///
    /// `occurs` отвечает на один вопрос: встречается ли игла ХОТЬ ГДЕ-НИБУДЬ
    /// среди кусков, по которым ищет это поле, — в ключе, в любом из
    /// заголовков, в теле. Отрицание применяется уже к её ответу, и это
    /// единственно верный порядок: `!qa` в поиске по заголовкам значит «ни в
    /// одном заголовке нет qa», а не «нашёлся заголовок без qa» — последнее
    /// было бы верно почти для всякого сообщения и не фильтровало бы ничего.
    ///
    /// Куски перебирает вызывающий, а не этот модуль: только он знает, что
    /// сколько стоит, и может идти от дешёвого к дорогому — ключ, заголовки,
    /// сырое тело и лишь затем разобранное.
    /// `#[inline]` — по тому же замеру, что и у `Needle::matches`: в обычном
    /// запросе группа одна и условие в ней одно, и вся эта обвязка обязана
    /// схлопнуться в прямой вызов иглы, а не остаться двумя проходами по
    /// вектору на каждое сообщение.
    #[inline]
    pub fn matches(&self, mut occurs: impl FnMut(&Needle) -> bool) -> bool {
        self.groups.iter().all(|group| {
            group
                .iter()
                .any(|term| occurs(&term.needle) != term.negated)
        })
    }
}

impl Term {
    /// `None` — условия не осталось (одни операторы), и сужать выдачу нечем.
    fn parse(mut spans: Vec<Span>, case_sensitive: bool) -> Option<Self> {
        let negated = strip_prefix(&mut spans, '!');
        // Якоря снимаются ТОЛЬКО с краёв и только с обычных кусков: `^` после
        // `!` — часть отрицаемого условия, `$` в середине — обычный символ, а
        // внутри обратных кавычек оператор вообще не оператор.
        let anchors = Anchors {
            start: strip_prefix(&mut spans, '^'),
            end: strip_suffix(&mut spans, '$'),
        };

        let text: String = spans.iter().map(|span| span.text.as_str()).collect();
        if text.is_empty() {
            return None;
        }
        Some(Self {
            needle: Needle::new(&text, case_sensitive, anchors),
            negated,
        })
    }
}

/// Кусок условия. `literal` — пришёл из обратных кавычек; операторы на его
/// краях уже не операторы.
///
/// Условие хранится кусками, а не строкой, ровно поэтому: снять `^` с начала
/// можно, только зная, из каких кавычек это начало приехало.
struct Span {
    text: String,
    literal: bool,
}

/// Условие до разбора операторов.
type RawTerm = Vec<Span>;

/// Знаки, вокруг которых JSON-форматирование ставит пробелы по своему
/// усмотрению. Пробел рядом с ними — не разделитель условий, а тот самый
/// необязательный зазор, которым занимается `filter::Loose`.
fn is_structural(c: char) -> bool {
    matches!(c, '{' | '}' | '[' | ']' | ':' | ',')
}

/// Делит строку на группы и условия, не трогая сами условия.
fn scan(input: &str) -> Vec<Vec<RawTerm>> {
    let chars: Vec<char> = input.chars().collect();
    let mut scan = Scan::default();
    let mut i = 0usize;

    while i < chars.len() {
        match chars[i] {
            // Обратные кавычки: внутри нет ни операторов, ни разделителей.
            // Незакрытая тянется до конца строки — её как раз и набирают по
            // дороге, и терять из-за этого запрос нельзя.
            '`' => {
                scan.flush(false);
                i += 1;
                let from = i;
                while i < chars.len() && chars[i] != '`' {
                    i += 1;
                }
                scan.text.extend(&chars[from..i]);
                scan.flush(true);
                // Содержимое кавычек для правила о пробеле непрозрачно: что
                // там кончилось двоеточием, снаружи знать незачем.
                scan.last = None;
                i += usize::from(i < chars.len());
            }
            // Строковый литерал JSON. Кавычки остаются в игле — они значащая
            // часть запроса, — а вот пробелы и операторы внутри значения не
            // имеют. Закрывающая кавычка только неэкранированная.
            '"' => {
                scan.push(chars[i]);
                i += 1;
                let mut escaped = false;
                while i < chars.len() {
                    let c = chars[i];
                    scan.push(c);
                    i += 1;
                    if escaped {
                        escaped = false;
                    } else if c == '\\' {
                        escaped = true;
                    } else if c == '"' {
                        break;
                    }
                }
            }
            '|' => {
                scan.end_term();
                i += 1;
            }
            c if c.is_whitespace() => {
                let from = i;
                while i < chars.len() && chars[i].is_whitespace() {
                    i += 1;
                }
                let next = chars.get(i).copied();
                if scan.term_is_empty() || next.is_none_or(|c| c == '|') {
                    // Пробел на краю условия и пробел вокруг `|` ничего не
                    // разделяют: иначе `a | b` значило бы И, а `a|b` — ИЛИ,
                    // и разница была бы не видна на глаз при совершенно
                    // разной выдаче.
                } else if scan.last.is_some_and(is_structural) || next.is_some_and(is_structural) {
                    // Зазор JSON — часть условия. В иглу он едет как есть:
                    // разбирать его — дело `filter::Loose`.
                    scan.text.extend(&chars[from..i]);
                } else {
                    scan.end_group();
                }
            }
            c => {
                scan.push(c);
                i += 1;
            }
        }
    }

    scan.end_group();
    scan.groups
}

/// Состояние дробилки: группа, условие и кусок, которые сейчас набираются.
#[derive(Default)]
struct Scan {
    groups: Vec<Vec<RawTerm>>,
    group: Vec<RawTerm>,
    term: RawTerm,
    text: String,
    /// Последний значащий символ условия ВНЕ обратных кавычек — по нему
    /// решается, разделитель перед нами или зазор JSON.
    last: Option<char>,
}

impl Scan {
    fn push(&mut self, c: char) {
        self.text.push(c);
        self.last = Some(c);
    }

    fn flush(&mut self, literal: bool) {
        if !self.text.is_empty() {
            self.term.push(Span {
                text: std::mem::take(&mut self.text),
                literal,
            });
        }
    }

    fn term_is_empty(&self) -> bool {
        self.term.is_empty() && self.text.is_empty()
    }

    fn end_term(&mut self) {
        self.flush(false);
        self.last = None;
        if !self.term.is_empty() {
            self.group.push(std::mem::take(&mut self.term));
        }
    }

    fn end_group(&mut self) {
        self.end_term();
        if !self.group.is_empty() {
            self.groups.push(std::mem::take(&mut self.group));
        }
    }
}

/// Снимает оператор с начала условия. `false` — там его не было.
fn strip_prefix(spans: &mut RawTerm, operator: char) -> bool {
    let Some(first) = spans.first_mut() else {
        return false;
    };
    if first.literal {
        return false;
    }
    let Some(rest) = first.text.strip_prefix(operator) else {
        return false;
    };
    first.text = rest.to_string();
    // Опустевший кусок убираем: следующий оператор смотрит на начало условия,
    // а не на пустое место перед ним, — так `!^qa` снимает оба.
    if first.text.is_empty() {
        spans.remove(0);
    }
    true
}

/// То же с конца.
fn strip_suffix(spans: &mut RawTerm, operator: char) -> bool {
    let Some(last) = spans.last_mut() else {
        return false;
    };
    if last.literal {
        return false;
    }
    let Some(rest) = last.text.strip_suffix(operator) else {
        return false;
    };
    last.text = rest.to_string();
    if last.text.is_empty() {
        spans.pop();
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Фасад для тестов: один кусок байт, как будто поле у сообщения одно.
    fn matches(haystack: &[u8], query: &str) -> bool {
        Query::new(query, false).matches(|needle| needle.matches(haystack))
    }

    /// Несколько кусков — ключ, заголовки, тело: ровно то, на чём видно
    /// разницу между «нет нигде» и «нашлось не везде».
    fn matches_any(chunks: &[&[u8]], query: &str) -> bool {
        Query::new(query, false).matches(|needle| chunks.iter().any(|c| needle.matches(c)))
    }

    #[test]
    fn an_empty_query_does_not_filter() {
        assert!(Query::new("", false).is_empty());
        assert!(Query::new("   ", false).is_empty());
        assert!(!Query::new("qa", false).is_empty());
        assert!(matches(b"anything", ""));
    }

    /// Огрызок, набранный по дороге к условию, выдачу не сужает: иначе список
    /// моргал бы пустотой на каждом первом символе.
    #[test]
    fn a_lone_operator_is_not_a_query() {
        for stub in ["!", "^", "$", "|", "^$", "!^", "`", "!|^"] {
            assert!(Query::new(stub, false).is_empty(), "огрызок {stub}");
        }
    }

    #[test]
    fn a_space_joins_conditions_with_and() {
        assert!(matches(b"alice smith", "alice smith"));
        // Порядок и соседство не важны — важно наличие обоих.
        assert!(matches(b"smith, alice", "alice smith"));
        assert!(!matches(b"alice jones", "alice smith"));
    }

    #[test]
    fn a_pipe_joins_conditions_with_or() {
        assert!(matches(b"paid", "paid|shipped"));
        assert!(matches(b"shipped", "paid|shipped"));
        assert!(!matches(b"refunded", "paid|shipped"));
        // Пробелы вокруг `|` схлопываются: иначе половина написаний тихо
        // означала бы И вместо ИЛИ.
        for query in ["paid | shipped", "paid| shipped", "paid |shipped"] {
            assert!(matches(b"shipped", query), "запрос {query}");
            assert!(!matches(b"refunded", query), "запрос {query}");
        }
    }

    #[test]
    fn and_binds_looser_than_or() {
        // `a|b c` — это (a или b) и c.
        assert!(matches(b"paid order", "paid|shipped order"));
        assert!(matches(b"shipped order", "paid|shipped order"));
        assert!(!matches(b"paid refund", "paid|shipped order"));
        assert!(!matches(b"order", "paid|shipped order"));
    }

    #[test]
    fn a_bang_negates() {
        assert!(matches(b"paid", "!refund"));
        assert!(!matches(b"refund", "!refund"));
        assert!(matches(b"paid order", "order !refund"));
        assert!(!matches(b"refund order", "order !refund"));
    }

    /// Отрицание спрашивает про ВСЕ куски сразу, а не про каждый по
    /// отдельности. Иначе `!qa` подходило бы всякому сообщению, у которого
    /// есть хоть один заголовок без `qa`.
    #[test]
    fn negation_asks_about_every_chunk_at_once() {
        let chunks: &[&[u8]] = &[b"order-1", b"x-trace-id", b"abc"];
        assert!(!matches_any(chunks, "!trace"));
        assert!(matches_any(chunks, "!refund"));
        // А обычное условие по-прежнему ищет где угодно.
        assert!(matches_any(chunks, "trace"));
        assert!(matches_any(chunks, "order-1 abc"));
    }

    #[test]
    fn anchors_pin_the_condition_to_the_edges() {
        assert!(matches(b"order-42", "^order"));
        assert!(!matches(b"my-order", "^order"));
        assert!(matches(b"order-42", "42$"));
        assert!(!matches(b"42-order", "42$"));
        assert!(matches(b"order", "^order$"));
        assert!(!matches(b"order-42", "^order$"));
        // С отрицанием вместе.
        assert!(matches(b"my-order", "!^order"));
        assert!(!matches(b"order-42", "!^order"));
    }

    /// Якорь — это край куска, а не край одного из них.
    #[test]
    fn anchors_apply_to_each_chunk_on_its_own() {
        let chunks: &[&[u8]] = &[b"order-1", b"x-trace-id"];
        assert!(matches_any(chunks, "^x-trace"));
        assert!(matches_any(chunks, "^order"));
        assert!(!matches_any(chunks, "^trace"));
    }

    // --- Пробел в условии ----------------------------------------------------

    /// Главное свойство: кусок, скопированный из модалки, под разделение не
    /// попадает и значит ровно то же, что значил раньше.
    #[test]
    fn a_json_fragment_stays_one_condition() {
        let compact: &[u8] = br#"{"id":42,"name":"Alice"}"#;
        assert!(matches(compact, r#""name": "Alice""#));
        // Соседство сохраняется: разделись это на два условия, чужое значение
        // подошло бы.
        assert!(!matches(
            br#"{"name":"Bob","nick":"Alice"}"#,
            r#""name": "Alice""#
        ));
        // И кавычки остаются в игле.
        assert!(matches(br#"{"id": 42}"#, r#""id": 42"#));
        assert!(!matches(br#"{"uuid": 42}"#, r#""id": 42"#));
    }

    /// Пробел внутри строкового литерала значащий — и ничего не разделяет.
    #[test]
    fn a_space_inside_a_string_literal_is_not_a_separator() {
        assert!(matches(br#"{"name":"Alice Smith"}"#, r#""Alice Smith""#));
        assert!(!matches(br#"{"name":"Alice Smith"}"#, r#""Alice  Smith""#));
        // Две части от одного литерала порознь не считаются.
        assert!(!matches(
            br#"{"a":"Alice","b":"Smith"}"#,
            r#""Alice Smith""#
        ));
    }

    /// Многострочная вставка — такой же зазор, как один пробел.
    #[test]
    fn a_multiline_paste_stays_one_condition() {
        let compact: &[u8] = br#"{"id":42,"name":"Alice"}"#;
        assert!(matches(
            compact,
            "{\n  \"id\": 42,\n  \"name\": \"Alice\"\n}"
        ));
        assert!(!matches(br#"{"id":43,"name":"Alice"}"#, "{\n  \"id\": 42,"));
    }

    /// А вот пробел между двумя обычными кусками — разделитель, и оператор
    /// рядом с ним работает.
    #[test]
    fn a_plain_space_still_splits() {
        assert!(matches(br#"{"a":"alice","b":"smith"}"#, "alice smith"));
        assert!(matches(br#"{"a":"alice"}"#, "alice !smith"));
        assert!(!matches(br#"{"a":"alice","b":"smith"}"#, "alice !smith"));
    }

    // --- Обратные кавычки ----------------------------------------------------

    #[test]
    fn backticks_hold_a_phrase_together() {
        assert!(matches(b"hello world", "`hello world`"));
        assert!(!matches(b"world hello", "`hello world`"));
        assert!(!matches(b"helloworld", "`hello world`"));
    }

    /// Внутри кавычек операторов нет — это единственный способ поискать их
    /// самих.
    #[test]
    fn operators_inside_backticks_are_just_characters() {
        assert!(matches(b"a|b", "`a|b`"));
        assert!(!matches(b"a or b", "`a|b`"));
        assert!(matches(b"!important", "`!important`"));
        assert!(matches(b"price 100$", "`100$`"));
        assert!(!matches(b"100 dollars", "`100$`"));
        assert!(matches(b"^caret^", "`^caret^`"));
    }

    /// Незакрытая кавычка — обычное дело на полпути к запросу: условие ею не
    /// теряется.
    #[test]
    fn an_unclosed_backtick_runs_to_the_end_of_the_query() {
        assert!(matches(b"hello world", "`hello wor"));
        assert!(!matches(b"hello", "`hello wor"));
    }

    #[test]
    fn backticks_compose_with_the_other_operators() {
        assert!(matches(b"log: hello world", "`hello world` log"));
        assert!(!matches(b"hello world", "`hello world` log"));
        assert!(matches(b"hello world", "`hello world`|`goodbye world`"));
        assert!(matches(b"goodbye world", "`hello world`|`goodbye world`"));
        assert!(!matches(b"hello", "`hello world`|`goodbye world`"));
        // Оператор ПЕРЕД кавычками — оператор: иначе отрицать фразу было бы
        // нечем.
        assert!(matches(b"goodbye world", "!`hello world`"));
        assert!(!matches(b"hello world", "!`hello world`"));
        assert!(matches(b"hello world now", "^`hello world`"));
        assert!(!matches(b"say hello world", "^`hello world`"));
    }

    /// Кавычки только склеивают условие, а послабления внутри остаются:
    /// фраза с двоеточием по-прежнему находится в сжатом теле.
    #[test]
    fn backticks_do_not_turn_off_the_json_gaps() {
        assert!(matches(br#"{"id":42}"#, r#"`"id": 42`"#));
    }

    #[test]
    fn case_folding_still_applies() {
        assert!(Query::new("ALICE", false).matches(|n| n.matches(b"alice")));
        assert!(!Query::new("ALICE", true).matches(|n| n.matches(b"alice")));
        assert!(Query::new("`Hello World`", false).matches(|n| n.matches(b"hello world")));
        assert!(Query::new("^Москва", false).matches(|n| n.matches("москва-01".as_bytes())));
    }

    /// Группы с отрицанием проверяются последними, и на результат это не
    /// влияет: И коммутативно.
    #[test]
    fn negated_groups_go_last_without_changing_the_answer() {
        assert!(matches(b"paid order", "!refund order"));
        assert!(matches(b"paid order", "order !refund"));
        assert!(!matches(b"refund order", "!refund order"));
        assert!(!matches(b"refund order", "order !refund"));
    }
}
