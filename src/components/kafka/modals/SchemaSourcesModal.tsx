import { ReactNode, useCallback, useEffect, useState } from 'react';
import {
  ChevronDown,
  ChevronRight,
  FolderOpen,
  Github,
  Gitlab,
  Plus,
  RotateCw,
  Trash2,
} from 'lucide-react';
import { toast } from 'sonner';
import { open as openDialog } from '@tauri-apps/plugin-dialog';
import { Dialog, DialogHeader, DialogTitle } from '../../ui/dialog';
import { DialogContentNoClose } from '../DialogContentNoClose';
import { Button } from '../../ui/button';
import { Input } from '../../ui/input';
import { Label } from '../../ui/label';
import * as api from '../api';
import { describeError } from '../api';
import { REPO_LABEL, RepoDefaults, RepoKind, SourceView } from '../types';

/** Пустая форма репозитория — она же начальное состояние, она же то, к чему
 *  форма возвращается после удачной загрузки и при следующем открытии окна. */
const EMPTY_FORM = { url: '', gitRef: '', subdir: '', token: '', ca: '' };

/** Заготовки ещё не спрашивали. Хост и признак токена зависят от провайдера, а
 *  он неизвестен, пока форму не открыли. */
const NO_DEFAULTS: RepoDefaults = { url_prefix: null, host: null, has_token: false };

/** Что писать в поле токена у каждого провайдера. Права называются теми
 *  словами, какими они названы у него самого: искать `read_api` в интерфейсе
 *  GitHub негде, как и `Contents: read` в GitLab.
 *
 *  У GitLab названо `read_api`, а не `read_repository`, и это не придирка:
 *  токен ровно с одним `read_repository` дерева не приносил, а подпись
 *  советовала именно его. `read_api` проверен на живом токене и работает. */
const TOKEN_HINT: Record<RepoKind, string> = {
  gitlab: 'personal access token (read_api)',
  github: 'personal access token (repo, or Contents: read)',
};

/** Зачем бывает нужен свой бандл корней. Вопрос «а это ещё что» задают именно
 *  про это поле: остальные четыре хотя бы называют знакомые вещи. */
const CA_HINT =
  'Only for a server whose certificate is signed by a private CA — a corporate ' +
  'TLS inspector, say. Empty means the system trust store, which is the usual case.';

/** Образец URL проекта — по нему видно, что ждут адрес репозитория целиком. */
const URL_HINT: Record<RepoKind, string> = {
  gitlab: 'https://gitlab.example.com/group/contracts',
  github: 'https://github.com/acme/contracts',
};

/** Имена необязательных полей — они же ключи в `form`. */
type OptionalKey = 'gitRef' | 'subdir' | 'token' | 'ca';

/**
 * Необязательные поля: что написано на кнопке, что — над раскрытым полем и что
 * рассказывает подсказка.
 *
 * Полей в форме пять, обязательное из них ОДНО, а раскрыты стояли все — и
 * форма этим выглядела анкетой, которую надо заполнить целиком. Отсюда и
 * вопрос «зачем мне указывать CA bundle»: поле на экране спрашивает, даже
 * когда не требует. Теперь каждое из четырёх ждёт за кнопкой, а показывается
 * по нажатию.
 *
 * Подсказка одна и та же на кнопке и на поле. Нужна она как раз на КНОПКЕ:
 * вопрос «что это и зачем» возникает до нажатия, а не после, — а узнать ответ,
 * нажав и поглядев на пустое поле, нельзя.
 */
const OPTIONAL_FIELDS: {
  key: OptionalKey;
  /** Подпись кнопки. Глагол обязателен: «Branch or tag» на кнопке читается как
   *  название того, что уже задано, а не как предложение задать. */
  action: string;
  label: string;
  placeholder: string;
  hint: string;
}[] = [
  {
    key: 'gitRef',
    action: 'Specify branch or tag',
    label: 'Branch or tag',
    placeholder: 'default branch',
    hint:
      'Which branch or tag to read the contracts from. Left out, the app takes whatever ' +
      'the project itself calls its default branch — the server names it, so there is no ' +
      'guessing between master and main.',
  },
  {
    key: 'subdir',
    action: 'Specify directory',
    // Про импорты сказано не из любви к подробностям: ровно этого и ждут от
    // поля с таким названием — что скачается только названный каталог. Так
    // однажды и было сделано, и восемнадцать наборов из девятнадцати перестали
    // разбираться, потому что общие типы лежали в соседнем каталоге.
    hint:
      'Narrows where CONTRACTS are looked for, not what gets downloaded: only the .proto ' +
      'files under this directory are offered as contracts, while imports inside them still ' +
      'resolve against the whole repository. Left out, the whole tree is searched.',
    label: 'Contracts in dir',
    placeholder: 'whole repository',
  },
  {
    key: 'token',
    action: 'Add access token',
    label: 'Access token',
    // Подпись пустого поля у токена своя — она зависит от того, лежит ли уже
    // сохранённый на этот хост секрет.
    placeholder: '',
    hint:
      'Needed only for a project that is not public. The token is kept in the system ' +
      'keychain, never in the config file, and is reused for the other projects of the ' +
      'same server.',
  },
  {
    key: 'ca',
    action: 'Specify CA bundle',
    label: 'CA bundle',
    placeholder: 'system trust store',
    hint: CA_HINT,
  },
];

interface SchemaSourcesModalProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  /** Библиотека изменилась: топик, привязанный к набору, мог начать или
   *  перестать декодироваться, и открытая таблица обязана это заметить. */
  onChanged?: () => void;
}

/**
 * Библиотека наборов .proto.
 *
 * Заведена затем, чтобы файлы перестали копироваться на каждый топик: раньше
 * единицей загрузки был ТОПИК, и положить .proto до выбора топика было некуда,
 * а на ферме без чекаутов — неоткуда взять вовсе.
 *
 * Источник — это дерево (репозиторий или папка), а набор — входной файл в нём,
 * то есть контракт одного топика. Репозиторий набором не является: в нём лежат
 * контракты нескольких топиков, и разобранный целиком он не даёт единственного
 * корня — а корень и есть то, чем приложение определяет тип топика.
 *
 * Окно глобальное, к открытому топику отношения не имеет: один
 * контракт-репозиторий обслуживает и dev, и prod.
 */
export function SchemaSourcesModal({ open, onOpenChange, onChanged }: SchemaSourcesModalProps) {
  const [sources, setSources] = useState<SourceView[]>([]);
  const [busy, setBusy] = useState(false);
  const [expanded, setExpanded] = useState<string | null>(null);
  /** Какого провайдера форма сейчас раскрыта. null — показаны кнопки выбора. */
  const [adding, setAdding] = useState<RepoKind | null>(null);
  const [form, setForm] = useState(EMPTY_FORM);
  /** Хост последнего источника ТОГО провайдера, чья форма открыта, и признак
   *  сохранённого на него токена. */
  const [defaults, setDefaults] = useState<RepoDefaults>(NO_DEFAULTS);
  /** Какие необязательные поля сейчас раскрыты. Отсутствие ключа и `false` —
   *  одно и то же: поле свёрнуто, на его месте кнопка. */
  const [opened, setOpened] = useState<Partial<Record<OptionalKey, boolean>>>({});
  /** Поле, раскрытое НАЖАТИЕМ, — ему и отдаётся фокус.
   *
   *  Отдельно от `opened` потому, что раскрыться поле может и само (токен,
   *  сохранённый на хост), а вот фокус в таком случае забирать нельзя: заготовка
   *  приезжает из бэкенда с задержкой, и человек в этот момент уже набирает URL
   *  — курсор прыгнул бы у него из-под рук. */
  const [focusField, setFocusField] = useState<OptionalKey | null>(null);

  /** Форма в исходное: поля пусты, необязательные свёрнуты обратно в кнопки. */
  const resetForm = useCallback(() => {
    setForm(EMPTY_FORM);
    setOpened({});
    setFocusField(null);
  }, []);

  const reload = useCallback(async () => {
    try {
      setSources(await api.listSchemaSources());
    } catch (e) {
      console.error('Failed to list schema sources', e);
      toast.error(`Failed to load schema sources: ${describeError(e)}`);
    }
  }, []);

  // Окно закрывают, а компонент остаётся смонтированным — Radix убирает только
  // содержимое, состояние переживает закрытие целиком. Поэтому раскрытая форма
  // репозитория встречала на следующем открытии вместо кнопок «добавить»,
  // причём с набранным в прошлый раз URL. Открытие — это начало работы, и окно
  // должно выглядеть так же, как в первый раз.
  useEffect(() => {
    if (!open) return;
    setAdding(null);
    resetForm();
    setDefaults(NO_DEFAULTS);
    setExpanded(null);
    void reload();
  }, [open, reload, resetForm]);

  /**
   * Общий хвост всех операций: успех перечитывает список и сообщает наружу.
   *
   * Возвращает, удалось ли. Нужно форме репозитория: очищать поля на неудаче
   * значит заставить набрать URL, ветку и подкаталог заново — ровно тогда,
   * когда их как раз и надо поправить.
   */
  const run = useCallback(
    async (action: () => Promise<unknown>, success: string): Promise<boolean> => {
      setBusy(true);
      try {
        await action();
        await reload();
        onChanged?.();
        toast.success(success);
        return true;
      } catch (e) {
        console.error('Schema source operation failed', e);
        toast.error(describeError(e));
        return false;
      } finally {
        setBusy(false);
      }
    },
    [reload, onChanged],
  );

  const handleAddFolder = useCallback(async () => {
    let picked: string | string[] | null;
    try {
      picked = await openDialog({ directory: true, multiple: false });
    } catch (e) {
      console.error('Failed to open folder dialog', e);
      toast.error(`Failed to open the folder dialog: ${describeError(e)}`);
      return;
    }
    const path = Array.isArray(picked) ? picked[0] : picked;
    if (!path) return;
    await run(() => api.addFolderSource(path), `Added ${path}`);
  }, [run]);

  /**
   * Раскрывает форму провайдера, подставив хост, с которым у НЕГО работали в
   * прошлый раз.
   *
   * Заготовка спрашивается здесь, а не вместе со списком источников: до выбора
   * провайдера ответа на вопрос «какой хост» не существует — у GitLab он свой,
   * у GitHub свой, и подставить чужой значило бы предложить приставку, которую
   * первым делом надо стереть.
   */
  const handleOpenRepo = useCallback(
    async (kind: RepoKind) => {
      resetForm();
      setDefaults(NO_DEFAULTS);
      setAdding(kind);
      try {
        const loaded = await api.repoSourceDefaults(kind);
        setDefaults(loaded);
        // Только в пустое поле: пока ходили за заготовкой, человек мог уже
        // вставить адрес, и затирать его ответом на вопрос, которого он не
        // задавал, нельзя.
        setForm((current) =>
          current.url ? current : { ...current, url: loaded.url_prefix ?? '' },
        );
        // Сохранённый токен разворачивает своё поле сам, без нажатия. Свёрнутая
        // кнопка «Add access token» утверждала бы, что токена нет, — а он есть,
        // лежит на этот хост и будет использован молча. Вдобавок «forget saved
        // token» живёт внутри раскрытого поля, и спрятать его значит спрятать
        // единственный способ убрать секрет из приложения.
        if (loaded.has_token) {
          setOpened((current) => ({ ...current, token: true }));
        }
      } catch (e) {
        // Не повод тревожить: без заготовки форма просто пустая, как и была.
        console.error('Failed to read the repository defaults', e);
      }
    },
    [resetForm],
  );

  const handleAddRepo = useCallback(async () => {
    const url = form.url.trim();
    if (!url || !adding) return;
    const ok = await run(
      () =>
        api.addRepoSource({
          kind: adding,
          url,
          gitRef: form.gitRef.trim() || null,
          subdir: form.subdir.trim() || null,
          caBundlePath: form.ca.trim() || null,
          // Пусто — не «идти без токена», а «взять сохранённый на этот хост»;
          // решает это бэкенд, он же и хранит секрет.
          token: form.token.trim() || null,
        }),
      `Added ${url}`,
    );
    if (!ok) return;
    resetForm();
    setAdding(null);
  }, [adding, form, run, resetForm]);

  /**
   * Сохранённый токен подойдёт тому, что набрано в поле URL.
   *
   * Сверка по хосту обязательна: токен лежит на хост, и пообещать его проекту
   * ДРУГОГО сервера значило бы соврать подписью под пустым полем — а ответ
   * сервера на запрос без токена не отличается от ответа на несуществующий
   * проект. Пока хост ещё не набран, обещание считается верным: в поле стоит
   * ровно та приставка, которую мы сами и подставили.
   */
  const typedHost = hostOf(form.url);
  const savedToken =
    defaults.has_token && !!defaults.host && (!typedHost || typedHost === defaults.host);

  /** Раскрывает поле нажатием — с фокусом: иначе нажимать пришлось бы дважды. */
  const openField = useCallback((key: OptionalKey) => {
    setOpened((current) => ({ ...current, [key]: true }));
    setFocusField(key);
  }, []);

  /**
   * Сворачивает поле обратно в кнопку, если в нём ничего не набрано.
   *
   * Зовётся на потере фокуса, то есть на клике мимо, на Tab и на закрытии окна
   * мышью. Смысл в том, что раскрытое пустое поле — это та же анкета, от
   * которой уходили: оно спрашивает, ничего не требуя. Набранное, наоборот,
   * остаётся на виду, иначе форма прятала бы то, что отправит.
   */
  const collapseIfEmpty = useCallback(
    (key: OptionalKey) => {
      // Сохранённый токен — тоже содержимое, просто не набранное руками: в
      // пустом поле стоит «saved for …», а рядом — «forget saved token».
      // Свернуть его значит спрятать и подпись, и кнопку, оставив секрет
      // работать молча.
      if (form[key].trim() || (key === 'token' && savedToken)) return;
      setOpened((current) => ({ ...current, [key]: false }));
    },
    [form, savedToken],
  );

  /**
   * Убирает сохранённый на хост токен из системного хранилища.
   *
   * Признак токена гасится здесь же, по ответу, — и в этом вся суть. Заготовку
   * (`defaults`) спрашивают один раз, на раскрытии формы, и сама она о забытом
   * токене не узнаёт: кнопка оставалась на месте, нажать её можно было сколько
   * угодно раз, и каждый раз в ответ прилетало бодрое «Forgot the token» — про
   * секрет, которого в хранилище уже нет.
   *
   * Мимо `run` намеренно: библиотека от этого не меняется — ни источника, ни
   * файла в ней не прибавилось и не убавилось, — а `run` перечитал бы список и
   * сообщил наружу об изменении, заставив открытую таблицу впустую
   * перепроверять, чем она декодирует тела.
   */
  const handleForgetToken = useCallback(async () => {
    const host = defaults.host;
    if (!host || !adding) return;
    setBusy(true);
    try {
      await api.forgetHostToken(adding, host);
      setDefaults((current) => ({ ...current, has_token: false }));
      toast.success(`Forgot the token for ${host}`);
    } catch (e) {
      console.error('Failed to forget the host token', e);
      toast.error(describeError(e));
    } finally {
      setBusy(false);
    }
  }, [adding, defaults.host]);

  /** Подпись пустого поля токена: сохранённый секрет о себе и сообщает. */
  const tokenPlaceholder = savedToken
    ? `saved for ${defaults.host} — type to replace`
    : adding
      ? TOKEN_HINT[adding]
      : '';

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContentNoClose
        className="max-w-2xl bg-surface border-edge text-strong"
        aria-describedby={undefined}
      >
        <DialogHeader className="border-b border-edge pb-4">
          <DialogTitle className="font-mono text-soft text-lg">Schema sources</DialogTitle>
        </DialogHeader>

        <div className="space-y-4 pt-4 min-w-0">
          {sources.length > 0 ? (
            <div className="max-h-80 overflow-auto rounded border border-edge divide-y divide-edge">
              {sources.map((source) => (
                <SourceRow
                  key={source.id}
                  source={source}
                  busy={busy}
                  open={expanded === source.id}
                  onToggle={() => setExpanded(expanded === source.id ? null : source.id)}
                  onRefresh={() =>
                    void run(() => api.refreshSchemaSource(source.id), `Re-read ${source.label}`)
                  }
                  onDelete={() =>
                    void run(() => api.deleteSchemaSource(source.id), `Removed ${source.label}`)
                  }
                />
              ))}
            </div>
          ) : (
            <div className="rounded border border-edge border-dashed p-3 text-center font-mono text-xs text-dim">
              No sources yet
            </div>
          )}

          {adding ? (
            <div className="space-y-2 rounded border border-edge p-3">
              <FieldLabel required hint="The project page URL, copied from the address bar">
                {REPO_LABEL[adding]} project URL
              </FieldLabel>
              <Input
                value={form.url}
                onChange={(e) => setForm({ ...form, url: e.target.value })}
                placeholder={URL_HINT[adding]}
                className="bg-surface border-edge text-strong font-mono text-xs"
              />
              {/* Необязательное — за кнопками. Заголовок на всю четвёрку, а не
                  пометка на каждой: слово «optional», повторённое четыре раза
                  подряд, перестаёт читаться вовсе. У раскрытого поля пометка
                  своя — там оно уже одно. */}
              <Label className="font-mono text-xs text-dim pt-1">Optional</Label>
              {/* `flex-wrap`, а не сетка: свёрнутые кнопки встают в строку
                  по своей ширине, а раскрытое поле берёт строку целиком
                  (`w-full`) — путь к бандлу и URL ветки в половину окна не
                  помещаются. Порядок полей при этом не меняется: поле
                  разворачивается там же, где стояла кнопка. */}
              <div className="flex flex-wrap items-start gap-2">
                {OPTIONAL_FIELDS.map((field) =>
                  opened[field.key] ? (
                    <div key={field.key} className="w-full space-y-1">
                      <div className="flex items-center justify-between gap-2">
                        <FieldLabel hint={field.hint}>{field.label}</FieldLabel>
                        {/* Сохранённый токен — на ХОСТ, а не на проект: PAT
                            выдают на человека и на инсталляцию, и заводить его
                            заново на каждый из десятков тысяч репозиториев
                            сервера незачем. Забыть — тут же, иначе секрет,
                            переживающий все источники, нечем убрать из
                            приложения. */}
                        {field.key === 'token' && savedToken && (
                          <button
                            type="button"
                            onClick={() => void handleForgetToken()}
                            disabled={busy}
                            className="font-mono text-[11px] text-dim hover:text-brand disabled:opacity-50 bg-transparent border-none cursor-pointer"
                            title={`Remove the saved token for ${defaults.host} from the system keychain`}
                          >
                            forget saved token
                          </button>
                        )}
                      </div>
                      <Input
                        // Фокус — только раскрытому нажатием (см. `focusField`).
                        autoFocus={focusField === field.key}
                        type={field.key === 'token' ? 'password' : 'text'}
                        value={form[field.key]}
                        title={field.hint}
                        onChange={(e) => {
                          const value = e.target.value;
                          setForm((current) => ({ ...current, [field.key]: value }));
                        }}
                        onBlur={() => collapseIfEmpty(field.key)}
                        placeholder={
                          field.key === 'token' ? tokenPlaceholder : field.placeholder
                        }
                        className="bg-surface border-edge text-strong font-mono text-xs"
                      />
                    </div>
                  ) : (
                    // Пунктиром и приглушённо — чтобы кнопка «добавить поле» не
                    // спорила по весу с `Fetch` внизу: это предложение, а не
                    // действие, которого от человека ждут.
                    <Button
                      key={field.key}
                      onClick={() => openField(field.key)}
                      variant="outline"
                      size="sm"
                      title={field.hint}
                      className="min-w-0 bg-transparent border-edge border-dashed text-dim hover:bg-edge hover:text-strong font-mono text-xs"
                    >
                      <Plus className="size-3.5" />
                      {field.action}
                    </Button>
                  ),
                )}
              </div>
              <div className="flex gap-2 pt-1">
                <Button
                  onClick={() => setAdding(null)}
                  variant="outline"
                  className="flex-1 bg-transparent border-edge text-soft hover:bg-edge hover:text-strong font-mono"
                >
                  Cancel
                </Button>
                <Button
                  onClick={() => void handleAddRepo()}
                  disabled={busy || !form.url.trim()}
                  className="flex-1 bg-brand text-surface hover:bg-brand-hover font-mono"
                >
                  {busy ? 'Fetching…' : 'Fetch'}
                </Button>
              </div>
            </div>
          ) : (
            // Провайдер выбирается кнопкой, а не угадывается по имени хоста:
            // своя инсталляция живёт на `github.company.com` или
            // `git.company.com`, и догадка по имени ошибалась бы ровно там, где
            // поправить её человеку нечем.
            //
            // «Add a …» переехало из подписей кнопок в заголовок над ними: трёх
            // полных подписей строка не вмещала — третья кнопка вылезала за
            // подложку окна. Повторять глагол на каждой и незачем: он один и
            // тот же, а различаются они ровно одним словом, которое и осталось.
            <div className="space-y-2">
              <Label className="font-mono text-xs text-soft">Add a source</Label>
              {/* `grid`, а не `flex`: колонки равны по построению, и ширина
                  кнопки не зависит от длины подписи. `min-w-0` — чтобы в худшем
                  случае (другой шрифт, другой масштаб) подпись ужалась внутри
                  своей трети, а не раздвинула строку шире окна. */}
              <div className="grid grid-cols-3 gap-2">
                <Button
                  onClick={() => void handleAddFolder()}
                  disabled={busy}
                  variant="outline"
                  className="min-w-0 bg-transparent border-edge text-soft hover:bg-edge hover:text-strong font-mono"
                  title="A directory on this machine — its .proto files are copied into the app"
                >
                  <FolderOpen className="size-4 mr-2" />
                  Folder
                </Button>
                <Button
                  onClick={() => void handleOpenRepo('gitlab')}
                  disabled={busy}
                  variant="outline"
                  className="min-w-0 bg-transparent border-edge text-soft hover:bg-edge hover:text-strong font-mono"
                  title="A GitLab project — its tree is fetched as an archive"
                >
                  <Gitlab className="size-4 mr-2" />
                  GitLab
                </Button>
                <Button
                  onClick={() => void handleOpenRepo('github')}
                  disabled={busy}
                  variant="outline"
                  className="min-w-0 bg-transparent border-edge text-soft hover:bg-edge hover:text-strong font-mono"
                  title="A GitHub project, github.com or an Enterprise Server — its tree is fetched as an archive"
                >
                  <Github className="size-4 mr-2" />
                  GitHub
                </Button>
              </div>
            </div>
          )}

          {/* Бегущая полоска под кнопками — то есть ровно под `Fetch`, когда
              форма раскрыта, и под ↻, когда дерево перезабирают.
              Неопределённая намеренно: заполнять её по процентам значило бы их
              выдумать — архив отдаётся потоком, длины в ответе нет.
              Отвечает она на единственный вопрос, который возникает на тяжёлом
              репозитории: идёт работа или повисло. */}
          <div className="h-0.5 overflow-hidden rounded-full bg-edge" aria-hidden>
            {busy && <div className="h-full w-1/3 bg-brand animate-crawl" />}
          </div>

          <div className="flex pt-2">
            <Button
              onClick={() => onOpenChange(false)}
              variant="outline"
              className="flex-1 bg-transparent border-edge text-soft hover:bg-edge hover:text-strong font-mono"
            >
              Close
            </Button>
          </div>
        </div>
      </DialogContentNoClose>
    </Dialog>
  );
}

/**
 * Хост из URL проекта — тем же правилом, что и на бэкенде (`schema::host_of`).
 *
 * Здесь он нужен ровно на одно: решить, подойдёт ли сохранённый токен тому, что
 * набрано в поле. Копия правила, а не вызов команды, — потому что вопрос
 * возникает на каждое нажатие клавиши.
 */
function hostOf(url: string): string | null {
  const rest = url.trim().split('://').pop() ?? '';
  const host = rest.split(/[/?#]/)[0]?.split(':')[0]?.trim().toLowerCase();
  return host ? host : null;
}

/**
 * Путь контракта с выброшенной серединой: `internal/…/api_events.proto`.
 *
 * Обрезать с краю (`truncate`) здесь нечем помочь: пути в репозитории длиной в
 * шесть сегментов, и в ширину окна влезает только начало — то самое, которое у
 * всех контрактов одинаковое, а имя файла, единственное, что их различает,
 * уезжает за край. Полный путь остаётся в подсказке.
 */
function shortPath(path: string): string {
  const parts = path.split('/');
  if (parts.length < 3) return path;
  return `${parts[0]}/…/${parts[parts.length - 1]}`;
}

/**
 * Подпись поля формы вместе с пометкой, обязательно ли оно.
 *
 * Обязательное в форме репозитория ровно ОДНО — адрес проекта, — а спрашивали
 * про все пять, и чаще всего про CA bundle: «зачем мне это указывать». Ответ
 * «незачем, оставь пустым» в форме был, но только в `placeholder`, а тот
 * отвечает на другой вопрос — что будет, если поле пустое, — и не говорит, что
 * пустым его оставить МОЖНО. Человек, который не знает, что такое бандл корней,
 * из `system trust store` этого и не вычитает.
 *
 * Пометка словом, а не звёздочкой: звёздочка требует легенды, а легенде в окне
 * места нет — и читается она как «что-то тут обязательно» ровно до тех пор,
 * пока не найдёшь, где объяснено, что именно.
 */
function FieldLabel({
  children,
  required = false,
  hint,
}: {
  children: ReactNode;
  required?: boolean;
  hint?: string;
}) {
  return (
    // `Label` сам по себе `flex` с зазором, так что пометка отделяется от
    // подписи без дополнительных отступов.
    <Label className="font-mono text-xs text-soft" title={hint}>
      {children}
      <span className="text-dim font-normal">{required ? 'required' : 'optional'}</span>
    </Label>
  );
}

interface SourceRowProps {
  source: SourceView;
  busy: boolean;
  open: boolean;
  onToggle: () => void;
  onRefresh: () => void;
  onDelete: () => void;
}

function SourceRow({ source, busy, open, onToggle, onRefresh, onDelete }: SourceRowProps) {
  const Chevron = open ? ChevronDown : ChevronRight;
  const broken = source.sets.filter((set) => set.error).length;
  return (
    <div className="p-2 min-w-0">
      <div className="flex items-center gap-2 min-w-0">
        <button
          type="button"
          onClick={onToggle}
          className="p-0.5 text-dim hover:text-strong bg-transparent border-none cursor-pointer shrink-0"
          title={open ? 'Hide the contracts' : 'Show the contracts'}
        >
          <Chevron className="size-3.5" />
        </button>
        <div className="min-w-0 flex-1">
          <div className="flex items-center gap-1.5 min-w-0">
            <span className="font-mono text-xs text-strong truncate">{source.label}</span>
            <span className="shrink-0 font-mono text-[10px] text-dim border border-edge rounded px-1">
              {source.kind}
            </span>
            {source.git_ref && (
              <span className="shrink-0 font-mono text-[10px] text-dim">{source.git_ref}</span>
            )}
          </div>
          <div className="font-mono text-[11px] text-dim truncate" title={source.location}>
            {source.location}
          </div>
          <div className="font-mono text-[11px] text-dim">
            {source.files} files · {source.sets.length} contracts
            {/* Сломанные — отдельным числом и цветом. Без него заголовок врёт
                самым обидным образом: «19 contracts» читается как «девятнадцать
                готовых к работе», а в выпадающем списке настроек топика их
                оказывается один. */}
            {broken > 0 && <span className="text-brand"> · {broken} broken</span>}
            {source.fetched_at && ` · fetched ${source.fetched_at.slice(0, 19).replace('T', ' ')}`}
          </div>
        </div>
        <button
          type="button"
          onClick={onRefresh}
          disabled={busy}
          className="p-1 text-dim hover:text-brand disabled:opacity-50 bg-transparent border-none cursor-pointer shrink-0"
          title="Fetch this source again"
        >
          <RotateCw className="size-3.5" />
        </button>
        <button
          type="button"
          onClick={onDelete}
          disabled={busy}
          className="p-1 text-dim hover:text-strong disabled:opacity-50 bg-transparent border-none cursor-pointer shrink-0"
          title="Remove this source"
        >
          <Trash2 className="size-3.5" />
        </button>
      </div>

      {source.error && (
        <div className="font-mono text-[11px] text-brand break-words pl-6">{source.error}</div>
      )}

      {open && source.sets.length > 0 && (
        <div className="mt-2 pl-6 space-y-0.5">
          {source.sets.map((set) => (
            // Подсказка живёт на КАЖДОЙ строке своя, а не одна на всю запись.
            // Висела она на этой обёртке — и накрывала собой обе строки: на
            // обрезанном тексте ошибки всплывал полный путь к файлу, то есть
            // ровно то, что и так написано строкой выше. А сама ошибка, которая
            // в окно не влезает, не показывалась целиком нигде.
            <div key={set.entry} className="min-w-0 rounded px-1 py-0.5 hover:bg-edge">
              <div className="font-mono text-[11px] text-soft truncate" title={set.entry}>
                {shortPath(set.entry)}
              </div>
              {/* Что это за типы внутри — здесь не разбирают: сюда приходят за
                  списком контрактов, а тип выбирают уже на топике. А вот
                  ОШИБКУ разбора молчать нельзя — ради неё сломанные наборы и
                  показываются вообще: иначе человеку нечего чинить, а в списке
                  настроек топика их просто нет. */}
              {set.error && (
                // В строке — первая строка ошибки, в подсказке — ошибка
                // целиком: у незарезолвленного импорта за первой строкой идёт
                // перечисление каталогов, где искали, и оно-то и объясняет, что
                // делать.
                <div className="font-mono text-[11px] text-brand truncate" title={set.error}>
                  {set.error.split('\n')[0]}
                </div>
              )}
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
