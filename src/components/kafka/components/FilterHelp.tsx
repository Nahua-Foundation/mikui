import { ReactNode } from 'react';
import { CircleHelp } from 'lucide-react';
import { Popover, PopoverContent, PopoverTrigger } from '../../ui/popover';

/** Оператор и что он делает. */
type Row = [token: string, meaning: string];

/**
 * Общие операторы — те, что одинаковы у фильтра имён и у поиска по сообщениям.
 * Порядок — от самого частого к самому редкому.
 *
 * Список один на обе шпаргалки нарочно: синтаксис у них общий, и две копии
 * таблицы разошлись бы молча — на экране это видно только тому, кто открыл оба
 * попоувера подряд.
 */
const SHARED: Row[] = [
  ['text', 'contains "text"'],
  ['^text', 'starts with "text"'],
  ['text$', 'ends with "text"'],
  ['!text', 'does not contain "text"'],
  ['a|b', 'a or b'],
  ['a b', 'both at once'],
];

interface FilterHelpProps {
  /** Строки сверх общих: то, чего в именах топиков не бывает. */
  extra?: Row[];
  /**
   * Пример внизу. Он не дублирует таблицу, а показывает единственное, чего по
   * ней не видно: что условия составляются. У каждого поля он свой — пример
   * имеет смысл только про то, что в этом поле ищут.
   */
  example: ReactNode;
  /** Чем поле занято справа, тем и определяется место иконки. */
  className?: string;
  align?: 'start' | 'end';
}

/**
 * Шпаргалка по синтаксису фильтра — иконка в правом краю поля поиска.
 *
 * Без неё операторы не существуют: угадать, что `$` привязывает к концу имени,
 * нельзя, а placeholder такого не вместит. Попоувер, а не подсказка при
 * наведении: здесь таблица, которую читают, иногда — не отпуская мышь с поля.
 */
export function FilterHelp({ extra, example, className, align = 'start' }: FilterHelpProps) {
  const syntax = extra ? [...SHARED, ...extra] : SHARED;

  return (
    <Popover>
      <PopoverTrigger asChild>
        <button
          type="button"
          title="Filter syntax"
          className={`absolute top-1/2 -translate-y-1/2 flex items-center text-dim hover:text-strong transition-colors cursor-pointer p-0 border-none bg-transparent ${
            className ?? 'right-2'
          }`}
        >
          <CircleHelp className="size-4" />
        </button>
      </PopoverTrigger>
      <PopoverContent align={align} className="p-3 bg-surface border-edge text-soft shadow-peek">
        <div className="font-mono text-xs">
          <div className="mb-2 text-strong">Filter syntax</div>

          <div className="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1">
            {syntax.map(([token, meaning]) => (
              <div key={token} className="contents">
                <span className="text-brand">{token}</span>
                <span className="text-dim">{meaning}</span>
              </div>
            ))}
          </div>

          <div className="mt-3 pt-2 border-t border-edge text-dim">{example}</div>
        </div>
      </PopoverContent>
    </Popover>
  );
}
