import { FIELDS, fieldDef } from '../../filter/catalog';
import { ANY, NONE, escapeRegex, isListOperator, isPresenceMarker } from '../../filter/condition';
import type { Condition, Operator } from '../../filter/condition';
import { formatCondition, parseCondition, readCondition } from '../../filter/grammar';

// The dropdown of the filter bar for each stage of the condition being typed: field, then operator, then value
// (CallsAlt mockup). A pure function, so the stages are testable without rendering.

/** Why a field, or an operator of a field, cannot be picked; null when it can. */
export type SupportedPredicate = (field: string, op?: Operator) => string | null;

/** Why a whole condition, values included, cannot be picked; null when it can. */
export type ConditionPredicate = (c: Condition) => string | null;

export interface ValueSuggestion {
  value: string;
  /** The number of calls with the value, when the source knows it. */
  count?: number;
}

/** The values offered for a field; the bar narrows them by the typed text. */
export type ValueSource = (field: string) => readonly ValueSuggestion[];

/** A note on the values of a field for the dropdown footer, such as "Loading values…", or null. */
export type ValueNote = (field: string) => string | null;

/** The part of a condition picked so far. */
export interface Draft {
  field: string | null;
  op: Operator | null;
  /** Values picked so far for `in` and `not in`. */
  values: readonly string[];
}

export const EMPTY_DRAFT: Draft = { field: null, op: null, values: [] };

export type ItemAction =
  | { kind: 'field'; field: string }
  | { kind: 'op'; op: Operator }
  | { kind: 'value'; value: string }
  | { kind: 'apply' }
  | { kind: 'condition'; condition: Condition };

export interface Item {
  label: string;
  hint: string;
  count?: number;
  /** The reason the item cannot be picked, or undefined when it can. */
  disabledReason?: string;
  action: ItemAction;
}

export interface StageView {
  stage: 'field' | 'op' | 'value';
  title: string;
  foot: string;
  items: Item[];
  /** The value note of the field, such as "Loading values…"; the dropdown shows it even with no items. */
  note?: string;
}

/** The most values listed at once; the footer says how many matched. */
export const MAX_VALUES = 8;

const OP_HINT: Record<Operator, string> = {
  '=': 'is',
  '!=': 'is not',
  '=~': 'matches regex',
  '!~': 'does not match regex',
  in: 'is one of',
  'not in': 'is none of',
  '>': 'longer than',
  '>=': 'at least',
  '<': 'shorter than',
  '<=': 'at most',
  between: 'in a range',
};

const DURATION_PRESETS = ['10ms', '100ms', '500ms', '1s', '3s', '5s'];
const RANGE_PRESETS = ['100ms..500ms', '500ms..2s', '1s..5s'];

function orNull(reason: string | null): string | undefined {
  return reason === null ? undefined : reason;
}

export interface StageInput {
  draft: Draft;
  text: string;
  /** The fields the bar lists, in order. */
  fields: readonly string[];
  /** True when the bar also takes a call parameter typed by hand, such as `user.tenant`, which `fields` cannot list. */
  params?: boolean;
  supported: SupportedPredicate;
  /** Checks the values too, such as `None` on a backend that cannot match it; `supported` alone when absent. */
  conditionReason?: ConditionPredicate;
  values: ValueSource;
  valueNote?: ValueNote;
}

const FIELD_FOOT = 'Pick a field, or type a word to search in the method name. All filters must match.';
const FIELD_FOOT_PARAMS =
  'Pick a field, type a call parameter name, or type a word to search in the method name. All filters must match.';

/** The fields of the catalog, in catalog order. */
export const ALL_FIELDS: readonly string[] = FIELDS.map((f) => f.name);

export function stageView({
  draft,
  text,
  fields,
  params = false,
  supported,
  conditionReason,
  values,
  valueNote,
}: StageInput): StageView {
  const reasonOf = (c: Condition): string | undefined => orNull(conditionReason ? conditionReason(c) : supported(c.field, c.op));
  const typed = text.trim();
  const needle = typed.toLowerCase();
  const offered = (field: string): boolean => fields.includes(field) || (params && fieldDef(field)?.kind === 'param');

  if (draft.field === null) {
    const items: Item[] = fields
      .filter((name) => name.toLowerCase().includes(needle))
      .map((name) => ({
        label: name,
        hint: fieldDef(name)?.hint ?? '',
        disabledReason: orNull(supported(name)),
        action: { kind: 'field', field: name },
      }));
    if (typed !== '') {
      // A whole condition typed at once, such as `duration>1s`. One with a bad value, such as `duration>slow`, is
      // offered too: picking it shows the validation error and keeps the text for correcting.
      const parsed = parseCondition(typed);
      const read = parsed.ok ? parsed : readCondition(typed);
      const typedCondition = read.ok && offered(read.condition.field) ? read.condition : null;
      if (typedCondition !== null) {
        const c = typedCondition;
        items.unshift({
          label: formatCondition(c),
          hint: 'Add this filter',
          disabledReason: reasonOf(c),
          action: { kind: 'condition', condition: c },
        });
      }
      // A word searches the method name, as the old search box did.
      if (fields.includes('method') && !parsed.ok && typedCondition === null && !typed.includes(' ')) {
        const c: Condition = { field: 'method', op: '=~', values: [escapeRegex(typed)] };
        items.push({
          label: `method =~ ${typed}`,
          hint: 'Search in the method name',
          disabledReason: reasonOf(c),
          action: { kind: 'condition', condition: c },
        });
      }
      // A name outside the catalog, such as `user.tenant`, is a call parameter.
      if (!parsed.ok && !fields.includes(typed) && offered(typed)) {
        items.push({
          label: typed,
          hint: 'Call parameter',
          disabledReason: orNull(supported(typed)),
          action: { kind: 'field', field: typed },
        });
      }
    }
    return {
      stage: 'field',
      title: 'Filter by',
      foot: params ? FIELD_FOOT_PARAMS : FIELD_FOOT,
      items,
    };
  }

  const def = fieldDef(draft.field);
  if (draft.op === null) {
    return {
      stage: 'op',
      title: `Operator for ${draft.field}`,
      foot: 'Backspace returns to the field.',
      items: (def?.operators ?? [])
        .filter((op) => op.startsWith(needle))
        .map((op) => ({
          label: op,
          hint: OP_HINT[op],
          disabledReason: orNull(supported(draft.field!, op)),
          action: { kind: 'op', op },
        })),
    };
  }

  const multi = isListOperator(draft.op);
  const items: Item[] = [];
  if (multi && draft.values.length > 0 && typed === '') {
    const n = draft.values.length;
    items.push({ label: `Apply ${n} ${n === 1 ? 'value' : 'values'}`, hint: 'Enter', action: { kind: 'apply' } });
  }
  // The values are checked as a condition too: a typed `None` on a build without it would only make a disabled token.
  const valueReason = (value: string): string | undefined => reasonOf({ field: draft.field!, op: draft.op!, values: [value] });
  if (typed !== '') {
    items.push({ label: `Use "${typed}"`, hint: 'as typed', disabledReason: valueReason(typed), action: { kind: 'value', value: typed } });
  }

  let foot: string;
  let note: string | undefined;
  if (def?.kind === 'duration') {
    const presets = draft.op === 'between' ? RANGE_PRESETS : DURATION_PRESETS;
    for (const p of presets.filter((v) => v.includes(needle))) items.push({ label: p, hint: '', action: { kind: 'value', value: p } });
    foot = draft.op === 'between' ? 'Type a range such as 100ms..2s.' : 'Type any duration such as 250ms or 1.5s.';
  } else {
    if (def?.optional && (draft.op === '=' || draft.op === '!=') && typed === '') {
      for (const [value, hint] of [
        [NONE, `no ${draft.field}`],
        [ANY, `any ${draft.field}`],
      ] as const) {
        items.push({ label: value, hint, disabledReason: valueReason(value), action: { kind: 'value', value } });
      }
    }
    // A closed field lists its catalog values in catalog order, with the counts the source has for them.
    const source = values(draft.field);
    const counts = new Map(source.map((s) => [s.value, s.count]));
    const known: readonly ValueSuggestion[] = def?.values?.map((value) => ({ value, count: counts.get(value) })) ?? source;
    const op = draft.op;
    // `=` and `!=` read the words None and Any as presence, so a listed value spelled so can only be picked with `in`.
    const matching = known.filter(
      (s) =>
        s.value.toLowerCase().includes(needle) &&
        !draft.values.includes(s.value) &&
        !isPresenceMarker(s.value, op, def?.optional ?? false),
    );
    // A listed value stands for itself, so under a regex operator it becomes the pattern that matches it alone.
    const regex = op === '=~' || op === '!~';
    for (const s of matching.slice(0, MAX_VALUES)) {
      const value = regex ? `^${escapeRegex(s.value)}$` : s.value;
      items.push({ label: s.value, hint: '', count: s.count, action: { kind: 'value', value } });
    }
    const shown = matching.length > MAX_VALUES ? `Showing ${MAX_VALUES} of ${matching.length.toLocaleString('en-US')} values. ` : '';
    note = valueNote?.(draft.field) ?? undefined;
    foot = (note !== undefined ? `${note} ` : '') + shown + (multi ? 'Pick several values, then press Enter.' : 'Type to search, or enter your own value.');
  }
  return { stage: 'value', title: `Values for ${draft.field}`, foot, items, note };
}
