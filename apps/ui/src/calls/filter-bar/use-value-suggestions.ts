import { useEffect, useState } from 'react';

import { fetchStats } from '../../api/endpoints';
import type { Capabilities } from '../../filter/capabilities';
import type { Condition } from '../../filter/condition';
import { formatCondition } from '../../filter/grammar';
import type { ValueSuggestion } from './suggestions';

// Value suggestions for the filter bar from /stats (redesign plan §4.3): the most frequent values of the field in the
// window, under the other conditions of the draft, with their call counts.

/** The most values one request lists. */
export const SUGGESTION_LIMIT = 50;
/** The pause after the last change before a request goes out. */
export const SUGGESTION_DEBOUNCE_MS = 250;

/** The `group_by` names that are not fields. A call param with such a name cannot be grouped by (02 §2.9). */
const NOT_FIELDS: readonly string[] = ['time', 'param_name'];

/** True when /stats can list the values of the field. */
export function canListValues(field: string, caps: Capabilities | null | undefined): boolean {
  return !!caps && !NOT_FIELDS.includes(field) && caps.canGroupBy(field);
}

export type ValueSuggestionsState =
  | { kind: 'loading'; field: string }
  | {
      kind: 'ready';
      field: string;
      values: ValueSuggestion[];
      /** The number of distinct values; a lower bound when `approximate`. */
      distinct: number;
      /** The counts are estimates of a high-cardinality grouping (02 §2.9). */
      approximate: boolean;
      /** The result is incomplete, so the counts may be low. */
      partial: boolean;
    }
  | { kind: 'failed'; field: string };

export interface ValueSuggestionsInput {
  /** The field whose values the bar lists, or null. */
  field: string | null;
  fromMs: number | null;
  toMs: number | null;
  /** The draft conditions; those on `field` itself are left out, so they do not hide its other values. */
  conditions: readonly Condition[];
  /**
   * The pod tuples of an old link's selection, sent as /calls sends them; undefined without a selection, and null
   * while they wait for /pods, which holds the request back.
   */
  pods?: readonly string[] | null;
  caps: Capabilities | null | undefined;
}

/**
 * Loads the values of the field from `/stats?group_by=<field>`, or returns null when /stats cannot group by it, so
 * the caller falls back on its own source. A newer input aborts the older request.
 */
export function useValueSuggestions({
  field,
  fromMs,
  toMs,
  conditions,
  pods,
  caps,
}: ValueSuggestionsInput): ValueSuggestionsState | null {
  const groupable = field !== null && fromMs !== null && toMs !== null && pods !== null && canListValues(field, caps);
  const filters = groupable
    ? conditions.filter((c) => c.field !== field && caps!.conditionReason(c) === null).map(formatCondition)
    : [];
  // No selection (null) and a selection with no pod ([]) ask for different things, so the key tells them apart.
  const key = groupable ? JSON.stringify([field, fromMs, toMs, filters, pods ?? null]) : null;
  const [state, setState] = useState<ValueSuggestionsState | null>(null);

  useEffect(() => {
    if (key === null) {
      setState(null);
      return;
    }
    const f = field!;
    // An old link's selection with no pod in the window selects no call; an empty `pod` list would select them all.
    if (pods?.length === 0) {
      setState({ kind: 'ready', field: f, values: [], distinct: 0, approximate: false, partial: false });
      return;
    }
    setState({ kind: 'loading', field: f });
    const controller = new AbortController();
    const timer = setTimeout(() => {
      fetchStats({ fromMs: fromMs!, toMs: toMs!, filters, pods: pods ?? undefined, groupBy: f, limit: SUGGESTION_LIMIT }, controller.signal)
        .then((data) => {
          const values = data.rows.map((r) => ({ value: r.key, count: r.count }));
          setState({ kind: 'ready', field: f, values, distinct: data.distinct, approximate: data.approximate, partial: data.partial });
        })
        .catch(() => {
          if (!controller.signal.aborted) setState({ kind: 'failed', field: f });
        });
    }, SUGGESTION_DEBOUNCE_MS);
    return () => {
      clearTimeout(timer);
      controller.abort();
    };
    // `key` serializes every input the request reads.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key]);

  return key === null ? null : state;
}

/** The footer note for the suggestions of a field, or null. */
export function suggestionNote(state: ValueSuggestionsState | null, field: string): string | null {
  if (state === null || state.field !== field) return null;
  if (state.kind === 'loading') return 'Loading values…';
  if (state.kind === 'failed') return 'Could not load values; enter your own.';
  const notes: string[] = [];
  if (state.distinct > state.values.length) {
    const total = `${state.approximate ? 'at least ' : ''}${state.distinct.toLocaleString('en-US')}`;
    notes.push(`The ${state.values.length} most frequent of ${total} values.`);
  }
  if (state.approximate) notes.push('The counts are estimates.');
  if (state.partial) notes.push('The result is incomplete, so the counts may be low.');
  return notes.length > 0 ? notes.join(' ') : null;
}

const NO_NAMES: readonly string[] = [];

/**
 * The call param names in the window, most frequent first, from `/stats?group_by=param_name`, so the bar can offer
 * them as fields. The request counts the whole window, so it goes out only once `listed` is true in that window, and
 * opening the field list again reuses the answer. Empty until the names of this window load, and when the backend
 * cannot group by param name.
 */
export function useParamNames(
  fromMs: number | null,
  toMs: number | null,
  caps: Capabilities | null | undefined,
  listed: boolean,
): readonly string[] {
  const enabled = fromMs !== null && toMs !== null && !!caps && caps.canGroupBy('param_name');
  const key = enabled ? `${fromMs}:${toMs}` : null;
  // The last window the field list was open in. Closing the list does not cancel the request of its window.
  const [wanted, setWanted] = useState<string | null>(null);
  const [loaded, setLoaded] = useState<{ key: string; names: readonly string[] } | null>(null);

  useEffect(() => {
    if (listed) setWanted(key);
  }, [listed, key]);

  const requested = key !== null && wanted === key;
  useEffect(() => {
    if (!requested) return;
    const controller = new AbortController();
    fetchStats({ fromMs: fromMs!, toMs: toMs!, groupBy: 'param_name', limit: SUGGESTION_LIMIT }, controller.signal)
      .then((data) => {
        if (!controller.signal.aborted) setLoaded({ key: key!, names: data.rows.map((r) => r.key) });
      })
      // Without the names, the bar still takes a param name typed by hand.
      .catch(() => {});
    return () => controller.abort();
    // `key` serializes the window.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [requested, key]);

  return loaded !== null && loaded.key === key ? loaded.names : NO_NAMES;
}
