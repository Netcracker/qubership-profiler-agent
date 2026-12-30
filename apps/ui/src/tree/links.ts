import type { ConfigLink } from '../api/types';
import type { ParamWire, TreeNodeWire, TreeWire } from '../msgpack/tree-wire';

// Link-outs from one call to a tracing or logging system (02 §2.8). The
// operator configures URL templates, `/config` serves them, and this module
// fills in the placeholders. The server never sees an expanded URL.

/** The placeholders a template may use (02 §2.8). */
export const LINK_PLACEHOLDERS = ['trace_id', 'from_ms', 'to_ms', 'namespace', 'service', 'pod'] as const;

export type LinkPlaceholder = (typeof LINK_PLACEHOLDERS)[number];

/** What this call has for each placeholder; null when it has no value. */
export type LinkValues = Record<LinkPlaceholder, string | null>;

/** `missing`: the template uses placeholders this call has no value for. */
export type ExpandedLink = { kind: 'ready'; url: string } | { kind: 'missing'; placeholders: LinkPlaceholder[] };

const PLACEHOLDER = /\{([a-z_]+)\}/g;

function isPlaceholder(name: string): name is LinkPlaceholder {
  return (LINK_PLACEHOLDERS as readonly string[]).includes(name);
}

/**
 * Fills a URL template. Each value is percent-encoded the way
 * `encodeURIComponent` does, so a pod name or a trace ID cannot add a query
 * parameter or change the path. Braces that name no known placeholder are part
 * of the URL and are left as they are, as 02 §2.8 requires: a LogQL stream
 * selector such as `{app="x"}` or a regexp escape such as `\x{a0}` keeps them.
 */
export function expandLink(template: string, values: LinkValues): ExpandedLink {
  const missing = new Set<LinkPlaceholder>();
  const url = template.replace(PLACEHOLDER, (whole, name: string) => {
    if (!isPlaceholder(name)) return whole;
    const value = values[name];
    if (value === null) {
      missing.add(name);
      return whole;
    }
    return encodeURIComponent(value);
  });
  return missing.size > 0 ? { kind: 'missing', placeholders: [...missing] } : { kind: 'ready', url };
}

/**
 * How far the link window reaches past each end of the call (02 §2.8). A log
 * pipeline timestamps a line apart from the clock the agent reads, so a window
 * of the call's exact bounds can miss the call's own log lines.
 */
export const LINK_WINDOW_MARGIN_MS = 1000;

/**
 * The `{from_ms}` and `{to_ms}` values of a call that starts at `startMs` and
 * runs for `durationMs`. `from_ms` needs the start and is the start minus the
 * margin. `to_ms` needs both and is the start plus the duration plus the
 * margin. A bound without its input is null, so a caller that knows the start
 * but not the duration gets a start bound and no end bound.
 */
export function linkWindow(startMs: number | null, durationMs: number | null): Pick<LinkValues, 'from_ms' | 'to_ms'> {
  return {
    from_ms: startMs === null ? null : String(startMs - LINK_WINDOW_MARGIN_MS),
    to_ms: startMs === null || durationMs === null ? null : String(startMs + durationMs + LINK_WINDOW_MARGIN_MS),
  };
}

/**
 * The characters a trace ID may have to fill `{trace_id}` (02 §2.8). The value
 * comes from a request header of the profiled application, and the system a
 * link opens decodes it again, so a `"` in it could change a query such as
 * `trace_id:"{trace_id}"`. The set admits hexadecimal trace IDs and UUIDs.
 */
const LINKABLE_TRACE_ID = /^[0-9A-Za-z_-]+$/;

/**
 * The characters a pod, service, or namespace name may have to fill its
 * placeholder (02 §2.8): the letters, digits, `.`, `_`, and `-` that
 * Kubernetes names and the agent's service names use. The agent reports these
 * names itself, and the logging system a link opens decodes the URL before it
 * parses its query, so a `"` or a `}` in a name could change a selector such
 * as `{pod="{pod}"}`.
 */
const LINKABLE_IDENTITY = /^[0-9A-Za-z._-]+$/;

const IDENTITY_PLACEHOLDERS = ['namespace', 'service', 'pod'] as const;

/** Why a link is unavailable, for the tooltip of its disabled button. */
export function missingReason(placeholders: readonly LinkPlaceholder[]): string {
  if (placeholders.includes('trace_id')) return 'Unavailable: this call carries no trace ID';
  if (placeholders.includes('from_ms') || placeholders.includes('to_ms')) {
    return 'Unavailable: the start time of this call is unknown. Reopen the call from its row in Calls, which passes the start time.';
  }
  return `Unavailable: this call has no value for ${placeholders.map((p) => `{${p}}`).join(', ')}`;
}

/**
 * The param names the agent records a trace ID under, in order of preference:
 * `trace.id` from the Jaeger and OpenTelemetry plugins, `brave.trace_id` from
 * the Brave plugin, and the incoming `X-B3-TraceId` header that the servlet
 * instrumentation records.
 */
export const TRACE_ID_PARAMS = ['trace.id', 'brave.trace_id', 'X-B3-TraceId'] as const;

function traceIdOf(params: readonly ParamWire[] | undefined, keyIdxs: readonly number[]): string | null {
  if (params === undefined) return null;
  for (const keyIdx of keyIdxs) {
    const param = params.find((p) => p.paramIdx === keyIdx);
    const value = param?.groups.find((g) => g.value !== '::other' && g.value !== '')?.value;
    if (value !== undefined) return value;
  }
  return null;
}

/**
 * The call's trace ID, or null when the profile holds none. The root's
 * params come first. A tracer that starts its span a few frames down records
 * the ID on that frame, so the search then goes on through the tree, depth
 * first in the order of the `/tree` response, and takes the first ID it meets
 * (02 §2.8). It reads the decoded wire, which keeps that order, rather than the
 * model, which sorts children for display and is rebuilt on every Adjust or
 * Setup edit.
 */
export function findTraceId(wire: TreeWire): string | null {
  const keyIdxs = TRACE_ID_PARAMS.map((name) => wire.params.indexOf(name)).filter((idx) => idx >= 0);
  if (keyIdxs.length === 0) return null;
  const stack: TreeNodeWire[] = [wire.root];
  while (stack.length > 0) {
    const node = stack.pop()!;
    const found = traceIdOf(node.params, keyIdxs);
    if (found !== null) return found;
    // Pushed last to first, so the first child is popped first. One push per
    // child: a spread of a very wide node could pass the engine's argument limit.
    const children = node.children ?? [];
    for (let i = children.length - 1; i >= 0; i--) stack.push(children[i]!);
  }
  return null;
}

/** How many characters of a trace ID the header chip shows. */
export const TRACE_CHIP_CHARS = 12;

/** The trace ID as the header chip shows it: in full up to 12 characters, else its first 12 and an ellipsis. */
export function shortTraceId(traceId: string): string {
  return traceId.length > TRACE_CHIP_CHARS ? `${traceId.slice(0, TRACE_CHIP_CHARS)}…` : traceId;
}

/** A link button of the tree toolbar: where it goes, or why it cannot. */
export interface CallLink {
  label: string;
  kind: ConfigLink['kind'];
  /** null when the link is unavailable; `reason` then says why. */
  url: string | null;
  reason: string | null;
}

/**
 * Expands every configured link for one call, in the operator's order. A trace
 * ID with a character outside `[0-9A-Za-z_-]`, or a pod, service, or namespace
 * name with a character outside `[0-9A-Za-z._-]`, counts as missing (02 §2.8),
 * so a link that uses it is disabled and the other links stay available.
 */
export function callLinks(links: readonly ConfigLink[], values: LinkValues): CallLink[] {
  const unlinkable = new Map<LinkPlaceholder, string>();
  if (values.trace_id !== null && !LINKABLE_TRACE_ID.test(values.trace_id)) {
    unlinkable.set('trace_id', 'Unavailable: the trace ID of this call has characters other than A-Z, a-z, 0-9, _ and -');
  }
  for (const name of IDENTITY_PLACEHOLDERS) {
    const value = values[name];
    if (value !== null && !LINKABLE_IDENTITY.test(value)) {
      unlinkable.set(name, `Unavailable: the ${name} name of this call has characters other than A-Z, a-z, 0-9, ., _ and -`);
    }
  }
  const usable = { ...values };
  for (const name of unlinkable.keys()) usable[name] = null;
  return links.map((link) => {
    const expanded = expandLink(link.url_template, usable);
    if (expanded.kind === 'missing') {
      const rejected = expanded.placeholders.find((p) => unlinkable.has(p));
      const reason = rejected !== undefined ? unlinkable.get(rejected)! : missingReason(expanded.placeholders);
      return { label: link.label, kind: link.kind, url: null, reason };
    }
    // The server rejects any other scheme at startup (02 §2.8). The check is
    // repeated here because the result becomes an href: a `javascript:` URL
    // from a misbehaving server must not turn into a link.
    if (!/^https?:\/\//i.test(expanded.url)) {
      return { label: link.label, kind: link.kind, url: null, reason: 'Unavailable: the link is not an http or https URL' };
    }
    return { label: link.label, kind: link.kind, url: expanded.url, reason: null };
  });
}
