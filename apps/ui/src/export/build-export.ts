import { bytesToBase64, RESTORE_GLOBAL } from './restore';
import type { RestorePayload } from './restore';

// Builds the self-contained HTML file (design 10b, option 2): fetch the app's
// own built JS + CSS, inline them along with the fonts the CSS loads, and embed
// the restore payload. The result opens and renders offline with no backend.
//
// The bundle is inlined, so a working file only comes out of a *built* app (a
// deployment or `vite preview`). Under `vite dev` the index points at source
// modules, so an export made there is not self-contained — the button targets
// a deployed build.
//
// Fonts: the stylesheet names the bundled woff2 files by URL, and a URL does
// not load from a file on disk. The Latin subsets of Inter and JetBrains Mono
// are inlined as data: URLs (about 120 KB of base64). The other subsets are
// dropped, so text in another script falls back to the system fonts that the
// font stacks end in. Inlining all 13 subsets would add about 410 KB to every
// export for glyphs that a Java stack trace rarely contains.

/** Whole-export deadline covering asset fetches and body reads, in milliseconds. */
const EXPORT_TIMEOUT_MS = 60_000;

interface ExportFetcher {
  text(url: string, html?: 'html' | 'not-html'): Promise<string>;
  bytes(url: string): Promise<Uint8Array>;
}

/**
 * Builds a fetcher bound to one export's AbortSignal and pending-URL map.
 *
 * Every request stays in `pending` until its response body finishes reading so
 * a deadline error names the stalled file URLs. The server responds to an
 * unknown path under the base with index.html and HTTP 200 (the SPA fallback),
 * for example on a replica running a different build during a rollout; only
 * the index itself may be HTML.
 */
function createExportFetcher(signal: AbortSignal, pending: Map<string, number>): ExportFetcher {
  const fetchResponse = async (url: string, html: 'html' | 'not-html'): Promise<Response> => {
    const res = await fetch(url, { signal });
    if (!res.ok) throw new Error(`cannot read ${url}: ${res.status} ${res.statusText}`);
    if (html === 'not-html' && (res.headers.get('content-type') ?? '').startsWith('text/html')) {
      throw new Error(`cannot read ${url}: the server returned an HTML page, not the file`);
    }
    return res;
  };

  const track = async <T>(url: string, read: () => Promise<T>): Promise<T> => {
    pending.set(url, (pending.get(url) ?? 0) + 1);
    try {
      return await read();
    } finally {
      const left = (pending.get(url) ?? 1) - 1;
      if (left <= 0) pending.delete(url);
      else pending.set(url, left);
    }
  };

  return {
    text: (url, html = 'not-html') => track(url, async () => (await fetchResponse(url, html)).text()),
    bytes: (url) => track(url, async () => new Uint8Array(await (await fetchResponse(url, 'not-html')).arrayBuffer())),
  };
}

function timeoutMessage(pending: ReadonlyMap<string, number>, timeoutMs: number): string {
  const seconds = timeoutMs / 1000;
  const urls = [...pending.keys()];
  if (urls.length === 0) {
    return `export did not finish within ${seconds} s; try again`;
  }
  const rest = urls.length - 1;
  const target = rest === 0 ? urls[0]! : `${urls[0]!} and ${rest} other ${rest === 1 ? 'file' : 'files'}`;
  return `cannot read ${target}: no complete response within ${seconds} s; try again`;
}

function escapeHtml(s: string): string {
  return s.replace(/[&<>]/g, (c) => (c === '&' ? '&amp;' : c === '<' ? '&lt;' : '&gt;'));
}

// JSON in an inline <script> must not carry a raw '<' (could open a tag) or a
// U+2028/U+2029 line separator (illegal raw in a JS string), or the embedded
// payload can break out of the element or the parse. Built from char codes so
// no literal separator ever appears in this source file.
function escapeForInlineScript(json: string): string {
  return json
    .split('<')
    .join('\\u003c')
    .split(String.fromCharCode(0x2028))
    .join('\\u2028')
    .split(String.fromCharCode(0x2029))
    .join('\\u2029');
}

const FONT_FACE = /@font-face\s*\{[^}]*\}/g;
const FONT_URL = /url\(\s*(['"]?)([^'")]+)\1\s*\)/g;

/**
 * Whether an @font-face rule covers Basic Latin: its `unicode-range` holds
 * U+0041, or it has no range and so covers everything.
 */
function coversBasicLatin(fontFace: string): boolean {
  const declared = /unicode-range\s*:\s*([^;}]+)/i.exec(fontFace);
  if (declared === null) return true;
  return declared[1]!.split(',').some((part) => {
    const range = /U\+([0-9a-f?]+)(?:-([0-9a-f]+))?/i.exec(part.trim());
    if (range === null) return false;
    const from = parseInt(range[1]!.replace(/\?/g, '0'), 16);
    const to = range[2] !== undefined ? parseInt(range[2], 16) : parseInt(range[1]!.replace(/\?/g, 'F'), 16);
    return from <= 0x41 && 0x41 <= to;
  });
}

/**
 * Makes the fonts of a stylesheet work in a single offline file: an @font-face
 * rule that covers Basic Latin gets its font inlined as a data: URL, and every
 * other @font-face rule is removed, so the font stack's system fallback covers
 * the other scripts. A Latin font that cannot be fetched fails the export with
 * the font's URL and the HTTP status, rather than leaving the file with a font
 * it cannot load or silently replacing it.
 */
async function inlineFonts(css: string, cssUrl: string, fetcher: ExportFetcher): Promise<string> {
  const rules = [...new Set(css.match(FONT_FACE) ?? [])];
  const replacements = await Promise.all(
    rules.map(async (rule): Promise<[string, string]> => {
      if (!coversBasicLatin(rule)) return [rule, ''];
      const urls = [...rule.matchAll(FONT_URL)].map((m) => m[2]!).filter((u) => !u.startsWith('data:'));
      let inlined = rule;
      for (const url of new Set(urls)) {
        const bytes = await fetcher.bytes(new URL(url, cssUrl).href);
        const type = url.endsWith('.woff') ? 'font/woff' : 'font/woff2';
        inlined = inlined.split(url).join(`data:${type};base64,${bytesToBase64(bytes)}`);
      }
      return [rule, inlined];
    }),
  );
  let out = css;
  for (const [rule, replacement] of replacements) out = out.split(rule).join(replacement);
  return out;
}

function toDataUrl(js: string): string {
  return `data:text/javascript;base64,${bytesToBase64(new TextEncoder().encode(js))}`;
}

/**
 * Fails when the index the server serves names other entry modules than the
 * ones this page runs. Vite names a bundle file after a hash of its content,
 * so the entry's file name identifies the build. After an upgrade or a
 * rollback, the server can serve a build that the open page did not load, and
 * the export would package that one: an older build can lack the tab the
 * payload reopens on. A page that loaded no entry module by URL (a test
 * document) has nothing to compare, and the check passes.
 */
function assertSameBuild(entryUrls: string[]): void {
  const running = [...document.querySelectorAll<HTMLScriptElement>('script[type="module"][src]')].map((s) => s.src);
  if (running.length === 0) return;
  const same = running.length === entryUrls.length && running.every((url) => entryUrls.includes(url));
  if (!same) {
    throw new Error('the server now serves another build of the UI than this page runs; reload the page and download again');
  }
}

/**
 * Inlines a code-split module graph into stand-alone <script> tags. Vite emits
 * one entry <script src> plus a <link rel=modulepreload> per vendor chunk, and
 * the chunks import each other by relative path (`import "./antd-abc.js"`) —
 * paths that resolve against a data: URL to nothing, so a naive inline of the
 * entry alone would break. Instead, every chunk's cross-chunk import is rewritten
 * to the imported chunk's own data: URL. Encoding runs dependency-first (a chunk
 * is encoded only once all chunks it imports are encoded), so each rewritten
 * data: URL already carries its dependencies. Only the entries need a <script>
 * tag; the rest are pulled in transitively by the rewritten imports.
 *
 * Falls back to a plain inline when there is a single chunk and nothing to
 * rewrite, matching the pre-split output.
 */
async function inlineModuleGraph(doc: Document, indexUrl: string, fetcher: ExportFetcher): Promise<string[]> {
  const entryUrls = [...doc.querySelectorAll<HTMLScriptElement>('script[type="module"][src]')].map(
    (s) => new URL(s.getAttribute('src')!, indexUrl).href,
  );
  if (entryUrls.length === 0) {
    // A dev index points at source modules, not a bundle; the export would open
    // to a blank page. Fail loudly instead.
    throw new Error('no built module bundle to inline — export needs a deployed build, not the dev server');
  }
  assertSameBuild(entryUrls);
  const preloadUrls = [...doc.querySelectorAll<HTMLLinkElement>('link[rel="modulepreload"][href]')].map(
    (l) => new URL(l.getAttribute('href')!, indexUrl).href,
  );

  // Fetch every chunk once, keyed by both its absolute URL and its bare file
  // name — cross-chunk imports reference the file name (`./antd-abc.js`).
  const chunkUrls = [...new Set([...entryUrls, ...preloadUrls])];
  const sources = new Map<string, string>();
  const nameToUrl = new Map<string, string>();
  await Promise.all(
    chunkUrls.map(async (url) => {
      sources.set(url, await fetcher.text(url));
      nameToUrl.set(url.slice(url.lastIndexOf('/') + 1), url);
    }),
  );

  // Edges: which chunks each chunk imports, by scanning for the sibling file
  // names it references. Rewrite happens against these exact quoted specifiers.
  const specifiersOf = (url: string): string[] =>
    [...nameToUrl.keys()].filter((name) => sources.get(url)!.includes(name) && name !== url.slice(url.lastIndexOf('/') + 1));

  const dataUrls = new Map<string, string>();
  // Dependency-first encoding: repeat until every chunk is encoded, taking any
  // chunk whose imports are all already encoded. A chunk-level import cycle
  // (which Vite's entry/vendor splits never produce) would stall this loop.
  let progress = true;
  while (dataUrls.size < chunkUrls.length && progress) {
    progress = false;
    for (const url of chunkUrls) {
      if (dataUrls.has(url)) continue;
      const deps = specifiersOf(url).map((name) => nameToUrl.get(name)!);
      if (!deps.every((dep) => dataUrls.has(dep))) continue;
      let js = sources.get(url)!;
      for (const name of specifiersOf(url)) {
        js = js.split(`"./${name}"`).join(`"${dataUrls.get(nameToUrl.get(name)!)!}"`);
        js = js.split(`'./${name}'`).join(`'${dataUrls.get(nameToUrl.get(name)!)!}'`);
      }
      dataUrls.set(url, toDataUrl(js));
      progress = true;
    }
  }
  if (dataUrls.size < chunkUrls.length) {
    throw new Error('cannot inline the module bundle — its chunks form an import cycle');
  }

  return entryUrls.map((url) => `<script type="module" src="${dataUrls.get(url)!}"></script>`);
}

/**
 * Assembles the export HTML. Styles inline as `<style>`, with their Basic Latin
 * fonts made to work offline (see inlineFonts); the module bundle inlines as
 * base64 data: URLs rather than inline text, because the minified bundle
 * contains `<script` and `<!--` substrings that would derail the HTML parser's
 * script-data states.
 *
 * One deadline, `timeoutMs` (60 s by default), covers every request and the
 * reading of its body across the whole export. When the deadline passes, the
 * build aborts every open request and rejects with the stalled file URLs. A
 * failed file also aborts sibling requests still in flight.
 */
export async function buildExportHtml(payload: RestorePayload, timeoutMs = EXPORT_TIMEOUT_MS): Promise<string> {
  const controller = new AbortController();
  const pending = new Map<string, number>();
  const fetcher = createExportFetcher(controller.signal, pending);
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      const error = new Error(timeoutMessage(pending, timeoutMs));
      reject(error);
      controller.abort(error);
    }, timeoutMs);
  });
  try {
    return await Promise.race([assembleExportHtml(payload, fetcher), deadline]);
  } finally {
    clearTimeout(timer);
    controller.abort(); // a failed file leaves sibling requests in flight; stop them
  }
}

async function assembleExportHtml(payload: RestorePayload, fetcher: ExportFetcher): Promise<string> {
  const base = import.meta.env.BASE_URL; // the build-time UI base: '/' by default, or '/ui/' under a sub-path
  const indexUrl = new URL(`${base}index.html`, location.origin).href;
  const doc = new DOMParser().parseFromString(await fetcher.text(indexUrl, 'html'), 'text/html');

  const styles: string[] = [];
  for (const link of doc.querySelectorAll<HTMLLinkElement>('link[rel="stylesheet"][href]')) {
    const cssUrl = new URL(link.getAttribute('href')!, indexUrl).href;
    styles.push(`<style>${await inlineFonts(await fetcher.text(cssUrl), cssUrl, fetcher)}</style>`);
  }

  const scripts = await inlineModuleGraph(doc, indexUrl, fetcher);

  const json = escapeForInlineScript(JSON.stringify(payload));

  return [
    '<!doctype html>',
    '<html lang="en"><head><meta charset="utf-8">',
    '<meta name="viewport" content="width=device-width, initial-scale=1.0">',
    `<title>Profiler — ${escapeHtml(payload.pkPath)}</title>`,
    ...styles,
    `<script>window.${RESTORE_GLOBAL} = ${json};</script>`,
    '</head><body><div id="root"></div>',
    ...scripts,
    '</body></html>',
  ].join('\n');
}

/** Triggers a browser download of the built HTML, no backend involved. */
export function downloadHtml(html: string, filename: string): void {
  const url = URL.createObjectURL(new Blob([html], { type: 'text/html' }));
  const a = document.createElement('a');
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}