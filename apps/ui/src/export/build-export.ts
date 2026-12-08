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

/**
 * Fetches one file of the built app. The server answers an unknown path under
 * the base with index.html and HTTP 200 (the SPA fallback), for example on a
 * replica that runs a different build during a rollout. That HTML is never a
 * script, a stylesheet, or a font, so only the index itself may be HTML.
 */
async function fetchFile(url: string, html: 'html' | 'not-html', signal: AbortSignal): Promise<Response> {
  const res = await fetch(url, { signal });
  if (!res.ok) throw new Error(`cannot read ${url}: ${res.status} ${res.statusText}`);
  if (html === 'not-html' && (res.headers.get('content-type') ?? '').startsWith('text/html')) {
    throw new Error(`cannot read ${url}: the server returned an HTML page, not the file`);
  }
  return res;
}

async function fetchText(url: string, signal: AbortSignal, html: 'html' | 'not-html' = 'not-html'): Promise<string> {
  return (await fetchFile(url, html, signal)).text();
}

async function fetchBytes(url: string, signal: AbortSignal): Promise<Uint8Array> {
  return new Uint8Array(await (await fetchFile(url, 'not-html', signal)).arrayBuffer());
}

/** How long an export may spend fetching and reading the app's files. */
export const EXPORT_TIMEOUT_MS = 60_000;

const ASSET_TYPES: Record<string, string> = {
  woff2: 'font/woff2',
  woff: 'font/woff',
  ttf: 'font/ttf',
  svg: 'image/svg+xml',
  png: 'image/png',
};

function assetType(url: string): string {
  const ext = new URL(url).pathname.split('.').pop()!.toLowerCase();
  return ASSET_TYPES[ext] ?? 'application/octet-stream';
}

/**
 * Replaces every `url(...)` in a stylesheet with a data: URL of the file it
 * names, resolved against the stylesheet's own URL. In the built CSS these are
 * the bundled woff2 fonts, which a downloaded copy could not otherwise reach.
 * A reference that already is a data: URL, or a `#fragment`, stays as it is.
 */
async function inlineCssAssets(css: string, cssUrl: string, signal: AbortSignal): Promise<string> {
  const pattern = /url\(\s*(['"]?)([^'")]+)\1\s*\)/g;
  const refs = new Set<string>();
  for (const match of css.matchAll(pattern)) {
    const ref = match[2]!.trim();
    if (!ref.startsWith('data:') && !ref.startsWith('#')) refs.add(ref);
  }
  const dataUrls = new Map<string, string>();
  await Promise.all(
    [...refs].map(async (ref) => {
      const url = new URL(ref, cssUrl).href;
      dataUrls.set(ref, `data:${assetType(url)};base64,${bytesToBase64(await fetchBytes(url, signal))}`);
    }),
  );
  return css.replace(pattern, (whole: string, _quote: string, ref: string) => {
    const dataUrl = dataUrls.get(ref.trim());
    return dataUrl === undefined ? whole : `url("${dataUrl}")`;
  });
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

function toDataUrl(js: string): string {
  return `data:text/javascript;base64,${bytesToBase64(new TextEncoder().encode(js))}`;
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
async function inlineModuleGraph(doc: Document, indexUrl: string, signal: AbortSignal): Promise<string[]> {
  const entryUrls = [...doc.querySelectorAll<HTMLScriptElement>('script[type="module"][src]')].map(
    (s) => new URL(s.getAttribute('src')!, indexUrl).href,
  );
  if (entryUrls.length === 0) {
    // A dev index points at source modules, not a bundle; the export would open
    // to a blank page. Fail loudly instead.
    throw new Error('no built module bundle to inline — export needs a deployed build, not the dev server');
  }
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
      sources.set(url, await fetchText(url, signal));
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
 * Assembles the export HTML. Styles inline as <style>, with their fonts as
 * data: URLs; the module bundle inlines
 * as base64 data: URLs rather than inline text, because the minified bundle
 * contains `<script` and `<!--` substrings that would derail the HTML parser's
 * script-data states — a data: URL sidesteps all of them.
 *
 * The whole build has one deadline, `timeoutMs`, that covers each request and
 * the reading of its body. A stalled request would otherwise keep the
 * download button busy with no way to retry. When the deadline passes, the
 * build aborts every open request and rejects.
 */
export async function buildExportHtml(payload: RestorePayload, timeoutMs = EXPORT_TIMEOUT_MS): Promise<string> {
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      const error = new Error(`the app's files did not arrive within ${timeoutMs / 1000} s; try again`);
      controller.abort(error);
      reject(error);
    }, timeoutMs);
  });
  try {
    return await Promise.race([assembleExportHtml(payload, controller.signal), deadline]);
  } finally {
    clearTimeout(timer);
    controller.abort(); // a failed file leaves the others in flight; stop them
  }
}

async function assembleExportHtml(payload: RestorePayload, signal: AbortSignal): Promise<string> {
  const base = import.meta.env.BASE_URL; // the build-time UI base: '/' by default, or '/ui/' under a sub-path
  const indexUrl = new URL(`${base}index.html`, location.origin).href;
  const doc = new DOMParser().parseFromString(await fetchText(indexUrl, signal, 'html'), 'text/html');

  const styles: string[] = [];
  for (const link of doc.querySelectorAll<HTMLLinkElement>('link[rel="stylesheet"][href]')) {
    const cssUrl = new URL(link.getAttribute('href')!, indexUrl).href;
    styles.push(`<style>${await inlineCssAssets(await fetchText(cssUrl, signal), cssUrl, signal)}</style>`);
  }

  const scripts = await inlineModuleGraph(doc, indexUrl, signal);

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
