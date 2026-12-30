import { afterEach, describe, expect, it, vi } from 'vitest';

import { buildExportHtml } from './build-export';
import { RESTORE_VERSION } from './restore';
import type { RestorePayload } from './restore';

const INDEX = `<!doctype html><html><head>
<script type="module" crossorigin src="/ui/assets/app.js"></script>
<link rel="stylesheet" crossorigin href="/ui/assets/app.css">
</head><body><div id="root"></div></body></html>`;

// The bundle deliberately carries a <script substring, the exact case a base64
// data: URL is meant to neutralise.
const APP_JS = 'console.log("</script><!-- app --><script>")';

function stubFetch(index: string, js = APP_JS, css = '.hljs{color:red}'): void {
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string) => {
      const u = String(url);
      const body = u.endsWith('index.html') ? index : u.endsWith('.css') ? css : js;
      return { ok: true, status: 200, statusText: 'OK', headers: new Headers(), text: async () => body } as Response;
    }),
  );
}

const FONT_CSS = [
  "@font-face{font-family:'Inter Variable';src:url(/ui/assets/inter-cyrillic-wght-normal-AAAA.woff2) format('woff2-variations');unicode-range:U+0301,U+0400-045F}",
  "@font-face{font-family:'Inter Variable';src:url(/ui/assets/inter-latin-wght-normal-BBBB.woff2) format('woff2-variations');unicode-range:U+0000-00FF,U+0131}",
  "@font-face{font-family:'JetBrains Mono Variable';src:url(\"/ui/assets/jetbrains-mono-latin-wght-normal-CCCC.woff2\") format('woff2-variations');unicode-range:U+00??,U+2000-206F}",
  'body{font-family:var(--pf-font-sans)}',
].join('');

/** A stub that serves the index, a stylesheet with fonts, the bundle, and font bytes; `missing` answers 404. */
function stubFetchWithFonts(missing: string[] = []): string[] {
  const fetched: string[] = [];
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string) => {
      const u = String(url);
      fetched.push(u);
      if (missing.some((m) => u.includes(m))) return { ok: false, status: 404, statusText: 'Not Found', headers: new Headers() } as Response;
      const body = u.endsWith('index.html') ? INDEX : u.endsWith('.css') ? FONT_CSS : APP_JS;
      return {
        ok: true,
        status: 200,
        statusText: 'OK',
        headers: new Headers(),
        text: async () => body,
        // Three bytes per font, named after the file, so each data: URL is recognizable.
        arrayBuffer: async () => new TextEncoder().encode(u.includes('jetbrains') ? 'JBM' : 'INT').buffer,
      } as Response;
    }),
  );
  return fetched;
}

function payload(overrides: Partial<RestorePayload> = {}): RestorePayload {
  return {
    v: RESTORE_VERSION,
    pkPath: 'ns:svc:pod:1:2:3:0',
    tsMs: 5,
    retentionClass: 'long_clean',
    treeB64: 'AQID',
    adjustText: '',
    categoryText: '',
    tabs: [{ op: 'incoming', methodIdx: 3 }],
    activeTab: 'tree',
    ...overrides,
  };
}

describe('buildExportHtml', () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it('inlines the CSS, inlines the JS as a data: URL, and embeds the payload', async () => {
    stubFetch(INDEX);
    const html = await buildExportHtml(payload());

    expect(html).toContain('<style>.hljs{color:red}</style>');
    expect(html).toContain('<script type="module" src="data:text/javascript;base64,');
    // The raw bundle text — with its <script substring — never lands in the
    // document; only its base64 form does.
    expect(html).not.toContain(APP_JS);
    expect(html).toContain('window.__PROFILER_RESTORE__ =');
    expect(html).toContain('ns:svc:pod:1:2:3:0');
  });

  it('inlines the Latin fonts and drops the other subsets, so no font URL is left', async () => {
    const fetched = stubFetchWithFonts();
    const html = await buildExportHtml(payload());

    // btoa('INT') and btoa('JBM'): both Latin faces carry their bytes.
    expect(html).toContain("src:url(data:font/woff2;base64,SU5U) format('woff2-variations')");
    expect(html).toContain('src:url("data:font/woff2;base64,SkJN") format(\'woff2-variations\')');
    // The Cyrillic face is gone, and it was never downloaded.
    expect(html).not.toContain('cyrillic');
    expect(fetched.some((u) => u.includes('cyrillic'))).toBe(false);
    // Nothing in the file points at a font on a server.
    expect(html).not.toContain('.woff2)');
    expect(html).not.toContain('/ui/assets/');
    // The rest of the stylesheet is untouched.
    expect(html).toContain('body{font-family:var(--pf-font-sans)}');
  });

  it('fails loudly when a Latin font cannot be read', async () => {
    stubFetchWithFonts(['jetbrains-mono-latin']);
    await expect(buildExportHtml(payload())).rejects.toThrow(/cannot read .*jetbrains-mono-latin-wght-normal-CCCC\.woff2: 404 Not Found/);
  });

  it('fails loudly when the server answers a font with its HTML fallback', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const u = String(url);
        const html = new Headers({ 'content-type': 'text/html; charset=utf-8' });
        if (u.endsWith('.woff2')) return { ok: true, status: 200, statusText: 'OK', headers: html } as Response;
        const body = u.endsWith('index.html') ? INDEX : u.endsWith('.css') ? '@font-face{src:url(./old.woff2)}' : APP_JS;
        const headers = new Headers(u.endsWith('index.html') ? html : {});
        return { ok: true, status: 200, statusText: 'OK', headers, text: async () => body } as Response;
      }),
    );
    await expect(buildExportHtml(payload())).rejects.toThrow(/cannot read .*old\.woff2: the server returned an HTML page/);
  });

  it('fails when the server serves another build than the page runs', async () => {
    stubFetch(INDEX);
    // The open page loaded an older entry; the server's index now names app.js.
    const running = document.createElement('script');
    running.type = 'module';
    running.src = '/ui/assets/app-older.js';
    document.head.append(running);
    try {
      await expect(buildExportHtml(payload())).rejects.toThrow(/another build of the UI .*reload the page/);
      running.src = '/ui/assets/app.js';
      await expect(buildExportHtml(payload())).resolves.toContain('<script type="module" src="data:text/javascript;base64,');
    } finally {
      running.remove();
    }
  });

  it.each([
    ['stylesheet', 'app.css'],
    ['script', 'app.js'],
  ])('fails loudly when the server answers the %s with its HTML fallback', async (_, asset) => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const u = String(url);
        const html = new Headers({ 'content-type': 'text/html; charset=utf-8' });
        if (u.endsWith('index.html') || u.endsWith(asset)) {
          const body = u.endsWith('index.html') ? INDEX : '<!doctype html><html></html>';
          return { ok: true, status: 200, statusText: 'OK', headers: html, text: async () => body } as Response;
        }
        const body = u.endsWith('.css') ? '.hljs{color:red}' : APP_JS;
        return { ok: true, status: 200, statusText: 'OK', headers: new Headers(), text: async () => body } as Response;
      }),
    );
    await expect(buildExportHtml(payload())).rejects.toThrow(
      new RegExp(`cannot read .*${asset.replace('.', '\\.')}: the server returned an HTML page`),
    );
  });

  it('inlines a font with no unicode-range as woff, and drops a face whose range it cannot read', async () => {
    const css = [
      "@font-face{font-family:'Any';src:url(/ui/assets/any.woff) format('woff')}",
      "@font-face{font-family:'Odd';src:url(/ui/assets/odd.woff2) format('woff2');unicode-range:latin}",
    ].join('');
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const u = String(url);
        const body = u.endsWith('index.html') ? INDEX : u.endsWith('.css') ? css : APP_JS;
        return {
          ok: true,
          status: 200,
          statusText: 'OK',
          headers: new Headers(),
          text: async () => body,
          arrayBuffer: async () => new TextEncoder().encode('ANY').buffer,
        } as Response;
      }),
    );
    const html = await buildExportHtml(payload());
    // No range covers every character, Basic Latin included. btoa('ANY') = 'QU5Z'.
    expect(html).toContain("src:url(data:font/woff;base64,QU5Z) format('woff')");
    expect(html).not.toContain("'Odd'");
    expect(html).not.toContain('/ui/assets/');
  });

  it('carries the theme of the exporting page in the payload', async () => {
    stubFetch(INDEX);
    const html = await buildExportHtml(payload({ theme: 'dark', activeTab: 'flame' }));
    expect(html).toContain('"theme":"dark"');
    expect(html).toContain('"activeTab":"flame"');
  });

  it("escapes '<' in the embedded payload so it cannot open a tag", async () => {
    stubFetch(INDEX);
    const html = await buildExportHtml(payload({ categoryText: 'db >*.Foo<bar>.*' }));
    expect(html).toContain('\\u003c');
    expect(html).not.toContain('Foo<bar>');
  });

  it('fails loudly when the index has no module bundle (dev server)', async () => {
    stubFetch('<!doctype html><html><head></head><body></body></html>');
    await expect(buildExportHtml(payload())).rejects.toThrow(/deployed build/);
  });

  it('inlines a code-split chunk graph, rewriting cross-chunk imports to data: URLs', async () => {
    // Entry imports a vendor chunk by relative path, exactly as Vite emits it.
    // The vendor chunk must end up inlined and reachable, not left as a broken
    // relative import against the entry's data: URL.
    const SPLIT_INDEX = `<!doctype html><html><head>
<script type="module" crossorigin src="/ui/assets/index.js"></script>
<link rel="modulepreload" crossorigin href="/ui/assets/vendor.js">
<link rel="stylesheet" crossorigin href="/ui/assets/app.css">
</head><body><div id="root"></div></body></html>`;
    const ENTRY = 'import{x}from"./vendor.js";console.log(x)';
    const VENDOR = 'export const x=42';
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const u = String(url);
        const body = u.endsWith('index.html')
          ? SPLIT_INDEX
          : u.endsWith('.css')
            ? '.hljs{color:red}'
            : u.endsWith('vendor.js')
              ? VENDOR
              : ENTRY;
        return { ok: true, status: 200, statusText: 'OK', headers: new Headers(), text: async () => body } as Response;
      }),
    );

    const html = await buildExportHtml(payload());

    // Exactly one <script> tag (the entry); the vendor chunk rides inside it.
    expect(html.match(/<script type="module" src="data:/g)).toHaveLength(1);
    // No relative './vendor.js' specifier survives — it was rewritten to a data: URL.
    expect(html).not.toContain('./vendor.js');
    // The entry's data: URL decodes back to an import of the vendor's data: URL.
    const entryB64 = html.match(/src="data:text\/javascript;base64,([^"]+)"/)![1]!;
    const entryJs = new TextDecoder().decode(Uint8Array.from(atob(entryB64), (c) => c.charCodeAt(0)));
    expect(entryJs).toContain('from"data:text/javascript;base64,');
    expect(entryJs).not.toContain('./vendor.js');
  });

  it('rejects 60 s after starting with the default deadline, including the index read', async () => {
    vi.useFakeTimers();
    let cssSignal: AbortSignal | undefined;
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string, init?: RequestInit) => {
        const u = String(url);
        if (!u.endsWith('index.html')) {
          cssSignal = init?.signal ?? undefined;
          return new Promise<Response>(() => undefined);
        }
        await new Promise((resolve) => setTimeout(resolve, 40_000));
        return { ok: true, status: 200, statusText: 'OK', headers: new Headers(), text: async () => INDEX } as Response;
      }),
    );
    const rejected = vi.fn();
    buildExportHtml(payload()).catch(rejected);
    await vi.advanceTimersByTimeAsync(59_999);
    expect(rejected).not.toHaveBeenCalled();
    expect(cssSignal?.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    expect(rejected).toHaveBeenCalledWith(
      expect.objectContaining({
        message: expect.stringMatching(/^cannot read https?:\/\/\S+\/app\.css: no complete response within 60 s; try again$/),
      }),
    );
    expect(cssSignal?.aborted).toBe(true);
  });

  it('aborts pending sibling requests and preserves the HTTP error when an asset fails', async () => {
    const SPLIT_INDEX = `<!doctype html><html><head>
<script type="module" crossorigin src="/ui/assets/index.js"></script>
<link rel="modulepreload" crossorigin href="/ui/assets/vendor.js">
<link rel="stylesheet" crossorigin href="/ui/assets/app.css">
</head><body><div id="root"></div></body></html>`;
    let siblingSignal: AbortSignal | undefined;
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string, init?: RequestInit) => {
        const u = String(url);
        if (u.endsWith('index.js')) {
          return { ok: false, status: 500, statusText: 'Internal Server Error', headers: new Headers() } as Response;
        }
        if (u.endsWith('vendor.js')) {
          siblingSignal = init?.signal ?? undefined;
          return new Promise<Response>((_, reject) => {
            init?.signal?.addEventListener('abort', () => reject(new DOMException('Aborted', 'AbortError')));
          });
        }
        const body = u.endsWith('index.html') ? SPLIT_INDEX : '.a{}';
        return { ok: true, status: 200, statusText: 'OK', headers: new Headers(), text: async () => body } as Response;
      }),
    );
    await expect(buildExportHtml(payload())).rejects.toThrow(/cannot read .*\/index\.js: 500 Internal Server Error/);
    expect(siblingSignal).toBeDefined();
    expect(siblingSignal?.aborted).toBe(true);
  });

  it.each(['index.html', '.css', '.js', '.woff2'])(
    'aborts a stalled %s request and names it in the deadline error',
    async (suffix) => {
      let signal: AbortSignal | undefined;
      vi.stubGlobal(
        'fetch',
        vi.fn(async (url: string, init?: RequestInit) => {
          const u = String(url);
          if (u.endsWith(suffix)) {
            signal = init?.signal ?? undefined;
            return new Promise<Response>(() => undefined); // stalls, as a hung connection would
          }
          const body = u.endsWith('index.html')
            ? INDEX
            : u.endsWith('.css')
              ? '@font-face{src:url(./slow.woff2)}'
              : APP_JS;
          return {
            ok: true,
            status: 200,
            statusText: 'OK',
            headers: new Headers(),
            text: async () => body,
            arrayBuffer: async () => new TextEncoder().encode('FNT').buffer,
          } as Response;
        }),
      );
      const err = await buildExportHtml(payload(), 50).catch((e: unknown) => e);
      expect(err).toBeInstanceOf(Error);
      expect((err as Error).message).toMatch(
        new RegExp(`^cannot read https?:\\/\\/\\S+${suffix.replace('.', '\\.')}: no complete response within 0\\.05 s; try again$`),
      );
      expect(signal).toBeDefined();
      expect(signal?.aborted).toBe(true);
    },
  );

  it('rejects with the stylesheet URL and aborts it when the response body never finishes', async () => {
    let cssSignal: AbortSignal | undefined;
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string, init?: RequestInit) => {
        const u = String(url);
        if (u.endsWith('.css')) cssSignal = init?.signal ?? undefined;
        const text = u.endsWith('index.html')
          ? async () => INDEX
          : () => new Promise<string>(() => undefined); // headers arrived, the body never finishes
        return { ok: true, status: 200, statusText: 'OK', headers: new Headers(), text } as Response;
      }),
    );
    const err = await buildExportHtml(payload(), 50).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(Error);
    const msg = (err as Error).message;
    expect(msg).toMatch(/^cannot read .*\/app\.css: no complete response within 0\.05 s; try again$/);
    expect(msg).not.toContain('index.html');
    expect(cssSignal?.aborted).toBe(true);
  });

  it('names one stalled font and counts the other when two fonts time out together', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const u = String(url);
        if (u.endsWith('.woff2')) return new Promise<Response>(() => undefined);
        const body = u.endsWith('index.html') ? INDEX : u.endsWith('.css') ? FONT_CSS : APP_JS;
        return { ok: true, status: 200, statusText: 'OK', headers: new Headers(), text: async () => body } as Response;
      }),
    );
    const err = await buildExportHtml(payload(), 50).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(Error);
    const msg = (err as Error).message;
    expect(msg).toMatch(
      /^cannot read .*inter-latin-wght-normal-BBBB\.woff2 and 1 other file: no complete response within 0\.05 s; try again$/,
    );
    expect(msg).not.toContain('index.html');
    expect(msg).not.toContain('app.css');
  });

  it('pluralizes the remaining stalled file count when three script chunks time out', async () => {
    const THREE_CHUNK_INDEX = `<!doctype html><html><head>
<script type="module" crossorigin src="/ui/assets/index.js"></script>
<link rel="modulepreload" crossorigin href="/ui/assets/vendor-a.js">
<link rel="modulepreload" crossorigin href="/ui/assets/vendor-b.js">
<link rel="stylesheet" crossorigin href="/ui/assets/app.css">
</head><body><div id="root"></div></body></html>`;
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const u = String(url);
        if (u.endsWith('.js')) return new Promise<Response>(() => undefined);
        const body = u.endsWith('index.html') ? THREE_CHUNK_INDEX : '.a{}';
        return { ok: true, status: 200, statusText: 'OK', headers: new Headers(), text: async () => body } as Response;
      }),
    );
    const err = await buildExportHtml(payload(), 50).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(Error);
    const msg = (err as Error).message;
    expect(msg).toMatch(
      /^cannot read .*\/index\.js and 2 other files: no complete response within 0\.05 s; try again$/,
    );
    expect(msg).not.toContain('index.html');
    expect(msg).not.toContain('app.css');
  });
});