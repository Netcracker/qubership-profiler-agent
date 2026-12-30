import { StrictMode } from 'react';
import { act, renderHook, waitFor } from '@testing-library/react';
import { HttpResponse, http } from 'msw';
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';

import { resetAgentConfigMock } from '../mocks/agent-config';
import { server } from '../mocks/node';
import { fetchAgentConfig, saveAgentConfig } from './api';
import { useConfigEditor } from './use-config-editor';

beforeAll(() => server.listen({ onUnhandledFrame: 'error' }));
afterEach(() => {
  server.resetHandlers();
  server.events.removeAllListeners();
  resetAgentConfigMock();
});
afterAll(() => server.close());

/**
 * Holds every write of the given method until `release` is called. The held
 * request then falls through to the mock, which answers it as usual.
 */
function holdWrites(method: 'put' | 'delete', status?: number): { release: () => void } {
  let release = (): void => {};
  const released = new Promise<void>((resolve) => {
    release = resolve;
  });
  server.use(
    http[method]('/api/v1/agent-config/scopes/:scope', async () => {
      await released;
      return status === undefined ? undefined : new HttpResponse(null, { status });
    }),
  );
  return { release };
}

async function loadedEditor(scope: string) {
  const hook = renderHook(({ id }) => useConfigEditor(id), { initialProps: { id: scope } });
  await waitFor(() => expect(hook.result.current.config.kind).toBe('ready'));
  return hook;
}

describe('useConfigEditor', () => {
  it('sends nothing on apply before the config has loaded', async () => {
    let writes = 0;
    server.events.on('request:start', ({ request }) => {
      if (request.method === 'PUT') writes += 1;
    });
    const { result } = renderHook(() => useConfigEditor('prod-billing'));
    expect(result.current.config.kind).toBe('loading');

    let applied: boolean | undefined;
    await act(async () => {
      applied = await result.current.apply();
    });

    expect(applied).toBe(false);
    expect(writes).toBe(0);
    expect(result.current.saving).toBe(false);
  });

  it('keeps an edit made while the apply is on its way', async () => {
    const put = holdWrites('put');
    const { result } = await loadedEditor('prod-billing');
    const loaded = result.current.settings;
    if (loaded === null) throw new Error('the settings did not load');

    act(() => result.current.editSettings({ ...loaded, enabled: false }));
    let applying: Promise<boolean> = Promise.resolve(false);
    act(() => {
      applying = result.current.apply();
    });
    expect(result.current.saving).toBe(true);
    act(() => result.current.editSettings({ ...loaded, enabled: false, min_duration_ms: 77 }));

    put.release();
    let applied: boolean | undefined;
    await act(async () => {
      applied = await applying;
    });

    expect(applied).toBe(true);
    expect(result.current.saving).toBe(false);
    expect(result.current.config).toMatchObject({
      kind: 'ready',
      data: { revision: 15, settings: { enabled: false } },
    });
    expect(result.current.settings).toMatchObject({ enabled: false, min_duration_ms: 77 });
    expect(result.current.dirty).toBe(true);
  });

  it('counts an edit that undoes an apply on its way as unsaved', async () => {
    const put = holdWrites('put');
    const { result } = await loadedEditor('prod-billing');
    const loaded = result.current.settings;
    if (loaded === null) throw new Error('the settings did not load');

    act(() => result.current.editSettings({ ...loaded, enabled: !loaded.enabled }));
    let applying: Promise<boolean> = Promise.resolve(false);
    act(() => {
      applying = result.current.apply();
    });
    act(() => result.current.editSettings({ ...loaded }));
    expect(result.current.dirty).toBe(true);

    put.release();
    await act(async () => {
      await applying;
    });

    expect(result.current.config).toMatchObject({ kind: 'ready', data: { settings: { enabled: !loaded.enabled } } });
    expect(result.current.settings).toMatchObject({ enabled: loaded.enabled });
    expect(result.current.dirty).toBe(true);
  });

  it('drops every edit once a delete goes through, also one made while it was on its way', async () => {
    const del = holdWrites('delete');
    const { result } = await loadedEditor('prod-orders/order-processing');
    const loaded = result.current.settings;
    if (loaded === null) throw new Error('the settings did not load');

    act(() => result.current.editSettings({ ...loaded, min_duration_ms: 77 }));
    act(() => result.current.editRawXml('<profiler-configuration/>'));
    let reverting: Promise<boolean> = Promise.resolve(false);
    act(() => {
      reverting = result.current.revertToInherited();
    });
    act(() => result.current.editSettings({ ...loaded, min_duration_ms: 77, enabled: !loaded.enabled }));

    del.release();
    let reverted: boolean | undefined;
    await act(async () => {
      reverted = await reverting;
    });

    expect(reverted).toBe(true);
    const inherited = result.current.config;
    if (inherited.kind !== 'ready') throw new Error('the inherited config is not shown');
    expect(inherited.data.owner).not.toBe('prod-orders/order-processing');
    expect(result.current.settings).toEqual(inherited.data.settings);
    expect(result.current.rawXml).toBe(inherited.data.raw_xml);
    expect(result.current.dirty).toBe(false);
  });

  it('leaves the open scope alone when a write of a scope left behind answers', async () => {
    const del = holdWrites('delete');
    const { result, rerender } = await loadedEditor('prod-orders/order-processing');

    let reverting: Promise<boolean> = Promise.resolve(true);
    act(() => {
      reverting = result.current.revertToInherited();
    });
    rerender({ id: 'prod-billing' });
    await waitFor(() => expect(result.current.config).toMatchObject({ data: { scope: 'prod-billing' } }));
    expect(result.current.saving).toBe(false);
    const { revision } = await fetchAgentConfig('prod-billing');

    del.release();
    let reverted: boolean | undefined;
    await act(async () => {
      reverted = await reverting;
    });

    expect(reverted).toBe(false);
    expect(result.current.config).toMatchObject({ kind: 'ready', data: { scope: 'prod-billing', revision } });
    expect(result.current.error).toBeNull();
  });

  it('keeps showing the save of the open scope when a scope left behind answers', async () => {
    const del = holdWrites('delete');
    const put = holdWrites('put');
    const { result, rerender } = await loadedEditor('prod-orders/order-processing');
    let reverting: Promise<boolean> = Promise.resolve(true);
    act(() => {
      reverting = result.current.revertToInherited();
    });

    rerender({ id: 'prod-billing' });
    await waitFor(() => expect(result.current.config).toMatchObject({ data: { scope: 'prod-billing' } }));
    const loaded = result.current.settings;
    if (loaded === null) throw new Error('the settings did not load');
    act(() => result.current.editSettings({ ...loaded, enabled: false }));
    let applying: Promise<boolean> = Promise.resolve(false);
    act(() => {
      applying = result.current.apply();
    });

    del.release();
    await act(async () => {
      await reverting;
    });
    expect(result.current.saving).toBe(true);

    put.release();
    await act(async () => {
      await applying;
    });
    expect(result.current.saving).toBe(false);
  });

  it('ignores the answer to a write sent before the user left the scope and came back', async () => {
    // The user's save reaches the server, and its answer is held: it says
    // revision 15 with a minimum duration of 20.
    const before = await fetchAgentConfig('prod-billing');
    const stale = {
      ...before,
      owner: 'prod-billing',
      revision: 15,
      settings: { ...before.settings, min_duration_ms: 20 },
    };
    let release = (): void => {};
    const released = new Promise<void>((resolve) => {
      release = resolve;
    });
    server.use(
      http.put(
        '/api/v1/agent-config/scopes/:scope',
        async () => {
          await released;
          return HttpResponse.json(stale);
        },
        { once: true },
      ),
    );
    const { result, rerender } = await loadedEditor('prod-billing');
    const loaded = result.current.settings;
    if (loaded === null) throw new Error('the settings did not load');
    act(() => result.current.editSettings({ ...loaded, min_duration_ms: 20 }));
    let applying: Promise<boolean> = Promise.resolve(true);
    act(() => {
      applying = result.current.apply();
    });

    // The user leaves, someone else saves the scope, and the user comes back
    // to the newer config.
    rerender({ id: 'staging-orders' });
    await waitFor(() => expect(result.current.config).toMatchObject({ data: { scope: 'staging-orders' } }));
    await saveAgentConfig('prod-billing', {
      expected_revision: before.revision,
      settings: { ...before.settings, min_duration_ms: 77 },
    });
    rerender({ id: 'prod-billing' });
    await waitFor(() => expect(result.current.settings).toMatchObject({ min_duration_ms: 77 }));
    expect(result.current.saving).toBe(false);

    release();
    let applied: boolean | undefined;
    await act(async () => {
      applied = await applying;
    });

    expect(applied).toBe(false);
    expect(result.current.settings).toMatchObject({ min_duration_ms: 77 });
    expect(result.current.saving).toBe(false);
    expect(result.current.error).toBeNull();
  });

  it('shows no failure of a scope left behind', async () => {
    const put = holdWrites('put', 503);
    const { result, rerender } = await loadedEditor('prod-billing');
    const loaded = result.current.settings;
    if (loaded === null) throw new Error('the settings did not load');
    act(() => result.current.editSettings({ ...loaded, enabled: false }));

    let applying: Promise<boolean> = Promise.resolve(true);
    act(() => {
      applying = result.current.apply();
    });
    rerender({ id: 'staging-orders' });

    put.release();
    let applied: boolean | undefined;
    await act(async () => {
      applied = await applying;
    });

    expect(applied).toBe(false);
    expect(result.current.error).toBeNull();
    expect(result.current.conflict).toBeNull();
  });

  it('records which write hit a revision conflict and clears it on dismiss or reload', async () => {
    const scope = 'prod-orders/order-processing';
    const { result } = await loadedEditor(scope);
    const loaded = result.current.settings;
    if (loaded === null) throw new Error('the settings did not load');

    const theirs = await fetchAgentConfig(scope);
    await saveAgentConfig(scope, {
      expected_revision: theirs.revision,
      settings: { ...theirs.settings, min_duration_ms: 77 },
    });

    act(() => result.current.editSettings({ ...loaded, enabled: false }));
    await act(async () => {
      expect(await result.current.apply()).toBe(false);
    });
    expect(result.current.conflict).toBe('apply');

    act(() => result.current.dismissConflict());
    expect(result.current.conflict).toBeNull();

    await act(async () => {
      expect(await result.current.revertToInherited()).toBe(false);
    });
    expect(result.current.conflict).toBe('delete');

    act(() => result.current.reload());
    expect(result.current.conflict).toBeNull();
    await waitFor(() => expect(result.current.config).toMatchObject({ kind: 'ready', data: { revision: 15 } }));
  });

  it('resolves an apply to false when the hook unmounts before the answer arrives', async () => {
    const put = holdWrites('put');
    const { result, unmount } = await loadedEditor('prod-billing');
    const loaded = result.current.settings;
    if (loaded === null) throw new Error('the settings did not load');
    act(() => result.current.editSettings({ ...loaded, enabled: false }));

    let applying: Promise<boolean> = Promise.resolve(true);
    act(() => {
      applying = result.current.apply();
    });
    unmount();

    put.release();
    let applied: boolean | undefined;
    await act(async () => {
      applied = await applying;
    });
    expect(applied).toBe(false);
  });

  it('resolves a delete to false when the hook unmounts before the answer arrives', async () => {
    const del = holdWrites('delete');
    const { result, unmount } = await loadedEditor('prod-orders/order-processing');

    let reverting: Promise<boolean> = Promise.resolve(true);
    act(() => {
      reverting = result.current.revertToInherited();
    });
    unmount();

    del.release();
    let reverted: boolean | undefined;
    await act(async () => {
      reverted = await reverting;
    });
    expect(reverted).toBe(false);
  });

  it('resolves a failing write to false when the hook unmounts before the answer arrives', async () => {
    const put = holdWrites('put', 503);
    const { result, unmount } = await loadedEditor('prod-billing');
    const loaded = result.current.settings;
    if (loaded === null) throw new Error('the settings did not load');
    act(() => result.current.editSettings({ ...loaded, enabled: false }));

    let applying: Promise<boolean> = Promise.resolve(true);
    act(() => {
      applying = result.current.apply();
    });
    unmount();

    put.release();
    let applied: boolean | undefined;
    await act(async () => {
      applied = await applying;
    });
    expect(applied).toBe(false);
  });

  it('completes an apply under StrictMode', async () => {
    const hook = renderHook(({ id }) => useConfigEditor(id), {
      initialProps: { id: 'prod-billing' },
      wrapper: StrictMode,
    });
    await waitFor(() => expect(hook.result.current.config.kind).toBe('ready'));
    const loaded = hook.result.current.settings;
    if (loaded === null) throw new Error('the settings did not load');
    act(() => hook.result.current.editSettings({ ...loaded, enabled: false }));

    let applied: boolean | undefined;
    await act(async () => {
      applied = await hook.result.current.apply();
    });
    expect(applied).toBe(true);
    expect(hook.result.current.config).toMatchObject({ kind: 'ready', data: { revision: 15 } });
  });
});
