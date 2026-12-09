import { act, renderHook, waitFor } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { useLoadable } from './use-loadable';

describe('useLoadable', () => {
  it('reports a load that rejects with something other than an Error as its text', async () => {
    const { result } = renderHook(() => useLoadable('key', () => Promise.reject('offline')));
    await waitFor(() => expect(result.current.state).toEqual({ kind: 'error', message: 'offline' }));
  });

  it('keeps the last data through a failed refetch', async () => {
    let fail = false;
    const { result } = renderHook(() =>
      useLoadable('key', () => (fail ? Promise.reject('offline') : Promise.resolve(1))),
    );
    await waitFor(() => expect(result.current.latest).toBe(1));

    fail = true;
    act(() => result.current.refetch());
    await waitFor(() => expect(result.current.state).toEqual({ kind: 'error', message: 'offline' }));
    expect(result.current.latest).toBe(1);
  });

  it('keeps data that set() put in place when an older load answers after it', async () => {
    let release = (): void => {};
    const { result } = renderHook(() =>
      useLoadable('key', () => new Promise<number>((resolve) => (release = () => resolve(1)))),
    );
    act(() => release());
    await waitFor(() => expect(result.current.latest).toBe(1));

    // A reload is on its way, and its answer was read before the save.
    act(() => result.current.refetch());
    const late = release;
    act(() => result.current.set(2));
    await act(async () => late());
    expect(result.current.state).toEqual({ kind: 'ready', data: 2 });
  });

  it('shows no data of an earlier visit on a return to a key before the key in between loads', async () => {
    const releases: (() => void)[] = [];
    const load = (id: string) => () => new Promise<string>((resolve) => releases.push(() => resolve(id)));
    const { result, rerender } = renderHook(({ id }) => useLoadable(id, load(id)), { initialProps: { id: 'a' } });
    act(() => releases.shift()?.());
    await waitFor(() => expect(result.current.latest).toBe('a'));

    rerender({ id: 'b' });
    rerender({ id: 'a' });
    expect(result.current.state).toEqual({ kind: 'loading' });
    expect(result.current.latest).toBeNull();

    // Only the answer of this visit fills it.
    await act(async () => releases.at(-1)?.());
    expect(result.current.state).toEqual({ kind: 'ready', data: 'a' });
  });

  it('drops the data on reload until the answer arrives', async () => {
    let answer = 1;
    let release = (): void => {};
    const { result } = renderHook(() =>
      useLoadable('key', () => new Promise<number>((resolve) => (release = () => resolve(answer)))),
    );
    act(() => release());
    await waitFor(() => expect(result.current.latest).toBe(1));

    answer = 2;
    act(() => result.current.reload());
    expect(result.current.state).toEqual({ kind: 'loading' });
    expect(result.current.latest).toBeNull();
    act(() => release());
    await waitFor(() => expect(result.current.state).toEqual({ kind: 'ready', data: 2 }));
  });
});
