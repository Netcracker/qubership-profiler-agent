import { useCallback, useEffect, useRef, useState } from 'react';

export type Loadable<T> = { kind: 'loading' } | { kind: 'ready'; data: T } | { kind: 'error'; message: string };

export interface LoadableResult<T> {
  state: Loadable<T>;
  /**
   * The data of the last successful answer for the current key. A failed
   * refetch keeps it, so a caller can go on showing what it last knew next to
   * the error. Null before the first answer and after {@link reload}.
   */
  latest: T | null;
  /** Loads again and keeps showing the current data until the answer arrives. */
  refetch: () => void;
  /** Drops the current data and loads again: `state` is `loading` until the answer arrives. */
  reload: () => void;
  /**
   * Replaces the data with an answer the caller already has, such as the body
   * of a save. A load still on its way is dropped: it may have been answered
   * before the save and would put the older data back.
   */
  set: (data: T) => void;
}

interface Stored<T> {
  key: string;
  state: Loadable<T>;
  latest: T | null;
}

/**
 * Loads one resource of the agent-configuration API and reloads it when `key`
 * changes. A new key shows `loading` at once, so the data of the previous key
 * never appears under the new one. That holds for a return to a key as well:
 * each visit shows only data it loaded itself. A refetch replaces the data in
 * place, which lets a poll run without a flicker.
 */
export function useLoadable<T>(key: string, load: (signal: AbortSignal) => Promise<T>): LoadableResult<T> {
  const [stored, setStored] = useState<Stored<T>>({ key, state: { kind: 'loading' }, latest: null });
  const [epoch, setEpoch] = useState(0);
  // The caller passes a new closure on every render; only `key` and a refetch
  // start a load.
  const loadRef = useRef(load);
  loadRef.current = load;
  const inFlight = useRef<AbortController | null>(null);
  const loadedKey = useRef(key);

  useEffect(() => {
    // A new key drops the data of the old one. Without this, a return to a key
    // before the one in between loaded would show the data of the earlier
    // visit, and an edit made on it would be saved against a newer revision.
    if (loadedKey.current !== key) {
      loadedKey.current = key;
      setStored({ key: '', state: { kind: 'loading' }, latest: null });
    }
    const controller = new AbortController();
    inFlight.current = controller;
    loadRef
      .current(controller.signal)
      .then((data) => {
        if (controller.signal.aborted) return;
        setStored({ key, state: { kind: 'ready', data }, latest: data });
      })
      .catch((e: unknown) => {
        if (controller.signal.aborted) return;
        const message = e instanceof Error ? e.message : String(e);
        setStored((old) => ({ key, state: { kind: 'error', message }, latest: old.key === key ? old.latest : null }));
      });
    return () => controller.abort();
  }, [key, epoch]);

  const refetch = useCallback(() => setEpoch((n) => n + 1), []);
  const reload = useCallback(() => {
    setStored({ key, state: { kind: 'loading' }, latest: null });
    setEpoch((n) => n + 1);
  }, [key]);
  const set = useCallback(
    (data: T) => {
      inFlight.current?.abort();
      setStored({ key, state: { kind: 'ready', data }, latest: data });
    },
    [key],
  );
  const current = stored.key === key;
  return {
    state: current ? stored.state : { kind: 'loading' },
    latest: current ? stored.latest : null,
    refetch,
    reload,
    set,
  };
}
