import { createContext, createElement, useCallback, useContext, useEffect, useMemo, useRef, useState } from 'react';
import type { ReactNode } from 'react';

import { fetchConfig } from './endpoints';
import type { ConfigResponse } from './types';

export type ConfigState =
  | { kind: 'loading' }
  | { kind: 'ready'; config: ConfigResponse }
  /** `retry` fetches /config again, for every reader of this state. */
  | { kind: 'error'; message: string; retry: () => void };

interface FetchedConfig {
  state: ConfigState;
  /** Fetches again if the last request failed; does nothing otherwise. */
  retryFailed: () => void;
}

const ConfigContext = createContext<FetchedConfig | undefined>(undefined);

function useFetchedConfig(enabled: boolean): FetchedConfig {
  const [state, setState] = useState<ConfigState>({ kind: 'loading' });
  const [attempt, setAttempt] = useState(0);
  // A ref as well as the state: retryFailed stays stable, so a reader's
  // effect does not run again on every state change.
  const failed = useRef(false);

  const retryFailed = useCallback(() => {
    if (!failed.current) return;
    // Cleared at once, so readers that mount together send one request.
    failed.current = false;
    setState({ kind: 'loading' });
    setAttempt((n) => n + 1);
  }, []);

  useEffect(() => {
    if (!enabled) return;
    const controller = new AbortController();
    fetchConfig(controller.signal)
      .then((config) => {
        if (controller.signal.aborted) return; // unmounted while the body was read
        setState({ kind: 'ready', config });
      })
      .catch((e: unknown) => {
        if (controller.signal.aborted) return;
        failed.current = true;
        setState({ kind: 'error', message: e instanceof Error ? e.message : String(e), retry: retryFailed });
      });
    return () => controller.abort();
  }, [enabled, attempt, retryFailed]);

  return useMemo(() => ({ state, retryFailed }), [state, retryFailed]);
}

/**
 * Fetches /config for everything below it, so every screen reads the same
 * answer through {@link useConfig}. A failed request is retried when a reader
 * mounts; a successful answer is kept for the whole visit.
 */
export function ConfigProvider({ children }: { children: ReactNode }) {
  return createElement(ConfigContext.Provider, { value: useFetchedConfig(true) }, children);
}

const noop = (): void => {};

/**
 * Asks for the shared /config again if the last request failed; for a screen
 * that offers a Retry. Without a provider it does nothing.
 */
export function useRetryConfig(): () => void {
  return useContext(ConfigContext)?.retryFailed ?? noop;
}

/**
 * The deployment-specific /config values. Under a {@link ConfigProvider} this
 * reads the shared answer and, if that request failed, asks again once on
 * mount. Without a provider, as in a page test, it fetches its own. With
 * `enabled` false and no provider it fetches nothing and stays in `loading`;
 * an exported offline copy has no backend to ask.
 */
export function useConfig(enabled = true): ConfigState {
  const shared = useContext(ConfigContext);
  const own = useFetchedConfig(enabled && shared === undefined);
  const retryShared = shared?.retryFailed;
  useEffect(() => {
    if (enabled) retryShared?.();
  }, [enabled, retryShared]);
  return (shared ?? own).state;
}
