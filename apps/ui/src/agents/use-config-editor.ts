import { useCallback, useEffect, useMemo, useRef, useState } from 'react';

import { deleteAgentConfig, fetchAgentConfig, isRevisionConflict, saveAgentConfig } from './api';
import type { AgentConfigResponse, AgentConfigScopeId, AgentConfigSettings } from './types';
import { useLoadable } from './use-loadable';
import type { Loadable } from './use-loadable';

/** The unsaved edits of one scope. An absent field has no edit. */
interface Edits {
  scope: AgentConfigScopeId;
  settings?: AgentConfigSettings;
  /** The hand-edited XML, or null once the hand edits are discarded. */
  rawXml?: string | null;
}

/** Settings and XML as one apply sends them, in one visit to a scope. */
interface Submitted {
  visit: number;
  settings: AgentConfigSettings;
  rawXml: string | null;
}

/** Which write hit a revision conflict on the server. */
export type ConfigConflict = 'apply' | 'delete';

export interface ConfigEditor {
  /** The config as the server last answered it. */
  config: Loadable<AgentConfigResponse>;
  /**
   * Drops the edits and the loaded config, and loads it again. Until the answer
   * arrives the config is `loading`, so nothing can be edited or applied against
   * the old settings.
   */
  reload: () => void;
  /** The loaded settings with the edits on top; null until the config loads. */
  settings: AgentConfigSettings | null;
  /**
   * The hand-edited XML that overrides the settings: the saved one, or the
   * unsaved edit on top of it. Null while the XML is generated from the settings.
   */
  rawXml: string | null;
  /**
   * Whether an apply would change what the server has, or, while an apply is on
   * its way, what that apply saves.
   */
  dirty: boolean;
  editSettings: (next: AgentConfigSettings) => void;
  /** Takes a hand edit of the XML, which from then on overrides the settings. */
  editRawXml: (xml: string) => void;
  /** Returns to the XML generated from the settings. */
  discardRawXml: () => void;
  /** Drops the edits and shows the loaded config again. */
  discard: () => void;
  /** True while an apply or a return to the inherited config sent from this visit to the scope is on its way. */
  saving: boolean;
  /** Why the last apply or return to the inherited config failed, as a sentence. */
  error: string | null;
  clearError: () => void;
  /**
   * Which write hit a revision conflict, or null when there is no conflict: the
   * config in effect for the scope changed after it was loaded. The edits stay,
   * and {@link reload} or {@link dismissConflict} clears it.
   */
  conflict: ConfigConflict | null;
  dismissConflict: () => void;
  /**
   * Saves the edits as the scope's own config, against the revision the page
   * loaded. Edits made while the save is on its way stay as edits on top of the
   * saved config. Resolves to whether the save went through with the scope
   * still open since the save was sent: once the user opens another scope or
   * leaves the page, the answer changes nothing on the page, even if the user
   * comes back before it arrives.
   */
  apply: () => Promise<boolean>;
  /**
   * Deletes the scope's own config. Resolves to whether the delete went through
   * with the scope still open, as for {@link apply}.
   */
  revertToInherited: () => Promise<boolean>;
}

const messageOf = (e: unknown): string => (e instanceof Error ? e.message : String(e));

/**
 * Loads the config in effect for a scope and holds the edits made to it. The
 * edits belong to the scope: opening another scope starts from its loaded
 * config, and the page asks before it lets that happen with edits pending.
 */
export function useConfigEditor(scope: AgentConfigScopeId): ConfigEditor {
  const {
    state: config,
    reload: reloadConfig,
    set,
  } = useLoadable(`config:${scope}`, (signal) => fetchAgentConfig(scope, signal));
  const [stored, setStored] = useState<Edits>({ scope });
  // Edits of another scope are dropped for good, so they do not come back when
  // that scope is opened again.
  const edits = useMemo<Edits>(() => (stored.scope === scope ? stored : { scope }), [stored, scope]);
  // Counts the visits to a scope: it goes up each time another scope opens. A
  // write answers to the visit that sent it, so once the user has left, the
  // answer must not touch the page, even after a return to the same scope:
  // by then the config may have been loaded again at a newer revision.
  const visitScope = useRef(scope);
  const visit = useRef(0);
  if (visitScope.current !== scope) {
    visitScope.current = scope;
    visit.current += 1;
  }
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
      visit.current += 1;
    };
  }, []);
  // The visit whose write is on its way, so that no other visit shows it as saving.
  const [savingVisit, setSavingVisit] = useState<number | null>(null);
  // What the apply on its way sent, and from which visit.
  const [submitted, setSubmitted] = useState<Submitted | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [conflict, setConflict] = useState<ConfigConflict | null>(null);
  useEffect(() => {
    setStored((old) => (old.scope === scope ? old : { scope }));
    setError(null);
    setConflict(null);
  }, [scope]);

  const loaded = config.kind === 'ready' ? config.data : null;
  const settings = loaded === null ? null : (edits.settings ?? loaded.settings);
  const rawXml = loaded === null ? null : edits.rawXml === undefined ? loaded.raw_xml : edits.rawXml;
  // Both sides come from the same object shape, so the key order matches and
  // an edit that is undone compares equal again.
  const differsFrom = (base: Submitted): boolean =>
    JSON.stringify(settings) !== JSON.stringify(base.settings) || rawXml !== base.rawXml;
  // While an apply is on its way, an edit that undoes it matches the loaded
  // config but not what the apply is about to save, so it counts as well.
  const pending = submitted !== null && submitted.visit === visit.current ? submitted : null;
  const dirty =
    loaded !== null &&
    (differsFrom({ visit: visit.current, settings: loaded.settings, rawXml: loaded.raw_xml }) ||
      (pending !== null && differsFrom(pending)));

  const editSettings = useCallback((next: AgentConfigSettings) => setStored({ ...edits, settings: next }), [edits]);
  const editRawXml = useCallback((xml: string) => setStored({ ...edits, rawXml: xml }), [edits]);
  const discardRawXml = useCallback(() => setStored({ ...edits, rawXml: null }), [edits]);
  const discard = useCallback(() => setStored({ scope }), [scope]);
  // After a conflict the loaded settings are stale: an edit made on them while
  // the reload runs would be applied against the new revision and undo what the
  // other writer saved. So the reload drops them instead of keeping them on show.
  const reload = useCallback(() => {
    setStored({ scope });
    setError(null);
    setConflict(null);
    reloadConfig();
  }, [scope, reloadConfig]);

  /**
   * Sends one write and takes its answer as the loaded config. An apply clears
   * the edits only if they are still the ones it sent: later edits build on the
   * saved ones. A delete clears them all, since every edit, also one made while
   * the delete was on its way, holds settings of the config it deleted.
   */
  const write = async (
    kind: ConfigConflict,
    send: () => Promise<AgentConfigResponse>,
    failure: string,
    edited: 'keep-later' | 'drop',
  ): Promise<boolean> => {
    const sent = edits;
    const sentIn = visit.current;
    setSavingVisit(sentIn);
    setError(null);
    try {
      const saved = await send();
      if (!mounted.current || visit.current !== sentIn) return false;
      set(saved);
      setStored((old) => (edited === 'drop' || old === sent ? { scope } : old));
      return true;
    } catch (e) {
      if (!mounted.current || visit.current !== sentIn) return false;
      if (isRevisionConflict(e)) setConflict(kind);
      else setError(`${failure}: ${messageOf(e)}`);
      return false;
    } finally {
      if (mounted.current) setSavingVisit((old) => (old === sentIn ? null : old));
    }
  };

  const apply = async (): Promise<boolean> => {
    if (loaded === null || settings === null) return false;
    // Null returns the scope to the XML generated from the settings.
    const body = { expected_revision: loaded.revision, settings, raw_xml: rawXml };
    const sentIn = visit.current;
    setSubmitted({ visit: sentIn, settings, rawXml });
    try {
      return await write('apply', () => saveAgentConfig(scope, body), 'Could not apply the changes', 'keep-later');
    } finally {
      if (mounted.current) setSubmitted((old) => (old?.visit === sentIn ? null : old));
    }
  };

  const revertToInherited = async (): Promise<boolean> => {
    if (loaded === null) return false;
    const revision = loaded.revision;
    return write(
      'delete',
      () => deleteAgentConfig(scope, revision),
      'Could not return to the inherited config',
      'drop',
    );
  };

  return {
    config,
    reload,
    settings,
    rawXml,
    dirty,
    editSettings,
    editRawXml,
    discardRawXml,
    discard,
    saving: savingVisit === visit.current,
    error,
    clearError: useCallback(() => setError(null), []),
    conflict,
    dismissConflict: useCallback(() => setConflict(null), []),
    apply,
    revertToInherited,
  };
}
