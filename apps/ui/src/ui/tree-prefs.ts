import { useSyncExternalStore } from 'react';

// Display switches of the call tree. They are a reader's taste, not part of a
// view, so they live in localStorage and not in the URL: one choice holds for
// every call and every tab, and a shared link does not carry it.

export interface TreePrefs {
  /** Draw connectors from a method to the methods it calls. */
  treeLines: boolean;
  /** Draw a line between rows. */
  rowLines: boolean;
}

export const DEFAULT_TREE_PREFS: TreePrefs = { treeLines: true, rowLines: true };

const STORAGE_KEY = 'profiler.tree.prefs';

/**
 * The stored switches over `fallback`: field by field, so a stored value of the
 * wrong type, a missing one, or unreadable storage keeps the fallback's value.
 */
function load(fallback: TreePrefs = DEFAULT_TREE_PREFS): TreePrefs {
  try {
    const raw: unknown = JSON.parse(localStorage.getItem(STORAGE_KEY) ?? 'null');
    if (raw === null || typeof raw !== 'object') return fallback;
    const stored = raw as Partial<Record<keyof TreePrefs, unknown>>;
    return {
      treeLines: typeof stored.treeLines === 'boolean' ? stored.treeLines : fallback.treeLines,
      rowLines: typeof stored.rowLines === 'boolean' ? stored.rowLines : fallback.rowLines,
    };
  } catch {
    return fallback;
  }
}

/**
 * Switches set in this page whose last write failed. Storage can stay readable
 * while it rejects writes (a full quota), so it holds an older value of them;
 * these win over it until a write succeeds.
 */
let unsaved: Partial<TreePrefs> = {};

/** The stored switches, with the ones this page could not save laid over them. */
function current(fallback: TreePrefs): TreePrefs {
  return { ...load(fallback), ...unsaved };
}

let prefs = load();
const listeners = new Set<() => void>();

export function getTreePrefs(): TreePrefs {
  return prefs;
}

/**
 * Sets one switch and stores both. The other switch is read from storage
 * first: another browser tab may have changed it since this one loaded, and
 * writing this tab's old value back would undo that change.
 */
export function setTreePref(name: keyof TreePrefs, value: boolean): void {
  const stored = current(prefs);
  const base = stored.treeLines === prefs.treeLines && stored.rowLines === prefs.rowLines ? prefs : stored;
  if (base[name] === value) {
    // Already set here, or set by another tab whose storage event has not arrived yet.
    if (base !== prefs) {
      prefs = base;
      listeners.forEach((notify) => notify());
    }
    return;
  }
  prefs = { ...base, [name]: value };
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(prefs));
    unsaved = {};
  } catch {
    // Storage may be unavailable (private mode, quota); the in-memory value still applies.
    unsaved = { ...unsaved, [name]: value };
  }
  listeners.forEach((notify) => notify());
}

/** Re-read the stored switches. Tests call this after they stage or clear the storage. */
export function syncTreePrefs(): void {
  unsaved = {};
  prefs = load();
  listeners.forEach((notify) => notify());
}

// Another tab changed the switches: take them over, so this tab draws the
// same lines and its next write starts from them.
if (typeof window !== 'undefined') {
  window.addEventListener('storage', (event) => {
    if (event.key === STORAGE_KEY || event.key === null) {
      prefs = current(prefs);
      listeners.forEach((notify) => notify());
    }
  });
}

function subscribe(notify: () => void): () => void {
  listeners.add(notify);
  return () => listeners.delete(notify);
}

/** Subscribe a component to the tree's display switches. */
export function useTreePrefs(): TreePrefs {
  return useSyncExternalStore(subscribe, getTreePrefs, getTreePrefs);
}
