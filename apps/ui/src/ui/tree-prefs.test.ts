import { afterEach, describe, expect, it, vi } from 'vitest';

import { DEFAULT_TREE_PREFS, getTreePrefs, setTreePref, syncTreePrefs } from './tree-prefs';

afterEach(() => {
  localStorage.clear();
  syncTreePrefs(); // the store is a module singleton; return it to the defaults
});

describe('tree display switches', () => {
  it('draws both kinds of lines by default', () => {
    expect(getTreePrefs()).toEqual({ treeLines: true, rowLines: true });
  });

  it('keeps a switch across a reload', () => {
    setTreePref('treeLines', false);
    expect(getTreePrefs()).toEqual({ treeLines: false, rowLines: true });
    // A reload re-reads the storage; the in-memory value plays no part.
    syncTreePrefs();
    expect(getTreePrefs()).toEqual({ treeLines: false, rowLines: true });

    setTreePref('rowLines', false);
    setTreePref('treeLines', true);
    syncTreePrefs();
    expect(getTreePrefs()).toEqual({ treeLines: true, rowLines: false });
  });

  it('falls back to the defaults on a stored value it cannot read', () => {
    localStorage.setItem('profiler.tree.prefs', '{not json');
    syncTreePrefs();
    expect(getTreePrefs()).toEqual(DEFAULT_TREE_PREFS);

    localStorage.setItem('profiler.tree.prefs', JSON.stringify({ treeLines: 'no', rowLines: false }));
    syncTreePrefs();
    expect(getTreePrefs()).toEqual({ treeLines: true, rowLines: false });

    localStorage.setItem('profiler.tree.prefs', JSON.stringify({ treeLines: false, rowLines: 1 }));
    syncTreePrefs();
    expect(getTreePrefs()).toEqual({ treeLines: false, rowLines: true });
  });

  it('keeps the switch another tab changed when this tab changes the other one', () => {
    // Both tabs loaded the defaults. The other tab turns Tree lines off...
    localStorage.setItem('profiler.tree.prefs', JSON.stringify({ treeLines: false, rowLines: true }));
    // ...and this tab, which has not heard of it, turns Row lines off.
    setTreePref('rowLines', false);
    expect(JSON.parse(localStorage.getItem('profiler.tree.prefs')!)).toEqual({ treeLines: false, rowLines: false });
    expect(getTreePrefs()).toEqual({ treeLines: false, rowLines: false });
  });

  it('takes over a change another tab stores', () => {
    localStorage.setItem('profiler.tree.prefs', JSON.stringify({ treeLines: false, rowLines: true }));
    window.dispatchEvent(new StorageEvent('storage', { key: 'profiler.tree.prefs' }));
    expect(getTreePrefs()).toEqual({ treeLines: false, rowLines: true });
  });

  it('keeps the in-memory switches when the storage cannot be read', () => {
    setTreePref('treeLines', false);
    const getItem = vi.spyOn(Storage.prototype, 'getItem').mockImplementation(() => {
      throw new Error('denied');
    });
    try {
      setTreePref('rowLines', false);
      expect(getTreePrefs()).toEqual({ treeLines: false, rowLines: false });
    } finally {
      getItem.mockRestore();
    }
  });

  it('keeps a switch it could not save when the other one changes', () => {
    // Storage stays readable but rejects writes, as with a full quota.
    const setItem = vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new Error('quota');
    });
    try {
      setTreePref('treeLines', false);
      setTreePref('rowLines', false);
      expect(getTreePrefs()).toEqual({ treeLines: false, rowLines: false });
    } finally {
      setItem.mockRestore();
    }
    // Writes work again: the next change saves the switch that failed before as well.
    setTreePref('rowLines', true);
    expect(JSON.parse(localStorage.getItem('profiler.tree.prefs')!)).toEqual({ treeLines: false, rowLines: true });
  });

  it('writes nothing when a switch already holds the value', () => {
    const before = getTreePrefs();
    setTreePref('treeLines', true);
    expect(localStorage.getItem('profiler.tree.prefs')).toBeNull();
    // The same object, so a subscribed component does not re-render.
    expect(getTreePrefs()).toBe(before);
  });
});
