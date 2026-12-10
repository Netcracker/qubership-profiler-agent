import { Typography } from 'antd';
import { useMemo } from 'react';

import { parseMethod } from './method-info';
import type { TreeModel, TreeNode } from './model';
import { buildHotspotTree, graftIncoming } from './transforms/hotspot-tree';
import type { CategoryProfile } from './transforms/flat-profile';
import { TreeView } from './tree-view';
import styles from './hotspots-view.module.css';

// Hotspots (09 §3.5) as the old UI's bottom-up tree: dotted category names
// group hierarchically, and a method row expands in place into its incoming
// callers — several hotspots' callers compare side by side without leaving
// the tab.

interface HotspotsViewProps {
  model: TreeModel;
  profiles: CategoryProfile[];
  /** The whole call's duration, the denominator of the shares; see TreeView. */
  callDurationMs?: number;
}

export function HotspotsView({ model, profiles, callDurationMs }: HotspotsViewProps) {
  const hotspot = useMemo(() => buildHotspotTree(model, profiles), [model, profiles]);
  const zeroSelf = profiles.reduce((sum, p) => sum + p.zeroSelfCount, 0);

  return (
    <div className={styles.hotspots}>
      <div className={styles.treeContainer}>
        <TreeView
          model={hotspot.model}
          direction="bottom-up"
          initialExpanded={hotspot.initialExpanded}
          computeChildren={(node: TreeNode) => graftIncoming(model, node)}
          callDurationMs={callDurationMs ?? model.root.durationMs}
          selfOf={(node: TreeNode) => (node.methodIdx >= model.methods.length ? 'group' : hotspotOf(node))}
        />
      </div>
      {zeroSelf > 0 ? (
        <Typography.Text type="secondary">
          {zeroSelf} method{zeroSelf === 1 ? ' with' : 's with'} 0ms self time {zeroSelf === 1 ? 'is' : 'are'} not
          displayed here.
        </Typography.Text>
      ) : null}
    </div>
  );
}

/**
 * The hotspot a row's time belongs to. Group rows (a category and `all`) name
 * a word past the source model's methods and are handled by the caller. A hotspot's callers are grafted under
 * it with ids from 0 up (graftIncoming), and the hotspot and group rows have
 * negative ones, so the hotspot is the nearest ancestor with a negative id.
 */
function hotspotOf(node: TreeNode): number {
  let n = node;
  while (n.id >= 0 && n.parent !== null) n = n.parent;
  return n.methodIdx;
}

/** Names a node for op titles: the short signature. */
export function nodeTitle(model: TreeModel, node: TreeNode): string {
  return parseMethod(model.methods[node.methodIdx] ?? '').signature;
}
