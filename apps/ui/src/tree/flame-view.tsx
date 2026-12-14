import { UndoOutlined } from '@ant-design/icons';
import { Button } from 'antd';
// The library's ES build imports its own stylesheet; flame-view.module.css
// restyles it for the theme.
import flamegraph from 'd3-flame-graph';
import type { FlameGraph, FlameGraphNode } from 'd3-flame-graph';
import { select } from 'd3-selection';
import { useEffect, useMemo, useRef, useState } from 'react';

import { formatCount, formatDurationMs } from '../calls/format';
import { useThemeMode } from '../ui/theme-mode';
import { useElementWidth } from '../ui/use-element-width';
import { parseMethod } from './method-info';
import { findNodeById } from './model';
import type { CategoryDef, TreeModel, TreeNode } from './model';
import { formatShare, shareOf } from './row-metrics';
import { categoryBlockColor } from './transforms/categories';
import { toFlameData } from './transforms/flame-data';
import type { FlameDatum } from './transforms/flame-data';
import styles from './flame-view.module.css';

// The Flame graph tab (09 §3.6), drawn by d3-flame-graph: an SVG icicle with
// the whole call on top. A frame's width is its share of the call, and a
// method's callees sit under it, in the Call Tree tab's order. A click zooms on a frame and
// selects its node, which the page shares with the Call Tree tab. The view
// adds what the library leaves out: category colors from the theme, keyboard
// access, accessible names, and the selection ring.

/** Height of one row of frames, in pixels. The frame's stroke draws the gap between rows. */
const CELL_HEIGHT = 28;
/** Zoom animation. Short: the graph is a tool, and a long ease delays the next click. */
const TRANSITION_MS = 300;
/** A frame this many pixels wide or narrower is not drawn, nor is anything under it. */
const MIN_FRAME_PX = 1;
/**
 * The most frames one view draws. Each frame is about five SVG elements, and
 * a wide, deep call can keep tens of thousands of frames above one pixel.
 */
export const MAX_FRAMES = 8_000;

/**
 * The frames to leave out of a view that spans `datum` across `width` pixels.
 * It holds every frame at most MIN_FRAME_PX wide with its whole subtree: the
 * library measures a frame by subtracting floating-point offsets, which can
 * put a frame counted here as too narrow just above the cutoff, and drawing
 * it would break the cap. Past `maxFrames` the widest frames stay, and a tie goes to the
 * frame that comes first in the tree's order, so a call of many equal paths
 * keeps some of them whole rather than losing them all at once. A frame is
 * never wider than its parent and comes after it, so a kept frame keeps its
 * ancestors. The set holds each left-out frame with its whole subtree: the
 * chart gives all of them no width, and the parent keeps their time as a gap
 * after its drawn children.
 */
export function culledFrames(datum: FlameDatum, width: number, maxFrames = MAX_FRAMES): Set<FlameDatum> {
  const culled = new Set<FlameDatum>();
  if (datum.value <= 0) return culled;
  const cullSubtree = (d: FlameDatum): void => {
    const subtree = [d];
    while (subtree.length > 0) {
      const s = subtree.pop()!;
      culled.add(s);
      for (const child of s.children) subtree.push(child);
    }
  };
  const scale = width / datum.value;
  // The frames wide enough to draw, in the tree's order.
  const drawn: FlameDatum[] = [];
  const stack = [datum];
  while (stack.length > 0) {
    const d = stack.pop()!;
    if (d.value * scale <= MIN_FRAME_PX) {
      // A zero-width frame draws nothing whatever the rounding.
      if (d.value > 0) cullSubtree(d);
      continue;
    }
    drawn.push(d);
    for (let i = d.children.length - 1; i >= 0; i--) stack.push(d.children[i]!);
  }
  if (drawn.length <= maxFrames) return culled;
  const order = new Map(drawn.map((d, i) => [d, i]));
  const ranked = [...drawn].sort((a, b) => b.value - a.value || order.get(a)! - order.get(b)!);
  for (const d of ranked.slice(maxFrames)) {
    if (!culled.has(d)) cullSubtree(d);
  }
  return culled;
}

type Frame = FlameGraphNode<FlameDatum>;

interface FlameViewProps {
  model: TreeModel;
  /** The selection the page shares between this tab and the Call Tree tab. */
  selectedId: number | null;
  onSelect: (id: number | null) => void;
}

/**
 * Resolves `var(--name)` to the value the current theme gives it. An SVG
 * `fill` attribute does not take `var()`, so the colors are resolved here and
 * the graph redraws on a theme change. Without a value (jsdom applies no
 * stylesheet), the `var()` text stays, which keeps the choice testable.
 */
function resolveColor(cssValue: string): string {
  const name = /^var\((--[\w-]+)\)$/.exec(cssValue)?.[1];
  if (name === undefined) return cssValue;
  const value = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  return value === '' ? cssValue : value;
}

export function FlameView({ model, selectedId, onSelect }: FlameViewProps) {
  const [graphRef, width] = useElementWidth<HTMLDivElement>();
  const theme = useThemeMode();
  const chartRef = useRef<FlameGraph<FlameDatum> | null>(null);
  // The node the graph is zoomed on; null shows the whole call. Node ids
  // survive a model rebuild (Adjust, Setup), so the zoom does too.
  const [zoomedId, setZoomedId] = useState<number | null>(null);
  const zoomedRef = useRef<number | null>(null);
  // The frame under the pointer and the frame with keyboard focus, tracked
  // apart, so leaving one frame does not clear the readout of the other. By
  // node id, so the readout always formats the current model's numbers.
  const [hoverId, setHoverId] = useState<number | null>(null);
  const [focusId, setFocusId] = useState<number | null>(null);

  const { names, qualified, describe } = useMemo(() => {
    const cache = new Map<number, { name: string; qualified: string }>();
    const lookup = (node: TreeNode): { name: string; qualified: string } => {
      let entry = cache.get(node.methodIdx);
      if (entry === undefined) {
        const word = model.methods[node.methodIdx] ?? '';
        const info = parseMethod(word);
        entry =
          info.bareSignature === ''
            ? { name: word, qualified: word }
            : { name: info.bareSignature.replace(/\(.*$/, ''), qualified: info.packagePrefix + info.bareSignature };
        cache.set(node.methodIdx, entry);
      }
      return entry;
    };
    /** The frame label: short, to fit a narrow frame. */
    const names = (node: TreeNode): string => lookup(node).name;
    /** The details name the package and the argument types, so overloads and same-named classes differ. */
    const qualified = (node: TreeNode): string => lookup(node).qualified;
    // Shares are of the whole call, also when the graph is zoomed: a zoom
    // changes the picture, not what the numbers mean.
    const callMs = model.root.durationMs;
    const describe = (node: TreeNode): string =>
      `${qualified(node)} · ${formatDurationMs(node.durationMs)} · ${formatShare(shareOf(node.durationMs, callMs))} of the call` +
      ` · self ${formatDurationMs(node.selfDurationMs)} · ×${formatCount(node.selfExecutions)}`;
    return { names, qualified, describe };
  }, [model]);

  // The library registers its callbacks once; they read the current props here.
  const latest = useRef({ selectedId, onSelect, describe });
  latest.current = { selectedId, onSelect, describe };
  const latestWidth = useRef(width);
  latestWidth.current = width;
  /** The selection this view made last, which tells it apart from one made in the Call Tree tab. */
  const ownSelection = useRef<number | null | undefined>(undefined);
  /** True while the view drives the zoom itself, so the click callback leaves the selection alone. */
  const quiet = useRef(false);
  /** Resolved frame colors of the current theme, by CSS value. */
  const fills = useRef(new Map<string, string>());
  /** The frames past the cap in the current view (culledFrames); the chart's getValue reads it. */
  const culled = useRef(new Set<FlameDatum>());
  /** The width and theme of the last draw, so the redraw effect skips the inputs the first draw used. */
  const drawn = useRef<{ width: number; theme: string } | null>(null);

  const setZoomed = (id: number | null): void => {
    zoomedRef.current = id;
    setZoomedId(id);
  };

  const rootFrame = (): Frame | null => {
    const el = graphRef.current;
    if (el === null || el.querySelector('svg') === null) return null;
    return (select(el).datum() as Frame | undefined) ?? null;
  };
  const findFrame = (id: number): Frame | null => rootFrame()?.descendants().find((d) => d.data.node.id === id) ?? null;

  /** Adds keyboard access, accessible names, and the selection ring. The library redraws them away on every update. */
  const decorate = (): void => {
    const el = graphRef.current;
    if (el === null) return;
    const { selectedId: selected, describe: label } = latest.current;
    select(el)
      .selectAll<SVGGElement, Frame>('g.frame')
      .classed(styles.selected ?? 'selected', (d) => d.data.node.id === selected)
      .attr('tabindex', 0)
      .attr('role', 'button')
      .attr('aria-label', (d) => label(d.data.node))
      .attr('aria-pressed', (d) => String(d.data.node.id === selected))
      .on('focus', (_event: FocusEvent, d) => setFocusId(d.data.node.id))
      .on('blur', (_event: FocusEvent, d) => setFocusId((cur) => (cur === d.data.node.id ? null : cur)))
      // Namespaced, so the library's own pointer handlers stay.
      .on('mouseover.readout', (_event: MouseEvent, d) => setHoverId(d.data.node.id))
      .on('mouseout.readout', (_event: MouseEvent, d) => setHoverId((cur) => (cur === d.data.node.id ? null : cur)))
      .on('keydown', (event: KeyboardEvent, d) => {
        // Enter and Space do what a click does: zoom on the frame and select it.
        if (event.key !== 'Enter' && event.key !== ' ') return;
        event.preventDefault();
        cullFor(d);
        chartRef.current?.zoomTo(d);
      });
  };

  /** Picks the frames past the cap for a view that spans `frame`, before the library draws it. */
  const cullFor = (frame: Frame | null): void => {
    const root = rootFrame();
    const spanned = frame ?? root;
    if (spanned === null) return;
    // A zoomed view also draws the frames above the zoomed one, faded; they
    // take their slots from the same cap.
    culled.current = culledFrames(spanned.data, latestWidth.current, MAX_FRAMES - spanned.depth);
  };

  /** Zooms without touching the selection; the library otherwise reports a zoom as a click. */
  const zoomQuietly = (frame: Frame | null): void => {
    const chart = chartRef.current;
    if (chart === null) return;
    quiet.current = true;
    try {
      // From the whole call: a frame hidden by the current zoom is otherwise
      // left with no width.
      cullFor(null);
      chart.resetZoom();
      if (frame !== null && frame.parent !== null) {
        cullFor(frame);
        chart.zoomTo(frame);
      }
    } finally {
      quiet.current = false;
    }
    setZoomed(frame === null || frame.parent === null ? null : frame.data.node.id);
    decorate();
  };

  // One chart per mount.
  useEffect(() => {
    const el = graphRef.current;
    const chart = flamegraph<FlameDatum>()
      .inverted(true)
      .sort(false)
      .selfValue(false)
      .cellHeight(CELL_HEIGHT)
      .minFrameSize(MIN_FRAME_PX)
      // A frame past the cap (culledFrames) gets no width, so the library culls it too.
      .getValue((d) => (culled.current.has(d) ? 0 : d.value))
      .transitionDuration(TRANSITION_MS)
      .resetHeightOnZoom(true)
      .getName((d) => `${d.data.name} · ${formatDurationMs(d.data.node.durationMs)}`)
      // The frame's tooltip. The readout tracks hover and focus itself (decorate).
      .setLabelHandler((d) => latest.current.describe(d.data.node))
      .setColorMapper((d) => {
        const css = d.data.category === null ? 'var(--pf-color-bar-soft)' : categoryBlockColor(d.data.category);
        let fill = fills.current.get(css);
        if (fill === undefined) {
          fill = resolveColor(css);
          fills.current.set(css, fill);
        }
        return fill;
      })
      .onClick((d) => {
        if (quiet.current) return;
        const id = d.data.node.id;
        setZoomed(d.parent === null ? null : id);
        // A second click on the selected frame clears the selection, as in the tree.
        const next = latest.current.selectedId === id ? null : id;
        ownSelection.current = next;
        latest.current.onSelect(next);
        decorate();
      });
    chartRef.current = chart;
    // A click zooms inside the library, which draws at once. This capture
    // listener runs first and picks the frames to draw for the frame about to fill the view.
    const beforeClick = (event: MouseEvent): void => {
      const target = event.target instanceof Element ? event.target.closest('g.frame') : null;
      if (target !== null) cullFor(select<Element, Frame>(target).datum());
    };
    el?.addEventListener('click', beforeClick, true);
    return () => {
      el?.removeEventListener('click', beforeClick, true);
      chart.destroy();
      chartRef.current = null;
      if (el !== null) select(el).datum(null);
    };
    // decorate and setZoomed read refs only; the chart lives as long as the view.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // The data: rebuilt with the model, which Adjust and Setup replace.
  useEffect(() => {
    const el = graphRef.current;
    const chart = chartRef.current;
    if (el === null || chart === null) return;
    const data = toFlameData(model.root, names);
    // A theme change in the same commit: the redraw effect will skip, so drop the old theme's fills here.
    if (drawn.current !== null && drawn.current.theme !== theme) fills.current = new Map();
    chart.width(width);
    culled.current = culledFrames(data, width);
    if (el.querySelector('svg') === null) select(el).datum(data).call(chart);
    else chart.update(data);
    drawn.current = { width, theme };
    const zoomed = zoomedRef.current;
    if (zoomed !== null) {
      // Adjust can take all the time from the zoomed frame, and a zoom on a
      // frame with no width hides the graph. The zoom then moves up to the
      // nearest ancestor that still takes time, or to the whole call.
      let frame = findFrame(zoomed);
      while (frame !== null && frame.data.value <= 0) frame = frame.parent;
      zoomQuietly(frame);
    } else decorate();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [model, names]);

  // Width and theme: a redraw of the same data, which keeps the zoom.
  useEffect(() => {
    const chart = chartRef.current;
    if (chart === null) return;
    // The data effect has just drawn at this width and theme (on mount, for one).
    if (drawn.current !== null && drawn.current.width === width && drawn.current.theme === theme) return;
    drawn.current = { width, theme };
    fills.current = new Map();
    chart.width(width);
    const zoomed = zoomedRef.current === null ? null : findFrame(zoomedRef.current);
    cullFor(zoomed);
    chart.update();
    decorate();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [width, theme]);

  // A selection made in the Call Tree tab zooms on its frame. One made here
  // is zoomed on already. A node with no time has no frame to zoom on: the
  // zoom would hide the whole graph, so the view stays as it is.
  useEffect(() => {
    if (selectedId !== ownSelection.current) {
      ownSelection.current = selectedId;
      if (selectedId !== null) {
        const frame = findFrame(selectedId);
        if (frame !== null && frame.data.value > 0) zoomQuietly(frame);
      }
    }
    decorate();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedId]);

  // The categories on screen, in the order a walk of the call meets them.
  const legend = useMemo(() => {
    const seen = new Set<CategoryDef>();
    const visit = (node: TreeNode): void => {
      if (node.category !== undefined) seen.add(node.category);
      node.children.forEach(visit);
    };
    visit(model.root);
    return [...seen];
  }, [model]);

  const selectedNode = selectedId === null ? null : findNodeById(model.root, selectedId);
  const zoomedNode = zoomedId === null ? null : findNodeById(model.root, zoomedId);
  const pointedId = hoverId ?? focusId;
  const pointedNode = pointedId === null ? null : findNodeById(model.root, pointedId);

  return (
    <div className={styles.flame}>
      <div className={styles.infoRow}>
        <span className={`pf-mono ${styles.readout}`}>
          {pointedNode !== null
            ? describe(pointedNode)
            : selectedNode !== null
              ? describe(selectedNode)
              : 'Hover a frame for its numbers. Click one to zoom in on it and select it.'}
        </span>
        {legend.map((category) => (
          <span key={category.name} className={styles.legend}>
            <span className={styles.swatch} style={{ background: categoryBlockColor(category) }} />
            {category.name}
          </span>
        ))}
        <span className={styles.legend}>
          <span className={styles.swatch} />
          No category
        </span>
      </div>
      {zoomedNode !== null ? (
        <div className={styles.zoomRow}>
          <span>
            Zoomed in on <span className="pf-mono">{qualified(zoomedNode)}</span>.
          </span>
          <Button size="small" type="link" icon={<UndoOutlined />} onClick={() => zoomQuietly(null)}>
            Reset zoom
          </Button>
        </div>
      ) : null}
      <div className={styles.scroller}>
        <div ref={graphRef} className={styles.graph} />
      </div>
      <div className={styles.caption}>
        The top frame is the whole call. A frame&apos;s width is its share of the call, and the methods it calls sit
        under it, in the Call Tree tab&apos;s order. The part of a frame with nothing under it is the method&apos;s own
        time; where the methods under a frame add up to more than the frame, the last of them are cut to fit. Frames
        too narrow to see are left out, and so are the narrowest ones past {formatCount(MAX_FRAMES)} frames. Click a
        frame to zoom in on it; the frames above it then stay as a faded path back.
      </div>
    </div>
  );
}
