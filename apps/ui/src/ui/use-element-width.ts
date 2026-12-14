import { useLayoutEffect, useRef, useState } from 'react';
import type { RefObject } from 'react';

/**
 * Tracks an element's pixel width. A hidden element measures 0 (an inactive
 * tab pane, or any element under jsdom). Before the first positive width the
 * fallback stands in, so a caller that divides by the width always gets a
 * usable number. After that, a 0 means the pane was hidden, and the last
 * positive width stays: a hidden pane is not redrawn at a width it does not have.
 */
export function useElementWidth<T extends HTMLElement>(fallback = 1200): [RefObject<T | null>, number] {
  const ref = useRef<T | null>(null);
  const [width, setWidth] = useState(fallback);
  useLayoutEffect(() => {
    const el = ref.current;
    if (el === null || typeof ResizeObserver === 'undefined') return;
    let shown = false;
    const measure = (): void => {
      if (el.clientWidth > 0) {
        shown = true;
        setWidth(el.clientWidth);
      } else if (!shown) {
        setWidth(fallback);
      }
    };
    const observer = new ResizeObserver(measure);
    observer.observe(el);
    measure();
    return () => observer.disconnect();
  }, [fallback]);
  return [ref, width];
}
