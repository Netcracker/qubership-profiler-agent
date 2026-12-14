import { useLayoutEffect, useRef, useState } from 'react';
import type { RefObject } from 'react';

/**
 * Tracks an element's pixel height for virtualised bodies. The third value
 * is false until the element has been measured: before that the height is
 * the fallback, a guess. A child's layout effect runs before this one, so a
 * list that scrolls a row into view on mount must wait for it.
 */
export function useElementHeight<T extends HTMLElement>(fallback = 400): [RefObject<T | null>, number, boolean] {
  const ref = useRef<T | null>(null);
  const [height, setHeight] = useState(fallback);
  const [measured, setMeasured] = useState(false);
  useLayoutEffect(() => {
    const el = ref.current;
    // Without a ResizeObserver the fallback is all there will ever be.
    if (el === null || typeof ResizeObserver === 'undefined') {
      setMeasured(true);
      return;
    }
    const observer = new ResizeObserver(() => setHeight(el.clientHeight));
    observer.observe(el);
    setHeight(el.clientHeight);
    setMeasured(true);
    return () => observer.disconnect();
  }, []);
  return [ref, height, measured];
}
