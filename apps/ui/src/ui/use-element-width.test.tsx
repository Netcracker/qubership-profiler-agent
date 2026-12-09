import { act, cleanup, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { useElementWidth } from './use-element-width';

function Probe() {
  const [ref, width] = useElementWidth<HTMLDivElement>(800);
  return (
    <div ref={ref} data-testid="probe">
      {width}
    </div>
  );
}

describe('useElementWidth', () => {
  afterEach(() => {
    cleanup();
    vi.restoreAllMocks();
  });

  it('reports the width the element measures', () => {
    vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockReturnValue(640);
    render(<Probe />);
    expect(screen.getByTestId('probe').textContent).toBe('640');
  });

  it('falls back when the element measures 0, as a hidden tab pane does', () => {
    render(<Probe />);
    expect(screen.getByTestId('probe').textContent).toBe('800');
  });

  it('reports a new width when the pane resizes after it opens', () => {
    // The pane starts hidden (width 0), as the Flame graph tab does before it is first shown.
    let width = 0;
    vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockImplementation(() => width);
    let notify: (() => void) | undefined;
    const observer = window.ResizeObserver;
    window.ResizeObserver = class {
      constructor(callback: ResizeObserverCallback) {
        notify = () => callback([], this as unknown as ResizeObserver);
      }
      observe(): void {}
      unobserve(): void {}
      disconnect(): void {}
    } as unknown as typeof ResizeObserver;
    try {
      render(<Probe />);
      expect(screen.getByTestId('probe').textContent).toBe('800');
      width = 640;
      act(() => notify!());
      expect(screen.getByTestId('probe').textContent).toBe('640');
    } finally {
      window.ResizeObserver = observer;
    }
  });

  it('keeps the last width when the pane is hidden again', () => {
    let width = 640;
    vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockImplementation(() => width);
    let notify: (() => void) | undefined;
    const observer = window.ResizeObserver;
    window.ResizeObserver = class {
      constructor(callback: ResizeObserverCallback) {
        notify = () => callback([], this as unknown as ResizeObserver);
      }
      observe(): void {}
      unobserve(): void {}
      disconnect(): void {}
    } as unknown as typeof ResizeObserver;
    try {
      render(<Probe />);
      expect(screen.getByTestId('probe').textContent).toBe('640');
      // Another tab opens and hides the pane: no redraw at the 800 px fallback.
      width = 0;
      act(() => notify!());
      expect(screen.getByTestId('probe').textContent).toBe('640');
    } finally {
      window.ResizeObserver = observer;
    }
  });

  it('falls back when the browser has no ResizeObserver', () => {
    vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockReturnValue(640);
    const observer = window.ResizeObserver;
    // setup-tests.ts defines it writable but not configurable, so vi.stubGlobal cannot replace it.
    (window as { ResizeObserver?: typeof ResizeObserver }).ResizeObserver = undefined;
    try {
      render(<Probe />);
      expect(screen.getByTestId('probe').textContent).toBe('800');
    } finally {
      window.ResizeObserver = observer;
    }
  });
});
