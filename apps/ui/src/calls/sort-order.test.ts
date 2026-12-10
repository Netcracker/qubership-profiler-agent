import { afterEach, describe, expect, it, vi } from 'vitest';

import type { CallJSON } from '../api/types';
import {
  CALLS_ORDERS,
  DEFAULT_ORDER,
  ORDER_FIELDS,
  makeOrder,
  orderDirection,
  orderField,
  orderLabel,
  serverCanOrder,
  serverOrders,
  sortCalls,
} from './sort-order';

afterEach(() => vi.unstubAllEnvs());

interface Metrics {
  ts: number;
  duration: number;
  cpu: number;
  queue: number;
  calls: number;
  netRead: number;
  netWritten: number;
}

/** A call with the given sortable metrics; `id` is its record index. */
function call(id: number, m: Metrics): CallJSON {
  return {
    pk: {
      pod_namespace: 'ns',
      pod_service: 'svc',
      pod_name: 'pod',
      restart_time_ms: 0,
      trace_file_index: 0,
      buffer_offset: id,
      record_index: id,
    },
    ts_ms: m.ts,
    duration_ms: m.duration,
    method: 'm',
    thread_name: 't',
    cpu_time_ms: m.cpu,
    wait_time_ms: 0,
    memory_used: 0,
    queue_wait_ms: m.queue,
    suspend_ms: 0,
    child_calls: m.calls,
    transactions: 0,
    logs_generated: 0,
    logs_written: 0,
    file_read: 0,
    file_written: 0,
    net_read: m.netRead,
    net_written: m.netWritten,
    error_flag: false,
    retention_class: 'normal_clean',
    params: {},
    trace_blob_size: null,
    truncated_reason: null,
  };
}

// Each metric orders the three calls in a different way, so a selector that reads another metric gives another
// order. Net IO is the sum: net_read alone orders 2, 3, 1 and net_written alone 1, 3, 2.
const ROWS = [
  call(1, { ts: 1, duration: 3, cpu: 2, queue: 1, calls: 2, netRead: 3, netWritten: 0 }),
  call(2, { ts: 2, duration: 1, cpu: 3, queue: 3, calls: 1, netRead: 0, netWritten: 2 }),
  call(3, { ts: 3, duration: 2, cpu: 1, queue: 2, calls: 3, netRead: 1, netWritten: 0 }),
];

/** The record indexes of ROWS in ascending order of each field. */
const ASCENDING: Record<string, number[]> = {
  start: [1, 2, 3],
  duration: [2, 3, 1],
  cpu: [3, 1, 2],
  queue: [1, 3, 2],
  calls: [2, 1, 3],
  net: [3, 2, 1],
};

describe('sort orders', () => {
  it('lists the six fields of the contract in both directions', () => {
    expect(ORDER_FIELDS.map((f) => f.field)).toEqual(['start', 'duration', 'cpu', 'queue', 'calls', 'net']);
    expect(CALLS_ORDERS).toHaveLength(12);
    expect(orderField('duration_asc')).toBe('duration');
    expect(orderDirection('duration_asc')).toBe('asc');
    expect(makeOrder('net', 'desc')).toBe('net_desc');
    expect(orderLabel('queue_desc')).toBe('Queue wait');
  });

  it('gives each field its own order of the fixture', () => {
    expect(new Set(Object.values(ASCENDING).map((ids) => ids.join())).size).toBe(ORDER_FIELDS.length);
  });

  it.each(CALLS_ORDERS)('sorts the loaded rows by %s', (order) => {
    const sorted = sortCalls(ROWS, order).map((c) => c.pk.record_index);
    const ascending = ASCENDING[orderField(order)]!;
    expect(sorted).toEqual(orderDirection(order) === 'asc' ? ascending : [...ascending].reverse());
  });

  it('keeps the server order for ties', () => {
    const a = { ...ROWS[0]!, duration_ms: 5 };
    const b = { ...ROWS[1]!, duration_ms: 5 };
    expect(sortCalls([b, a], 'duration_desc')).toEqual([b, a]);
  });
});

describe('serverCanOrder', () => {
  it('sends only start time, newest first, to the real backend', () => {
    for (const order of CALLS_ORDERS) expect(serverCanOrder(order)).toBe(order === DEFAULT_ORDER);
  });

  it('sends every order to the dev mock', () => {
    vi.stubEnv('VITE_ENABLE_MSW', '1');
    expect(serverOrders().size).toBe(CALLS_ORDERS.length);
    for (const order of CALLS_ORDERS) expect(serverCanOrder(order)).toBe(true);
  });

  it('takes the set of served orders as a parameter', () => {
    expect(serverCanOrder('duration_desc', new Set(['start_desc', 'duration_desc']))).toBe(true);
    expect(serverCanOrder('duration_asc', new Set(['start_desc', 'duration_desc']))).toBe(false);
  });
});
