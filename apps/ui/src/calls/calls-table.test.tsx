import { cleanup, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';

import type { CallJSON } from '../api/types';
import { CallsTable } from './calls-table';
import type { CallsTableProps } from './calls-table';
import { defaultColumnPrefs } from './column-prefs';

afterEach(cleanup);

const TRACE_ID = '4bf92f3577b34da6a3ce929d0e0e4736';

function call(recordIndex: number, params: Record<string, string[]>, durationMs = 250): CallJSON {
  return {
    pk: {
      pod_namespace: 'synthetic-ns',
      pod_service: 'orders',
      pod_name: `orders-7f9c-${recordIndex}`,
      restart_time_ms: 1_700_000_000_000,
      trace_file_index: 0,
      buffer_offset: recordIndex * 100,
      record_index: recordIndex,
    },
    ts_ms: 1_700_000_100_000 + recordIndex,
    duration_ms: durationMs,
    method: 'void com.example.OrderService.place()',
    thread_name: 'http-nio-8080-exec-1',
    cpu_time_ms: 40,
    wait_time_ms: 0,
    memory_used: 2048,
    queue_wait_ms: 3,
    suspend_ms: 0,
    child_calls: 12,
    transactions: 0,
    logs_generated: 0,
    logs_written: 0,
    file_read: 0,
    file_written: 0,
    net_read: 1024,
    net_written: 512,
    error_flag: false,
    retention_class: 'normal_clean',
    params,
    trace_blob_size: null,
    truncated_reason: null,
  };
}

const TRACED = call(1, { 'trace.id': [TRACE_ID] });
const UNTRACED = call(2, {});

function renderTable(props: Partial<CallsTableProps> = {}) {
  return render(
    <CallsTable
      rows={[TRACED, UNTRACED]}
      loading={false}
      prefs={defaultColumnPrefs()}
      onPrefsChange={vi.fn()}
      virtual={false}
      {...props}
    />,
  );
}

function rowOf(c: CallJSON): HTMLElement {
  return screen.getByText(c.pk.pod_name).closest('tr')!;
}

describe('CallsTable', () => {
  it('shows the default columns, with no settings column, and the column settings in the footer', () => {
    renderTable();
    const headers = screen.getAllByRole('columnheader').map((th) => th.textContent);
    expect(headers).toEqual(['Start', 'Duration', 'Pod', 'Title', 'trace_id', 'CPU', 'Queue', 'Calls', 'Net IO']);
    const chooser = screen.getByRole('button', { name: 'Choose columns' });
    expect(chooser.closest('thead')).toBeNull();
    expect(chooser.closest('.ant-table-footer')).not.toBeNull();
  });

  it('keeps the column settings while the table loads', () => {
    renderTable({ rows: [], loading: true });
    expect(screen.getByRole('button', { name: 'Choose columns' })).toBeInTheDocument();
  });

  it('calls onPickFilter with the pod name and the full trace ID', async () => {
    const user = userEvent.setup();
    const onPickFilter = vi.fn();
    renderTable({ onPickFilter });

    await user.click(screen.getByRole('button', { name: TRACED.pk.pod_name }));
    expect(onPickFilter).toHaveBeenLastCalledWith('pod', TRACED.pk.pod_name);

    const trace = within(rowOf(TRACED)).getByTitle(`Filter by trace_id ${TRACE_ID}`);
    expect(trace.textContent).toBe(`${TRACE_ID.slice(0, 12)}…`);
    await user.click(trace);
    expect(onPickFilter).toHaveBeenLastCalledWith('trace_id', TRACE_ID);
    expect(onPickFilter).toHaveBeenCalledTimes(2);
  });

  it('renders the pod and trace ID as plain text without onPickFilter', () => {
    renderTable();
    const row = rowOf(TRACED);
    expect(within(row).queryByRole('button', { name: TRACED.pk.pod_name })).toBeNull();
    expect(within(row).queryByTitle(/^Filter by/)).toBeNull();
    expect(within(row).getByTitle(TRACE_ID).textContent).toBe(`${TRACE_ID.slice(0, 12)}…`);
  });

  it('marks a call without a trace ID as not traced, with no filter shortcut', () => {
    renderTable({ onPickFilter: vi.fn() });
    const cell = within(rowOf(UNTRACED)).getByText('not traced');
    expect(cell).toHaveAttribute('title', expect.stringMatching(/no trace ID/));
    expect(within(rowOf(UNTRACED)).queryByTitle(/^Filter by trace_id/)).toBeNull();
  });

  it('reads the trace ID from the Brave param as well', () => {
    const brave = call(3, { 'brave.trace_id': ['a1b2c3d4e5f60718'] });
    renderTable({ rows: [brave] });
    expect(within(rowOf(brave)).getByTitle('a1b2c3d4e5f60718')).toBeInTheDocument();
  });

  it('links the duration to the call tree next to the heat dot', () => {
    const slow = call(4, {}, 3000);
    renderTable({ rows: [slow] });
    const link = within(rowOf(slow)).getByRole('link', { name: '3.0s' });
    expect(link).toHaveAttribute('href', expect.stringContaining('/tree/'));
    // Read the inline style: jsdom resolves the computed `background` shorthand and drops an unknown variable.
    expect((link.previousElementSibling as HTMLElement).style.background).toBe('var(--pf-color-crit)');
    // The dot and the fixed-width text box share one wrapper, so the dot does not follow the text width.
    expect(link.parentElement!.firstElementChild).toBe(link.previousElementSibling);
    expect(link).toHaveClass('pf-mono');
  });

  it('shows the browser-side "Sort by" note until a column sort replaces it', async () => {
    const user = userEvent.setup();
    renderTable({ sortNote: 'Sort by Duration applies to the loaded rows only' });
    expect(screen.getByText('Sort by Duration applies to the loaded rows only')).toBeInTheDocument();
    await user.click(screen.getAllByRole('columnheader').find((th) => th.textContent === 'CPU')!);
    expect(screen.queryByText('Sort by Duration applies to the loaded rows only')).toBeNull();
    expect(screen.getByText('Column sort applies to the loaded rows only')).toBeInTheDocument();
  });

  it('clears the column sort when a new "Sort by" order applies, and sorts again on a later header click', async () => {
    const user = userEvent.setup();
    const props = { loading: false, prefs: defaultColumnPrefs(), onPrefsChange: vi.fn(), virtual: false };
    const rows = [call(1, {}), call(2, {})];
    const order = () => screen.getAllByText(/^orders-7f9c-\d$/).map((el) => el.textContent);
    const sortByPodDescending = async () => {
      const header = () => screen.getAllByRole('columnheader').find((th) => th.textContent === 'Pod')!;
      await user.click(header());
      await user.click(header());
    };
    const { rerender } = render(<CallsTable {...props} rows={rows} sortBy="start_desc" />);

    await sortByPodDescending();
    expect(order()).toEqual(['orders-7f9c-2', 'orders-7f9c-1']);

    // A new "Sort by" order applies: the page passes the rows in that order, and they show in it.
    rerender(<CallsTable {...props} rows={rows} sortBy="duration_asc" />);
    expect(order()).toEqual(['orders-7f9c-1', 'orders-7f9c-2']);
    expect(screen.queryByText('Column sort applies to the loaded rows only')).toBeNull();

    await sortByPodDescending();
    expect(order()).toEqual(['orders-7f9c-2', 'orders-7f9c-1']);
  });

  it('notes in the footer that a column sort covers the loaded rows only', async () => {
    const user = userEvent.setup();
    renderTable({ footer: <span>2 loaded</span> });
    expect(screen.queryByText('Column sort applies to the loaded rows only')).toBeNull();
    await user.click(screen.getAllByRole('columnheader').find((th) => th.textContent === 'CPU')!);
    expect(screen.getByText('2 loaded')).toBeInTheDocument();
    expect(screen.getByText('Column sort applies to the loaded rows only')).toBeInTheDocument();
  });
});
