import { act, cleanup, configure, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { App as AntdApp, ConfigProvider } from 'antd';
import { HttpResponse, http } from 'msw';
import { Route, RouterProvider, Routes, createBrowserRouter, createMemoryRouter } from 'react-router';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

import { deleteAgentConfig, fetchAgentConfig, renderAgentConfig, saveAgentConfig } from '../agents/api';
import type { AgentConfigSettings } from '../agents/types';
import { AGENT_APPLY_DELAY_MS, resetAgentConfigMock } from '../mocks/agent-config';
import { server } from '../mocks/node';
import { AgentsPage } from './agents-page';

// The page against the mock of the draft API (plan 2026-10-13-ui-redesign
// §4.7). The mock derives agent statuses from Date.now(), so the tests fake
// Date only: timers stay real, and the polling tests poll on a short interval.

const POLL_MS = 20;

// The other tests keep the page from polling. Each poll answer is an urgent
// state update, and react-router renders a navigation as a transition, which
// an urgent update interrupts and restarts. A scope with a pending agent polls
// from the start, so at 20 ms a tab switch that takes longer than that to
// render, as it does when the whole suite runs at once, keeps restarting and
// misses the wait for it.
const NO_POLL_MS = 60 * 60 * 1000;

// The default second is too short for a page that loads three resources when
// the whole suite runs at once.
configure({ asyncUtilTimeout: 5000 });

beforeAll(() => server.listen({ onUnhandledFrame: 'error' }));
beforeEach(() => {
  vi.useFakeTimers({ toFake: ['Date'] });
  resetAgentConfigMock();
});
afterEach(() => {
  cleanup();
  server.resetHandlers();
  server.events.removeAllListeners();
  vi.useRealTimers();
});
afterAll(() => server.close());

/**
 * A data router, as in the app: the page holds navigations with `useBlocker`.
 * `history` puts entries before the path, for Back, and after it, for Forward.
 */
function renderAgentsPage(
  path: string,
  pollIntervalMs = NO_POLL_MS,
  history: { before?: string[]; after?: string[]; basename?: string } = {},
) {
  const before = history.before ?? [];
  const router = createMemoryRouter(
    [
      { path: '/agents', element: <AgentsPage pollIntervalMs={pollIntervalMs} /> },
      { path: '/calls', element: <div>Calls screen</div> },
    ],
    {
      basename: history.basename,
      initialEntries: [...before, path, ...(history.after ?? [])],
      initialIndex: before.length,
    },
  );
  render(
    // Without motion a closed dialog or popover leaves the DOM at once, not
    // after an animation that jsdom never finishes.
    <ConfigProvider theme={{ token: { motion: false } }}>
      <AntdApp>
        <RouterProvider router={router} />
      </AntdApp>
    </ConfigProvider>,
  );
  return router;
}

/** Counts the requests for the agents of a scope. */
function countAgentRequests(): () => number {
  let count = 0;
  server.events.on('request:start', ({ request }) => {
    if (new URL(request.url).pathname.endsWith('/agents')) count += 1;
  });
  return () => count;
}

// Found by the title text: antd gives every generated id the same value under
// test, so a dialog's accessible name can resolve to another element.
async function findDialog(title: string): Promise<HTMLElement> {
  const dialog = (await screen.findByText(title)).closest('[role="dialog"]');
  if (!(dialog instanceof HTMLElement)) throw new Error(`${title} is not in a dialog`);
  return dialog;
}

const scopeButton = (): HTMLElement => screen.getByRole('button', { name: /^Scope/ });

async function openScopeList(): Promise<HTMLElement> {
  fireEvent.click(scopeButton());
  const list = await screen.findByRole('listbox', { name: 'Scope' });
  await within(list).findByText('Default');
  return list;
}

function option(list: HTMLElement, name: string, index = 0): HTMLElement {
  const match = within(list).getAllByText(name)[index]?.closest('[role="option"]');
  if (!(match instanceof HTMLElement)) throw new Error(`no scope option named ${name}`);
  return match;
}

describe('AgentsPage frame', () => {
  it('opens the Default scope on the Settings tab without a query string', async () => {
    renderAgentsPage('/agents');
    expect(scopeButton()).toHaveTextContent('Default');
    expect(screen.getByText('Applies to every agent without a more specific config')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: 'Settings' })).toHaveAttribute('aria-selected', 'true');
    expect(await screen.findByText('revision 10')).toBeInTheDocument();
    expect(await screen.findByRole('tab', { name: 'Agents (13)' })).toBeInTheDocument();
  });

  it('summarizes the agents of the scope by status', async () => {
    renderAgentsPage('/agents?scope=staging-orders');
    expect(screen.getByText('Namespace')).toBeInTheDocument();
    expect(await screen.findByText('1 applied')).toBeInTheDocument();
    expect(screen.getByText('1 not managed')).toBeInTheDocument();
    expect(screen.queryByText(/failed$/)).not.toBeInTheDocument();
  });

  it('names the scope that an inheriting scope takes its config from', async () => {
    renderAgentsPage('/agents?scope=prod-orders%2Forder-api-gateway');
    expect(scopeButton()).toHaveTextContent('prod-orders / order-api-gateway');
    const banner = await screen.findByText(/This scope has no config of its own/);
    expect(within(banner).getByText('Default')).toBeInTheDocument();
  });

  it('shows no inheritance note on a scope with its own config', async () => {
    renderAgentsPage('/agents?scope=prod-orders%2Forder-processing');
    expect(await screen.findByText('revision 14')).toBeInTheDocument();
    expect(screen.queryByText(/This scope has no config of its own/)).not.toBeInTheDocument();
  });

  // `scopes` and `render` are also fixed words of the API: they must reach the
  // per-scope endpoints like any other id, not the scope list or the renderer.
  it.each(['no-such-namespace', 'scopes', 'render'])('reports an unknown scope %s and offers a retry', async (id) => {
    renderAgentsPage(`/agents?scope=${id}`);
    expect(await screen.findByText(`Could not load the config of ${id}`)).toBeInTheDocument();
    expect(screen.getAllByRole('button', { name: 'Retry' }).length).toBeGreaterThan(0);
    expect(screen.getByRole('button', { name: /^Scope/ })).toBeEnabled();
  });
});

describe('scope picker', () => {
  it('marks each scope with the worst status of its agents', async () => {
    renderAgentsPage('/agents');
    const list = await openScopeList();
    const dot = (name: string, index = 0): string | null =>
      within(option(list, name, index)).getByRole('img').getAttribute('aria-label');

    expect(dot('Default')).toBe('Failed');
    expect(dot('prod-orders')).toBe('Failed');
    expect(dot('prod-billing')).toBe('Applied');
    expect(dot('staging-orders')).toBe('Not managed');
    // Two services share the name; the first is the one under prod-orders.
    expect(dot('order-api-gateway', 0)).toBe('Applied');
    expect(dot('order-api-gateway', 1)).toBe('Not managed');
  });

  it('puts the worst status of the open scope on the button', async () => {
    renderAgentsPage('/agents?scope=prod-orders%2Forder-processing');
    await screen.findByText('1 failed');
    expect(scopeButton().querySelector('[data-status]')).toHaveAttribute('data-status', 'failed');
  });

  it('shows the own-config badge and the agent count of a scope', async () => {
    renderAgentsPage('/agents');
    const list = await openScopeList();
    expect(option(list, 'order-processing')).toHaveTextContent('own config');
    expect(option(list, 'order-processing')).toHaveTextContent(/3$/);
    expect(option(list, 'inventory-sync')).not.toHaveTextContent('own config');
    // Default always has a config, so the badge would say nothing there.
    expect(option(list, 'Default')).not.toHaveTextContent('own config');
  });

  it('writes the picked scope to the URL and keeps the tab', async () => {
    const router = renderAgentsPage('/agents?tab=agents');
    const list = await openScopeList();
    fireEvent.click(option(list, 'billing-core'));

    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing%2Fbilling-core&tab=agents'));
    expect(scopeButton()).toHaveTextContent('prod-billing / billing-core');
    expect(await screen.findByRole('tab', { name: 'Agents (2)' })).toHaveAttribute('aria-selected', 'true');
  });
  it('closes the list without leaving the scope when the open scope is picked again', async () => {
    const router = renderAgentsPage('/agents?scope=prod-billing');
    fireEvent.click(option(await openScopeList(), 'prod-billing'));

    await waitFor(() => expect(scopeButton()).toHaveAttribute('aria-expanded', 'false'));
    expect(router.state.location.search).toBe('?scope=prod-billing');
  });

  it('closes the list on a second click of the button', async () => {
    renderAgentsPage('/agents');
    await openScopeList();
    expect(scopeButton()).toHaveAttribute('aria-expanded', 'true');

    fireEvent.click(scopeButton());
    await waitFor(() => expect(scopeButton()).toHaveAttribute('aria-expanded', 'false'));
  });
});

describe('tabs', () => {
  it('writes the picked tab to the URL and keeps the scope', async () => {
    const router = renderAgentsPage('/agents?scope=prod-billing');
    fireEvent.click(screen.getByRole('tab', { name: 'Raw config' }));
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing&tab=raw'));

    fireEvent.click(screen.getByRole('tab', { name: 'Settings' }));
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing'));
  });
});

describe('Settings tab', () => {
  const card = (title: string): Promise<HTMLElement> => screen.findByRole('group', { name: title });

  it('shows the settings of a scope with its own config', async () => {
    renderAgentsPage('/agents?scope=prod-orders%2Forder-processing');
    const packages = await card('Packages');
    expect(within(packages).getByText('com.acme.orders.**')).toBeInTheDocument();
    expect(within(packages).getByText('com.acme.orders.generated.**')).toBeInTheDocument();
    expect(within(await card('Call parameters')).getByText('order.id')).toBeInTheDocument();
    expect(within(await card('Plugins')).getByText(/8 of 22 are on\.$/)).toBeInTheDocument();
    expect(within(await card('Set at startup')).getByText('profiler-collector.profiler:1715')).toBeInTheDocument();
  });

  it('shows an inheriting scope the settings of the scope it inherits from', async () => {
    renderAgentsPage('/agents?scope=staging-orders%2Forder-processing');
    // staging-orders turns recording off, and its services inherit that.
    expect(within(await card('Profiling')).getByRole('switch')).not.toBeChecked();
    expect(within(await card('Packages')).getByText('com.acme.**')).toBeInTheDocument();
  });
});

describe('Agents tab', () => {
  it('lists the agents of the scope with their revision, status, and detail', async () => {
    renderAgentsPage('/agents?scope=prod-orders%2Forder-processing&tab=agents');
    const failed = (await screen.findByText('order-processing-7c9d4f6b8-m4tqz')).closest('tr');
    if (failed === null) throw new Error('the agent is not in a table row');

    expect(within(failed).getByText('3.2.1')).toBeInTheDocument();
    expect(within(failed).getByText('13 → 14')).toBeInTheDocument();
    expect(within(failed).getByText('Failed')).toBeInTheDocument();
    expect(within(failed).getByText(/Class reload failed for 2 of 148 classes/)).toBeInTheDocument();
    expect(screen.getByText('order-processing-7c9d4f6b8-x2k9p').closest('tr')).toHaveTextContent('Applied');
  });

  it('shows no revision for an agent that cannot be managed', async () => {
    renderAgentsPage('/agents?scope=staging-orders%2Forder-api-gateway&tab=agents');
    const row = (await screen.findByText('order-api-gateway-6c9d8b7f5-n5pvh')).closest('tr');
    expect(row).toHaveTextContent('n/a');
    expect(row).toHaveTextContent('Not managed');
  });

  it('polls while an agent is pending and stops once none is', async () => {
    const requests = countAgentRequests();
    renderAgentsPage('/agents?scope=prod-orders%2Forder-processing&tab=agents', POLL_MS);

    expect(await screen.findByText('Pending')).toBeInTheDocument();
    await waitFor(() => expect(requests()).toBeGreaterThan(3));

    // The pending agent reports, and the next poll sees it applied.
    vi.setSystemTime(Date.now() + AGENT_APPLY_DELAY_MS);
    await waitFor(() => expect(screen.queryByText('Pending')).not.toBeInTheDocument());
    expect(screen.queryByText('1 pending')).not.toBeInTheDocument();
    expect(screen.getByText('2 applied')).toBeInTheDocument();

    const settled = requests();
    await new Promise((resolve) => setTimeout(resolve, POLL_MS * 10));
    expect(requests()).toBe(settled);
  });

  it('keeps polling a pending rollout through a failed request and reports it on every tab', async () => {
    renderAgentsPage('/agents?scope=prod-orders%2Forder-processing', POLL_MS);
    expect(await screen.findByText('1 pending')).toBeInTheDocument();

    server.use(
      http.get('/api/v1/agent-config/scopes/:scope/agents', () => new HttpResponse(null, { status: 503 }), {
        once: true,
      }),
    );
    // Seen from Settings: the error is above the tabs, and the rollout stays pending.
    expect(await screen.findByText('Could not load the agents')).toBeInTheDocument();
    expect(screen.getByText('1 pending')).toBeInTheDocument();
    expect(scopeButton().querySelector('[data-status]')).toHaveAttribute('data-status', 'failed');

    // The poll goes on, and the next answer clears the error.
    vi.setSystemTime(Date.now() + AGENT_APPLY_DELAY_MS);
    await waitFor(() => expect(screen.queryByText('1 pending')).not.toBeInTheDocument());
    expect(screen.queryByText('Could not load the agents')).not.toBeInTheDocument();
  });

  it('reads the scope tree once more after the rollout settles', async () => {
    // The last poll may read the tree before the last agent reports, so a read
    // that starts after the settled answer of the agents is the one that counts.
    let advanced = false;
    let settled = false;
    let treeReadsAfter = 0;
    server.events.on('response:mocked', ({ request }) => {
      if (advanced && new URL(request.url).pathname.endsWith('/agents')) settled = true;
    });
    server.events.on('request:start', ({ request }) => {
      if (settled && new URL(request.url).pathname === '/api/v1/agent-config/scopes') treeReadsAfter += 1;
    });
    renderAgentsPage('/agents?scope=prod-orders%2Forder-processing&tab=agents', POLL_MS);
    expect(await screen.findByText('Pending')).toBeInTheDocument();

    vi.setSystemTime(Date.now() + AGENT_APPLY_DELAY_MS);
    advanced = true;
    await waitFor(() => expect(screen.queryByText('Pending')).not.toBeInTheDocument());
    await waitFor(() => expect(treeReadsAfter).toBeGreaterThan(0));
  });

  it('does not poll a scope without a pending agent', async () => {
    const requests = countAgentRequests();
    renderAgentsPage('/agents?scope=prod-billing&tab=agents', POLL_MS);

    expect(await screen.findByText('billing-core-8b6d5c7f9-h4wsm')).toBeInTheDocument();
    await new Promise((resolve) => setTimeout(resolve, POLL_MS * 10));
    expect(requests()).toBe(1);
  });
});

/** Records the requests that change a config: the method, the path with its query, and the JSON body. */
function recordWrites(): { method: string; path: string; body: unknown }[] {
  const writes: { method: string; path: string; body: unknown }[] = [];
  server.events.on('request:start', async ({ request }) => {
    if (request.method !== 'PUT' && request.method !== 'DELETE') return;
    const text = await request.clone().text();
    writes.push({
      method: request.method,
      path: decodeURIComponent(new URL(request.url).pathname) + new URL(request.url).search,
      body: text === '' ? null : JSON.parse(text),
    });
  });
  return writes;
}

/** Flips "Record calls", the smallest edit there is. */
async function toggleRecording(): Promise<void> {
  fireEvent.click(within(await screen.findByRole('group', { name: 'Profiling' })).getByRole('switch'));
}

const applyBar = (): HTMLElement | null => screen.queryByRole('region', { name: 'Unsaved changes' });

/** Holds every write of the given method until `release` is called; the mock then answers it. */
function holdWrites(method: 'put' | 'delete' = 'put'): () => void {
  let release = (): void => {};
  const released = new Promise<void>((resolve) => {
    release = resolve;
  });
  server.use(
    http[method]('/api/v1/agent-config/scopes/:scope', async () => {
      await released;
    }),
  );
  return release;
}

describe('applying changes', () => {
  it('shows the bar on the first change and hides it on Discard', async () => {
    renderAgentsPage('/agents?scope=prod-billing');
    await screen.findByRole('group', { name: 'Profiling' });
    expect(applyBar()).not.toBeInTheDocument();

    await toggleRecording();
    expect(applyBar()).toHaveTextContent('You have unsaved changes.');

    fireEvent.click(screen.getByRole('button', { name: 'Discard' }));
    expect(applyBar()).not.toBeInTheDocument();
    expect(within(screen.getByRole('group', { name: 'Profiling' })).getByRole('switch')).toBeChecked();
  });

  it('hides the bar when the change is undone by hand', async () => {
    renderAgentsPage('/agents?scope=prod-billing');
    await toggleRecording();
    expect(applyBar()).toBeInTheDocument();
    await toggleRecording();
    expect(applyBar()).not.toBeInTheDocument();
  });

  it('counts the agents that can pull the config, not the unmanaged ones', async () => {
    // staging-orders has two agents, and one of them cannot pull config.
    renderAgentsPage('/agents?scope=staging-orders');
    await screen.findByRole('tab', { name: 'Agents (2)' });
    await toggleRecording();
    expect(screen.getByRole('button', { name: 'Apply to 1 agent' })).toBeInTheDocument();
  });

  it('leaves out the agents of a scope below that has its own config', async () => {
    // Of the 13 agents, one cannot pull config, prod-orders/order-processing
    // keeps its own config for its three, and staging-orders keeps its own for
    // its managed one.
    renderAgentsPage('/agents');
    await screen.findByRole('tab', { name: 'Agents (13)' });
    await toggleRecording();
    expect(await screen.findByRole('button', { name: 'Apply to 8 agents' })).toBeInTheDocument();
  });

  it('sends the revision the page loaded and then shows the agents', async () => {
    const writes = recordWrites();
    const router = renderAgentsPage('/agents?scope=prod-orders%2Forder-processing');
    expect(await screen.findByText('revision 14')).toBeInTheDocument();
    await screen.findByRole('tab', { name: 'Agents (3)' });
    await toggleRecording();

    fireEvent.click(screen.getByRole('button', { name: 'Apply to 3 agents' }));

    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-orders%2Forder-processing&tab=agents'));
    await waitFor(() => expect(writes).toHaveLength(1));
    expect(writes[0]).toMatchObject({
      method: 'PUT',
      path: '/api/v1/agent-config/scopes/prod-orders/order-processing',
      body: { expected_revision: 14, settings: { enabled: false } },
    });
    expect(await screen.findByText('revision 15')).toBeInTheDocument();
    await waitFor(() => expect(applyBar()).not.toBeInTheDocument());
    // Every managed agent of the scope was handed the new revision.
    await waitFor(() => expect(screen.getByText('3 pending')).toBeInTheDocument());
    expect((await screen.findAllByText('14 → 15')).length).toBeGreaterThan(0);
  });

  it('gives an inheriting scope its own config on apply', async () => {
    const writes = recordWrites();
    renderAgentsPage('/agents?scope=prod-orders%2Forder-api-gateway');
    expect(await screen.findByText(/This scope has no config of its own/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Use inherited config' })).not.toBeInTheDocument();
    await screen.findByRole('tab', { name: 'Agents (2)' });

    await toggleRecording();
    expect(applyBar()).toHaveTextContent('Applying gives this scope its own config, as a new revision.');
    fireEvent.click(screen.getByRole('button', { name: 'Apply to 2 agents' }));

    await waitFor(() => expect(screen.queryByText(/This scope has no config of its own/)).not.toBeInTheDocument());
    // The save went to the scope itself, against the revision of the inherited config.
    expect(writes[0]).toMatchObject({
      method: 'PUT',
      path: '/api/v1/agent-config/scopes/prod-orders/order-api-gateway',
      body: { expected_revision: 10 },
    });
    expect(screen.getByText('revision 15')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Use inherited config' })).toBeInTheDocument();
    expect(option(await openScopeList(), 'order-api-gateway')).toHaveTextContent('own config');
  });

  it('deletes the own config of a scope on "Use inherited config"', async () => {
    const writes = recordWrites();
    const router = renderAgentsPage('/agents?scope=prod-orders%2Forder-processing');
    fireEvent.click(await screen.findByRole('button', { name: 'Use inherited config' }));
    expect(await screen.findByText(/that use it and can pull config get the config of Default\./)).toBeInTheDocument();
    expect(writes).toHaveLength(0);

    fireEvent.click(screen.getByRole('button', { name: 'Delete own config' }));

    const banner = await screen.findByText(/This scope has no config of its own/);
    expect(within(banner).getByText('Default')).toBeInTheDocument();
    expect(writes).toEqual([
      {
        method: 'DELETE',
        path: '/api/v1/agent-config/scopes/prod-orders/order-processing?expected_revision=14',
        body: null,
      },
    ]);
    expect(screen.queryByRole('button', { name: 'Use inherited config' })).not.toBeInTheDocument();
    await waitFor(() => expect(router.state.location.search).toContain('tab=agents'));
  });

  it('keeps "Delete own config" disabled while an apply is on its way', async () => {
    const release = holdWrites('put');
    renderAgentsPage('/agents?scope=prod-orders%2Forder-processing');
    fireEvent.click(await screen.findByRole('button', { name: 'Use inherited config' }));
    const remove = await screen.findByRole('button', { name: 'Delete own config' });
    expect(remove).toBeEnabled();

    await toggleRecording();
    fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));

    await waitFor(() => expect(remove).toBeDisabled());
    release();
  });

  it('reads the scope list again on Retry and then offers the inherited config', async () => {
    server.use(http.get('/api/v1/agent-config/scopes', () => new HttpResponse(null, { status: 503 }), { once: true }));
    renderAgentsPage('/agents?scope=prod-orders%2Forder-processing');
    const failure = (await screen.findByText('Could not load the scopes')).closest('[role="alert"]');
    if (!(failure instanceof HTMLElement)) throw new Error('the scope list failure is not an alert');
    expect(await screen.findByText('revision 14')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Use inherited config' })).not.toBeInTheDocument();

    fireEvent.click(within(failure).getByRole('button', { name: 'Retry' }));

    expect(await screen.findByRole('button', { name: 'Use inherited config' })).toBeInTheDocument();
    expect(screen.queryByText('Could not load the scopes')).not.toBeInTheDocument();
    fireEvent.click(option(await openScopeList(), 'prod-billing'));
    await waitFor(() => expect(scopeButton()).toHaveTextContent('prod-billing'));
  });

  it('offers the inherited config only once the scope list names the scope it comes from', async () => {
    // The service gets an own config under staging-orders, which has one too.
    const scope = 'staging-orders/order-processing';
    const inherited = await fetchAgentConfig(scope);
    await saveAgentConfig(scope, { expected_revision: inherited.revision, settings: inherited.settings });
    let release = (): void => {};
    const released = new Promise<void>((resolve) => {
      release = resolve;
    });
    server.use(
      http.get('/api/v1/agent-config/scopes', async () => {
        await released;
      }),
    );
    renderAgentsPage(`/agents?scope=${encodeURIComponent(scope)}`);
    expect(await screen.findByText('revision 15')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Use inherited config' })).not.toBeInTheDocument();

    release();
    fireEvent.click(await screen.findByRole('button', { name: 'Use inherited config' }));
    expect(
      await screen.findByText(/that use it and can pull config get the config of staging-orders\./),
    ).toBeInTheDocument();
  });

  it('keeps a config that someone saved after the page loaded when asked to delete it', async () => {
    const scope = 'prod-orders/order-processing';
    renderAgentsPage(`/agents?scope=${encodeURIComponent(scope)}`);
    fireEvent.click(await screen.findByRole('button', { name: 'Use inherited config' }));

    // Someone else saves the scope while this page holds revision 14.
    const theirs = await fetchAgentConfig(scope);
    await saveAgentConfig(scope, {
      expected_revision: theirs.revision,
      settings: { ...theirs.settings, enabled: false },
    });

    fireEvent.click(await screen.findByRole('button', { name: 'Delete own config' }));
    const dialog = await findDialog('The config changed');
    expect(dialog).toHaveTextContent('your delete request was refused');
    expect(dialog).not.toHaveTextContent('your changes were not applied');
    expect(dialog).not.toHaveTextContent('discards your changes');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Close' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(await fetchAgentConfig(scope)).toMatchObject({ owner: scope, revision: 15 });
  });

  it('reports a refused delete without claiming the config still exists when another writer deleted it', async () => {
    const scope = 'prod-orders/order-processing';
    renderAgentsPage(`/agents?scope=${encodeURIComponent(scope)}`);
    fireEvent.click(await screen.findByRole('button', { name: 'Use inherited config' }));

    const theirs = await fetchAgentConfig(scope);
    await deleteAgentConfig(scope, theirs.revision);

    fireEvent.click(await screen.findByRole('button', { name: 'Delete own config' }));
    const dialog = await findDialog('The config changed');
    expect(dialog).toHaveTextContent('your delete request was refused');
    expect(dialog).not.toHaveTextContent('was not deleted');
    expect(dialog).not.toHaveTextContent('your changes were not applied');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Reload' }));
    expect(await screen.findByText(/This scope has no config of its own/)).toBeInTheDocument();
  });

  it('says that the delete was refused when a delete conflicts with unsaved edits', async () => {
    const scope = 'prod-orders/order-processing';
    renderAgentsPage(`/agents?scope=${encodeURIComponent(scope)}`);
    await toggleRecording();
    fireEvent.click(await screen.findByRole('button', { name: 'Use inherited config' }));

    const theirs = await fetchAgentConfig(scope);
    await saveAgentConfig(scope, {
      expected_revision: theirs.revision,
      settings: { ...theirs.settings, min_duration_ms: 77 },
    });

    fireEvent.click(await screen.findByRole('button', { name: 'Delete own config' }));
    const dialog = await findDialog('The config changed');
    expect(dialog).toHaveTextContent('your delete request was refused');
    expect(dialog).toHaveTextContent('discards your changes');
    expect(dialog).not.toHaveTextContent('your changes were not applied');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Keep editing' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(applyBar()).toBeInTheDocument();
  });

  it('offers Close without mentioning discarded edits when an apply conflicts after edits are undone', async () => {
    const scope = 'prod-billing';
    renderAgentsPage(`/agents?scope=${scope}`);
    await toggleRecording();

    const theirs = await fetchAgentConfig(scope);
    await saveAgentConfig(scope, {
      expected_revision: theirs.revision,
      settings: { ...theirs.settings, min_duration_ms: 77 },
    });

    const release = holdWrites('put');
    fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));
    await toggleRecording();
    release();

    const dialog = await findDialog('The config changed');
    expect(dialog).toHaveTextContent('your changes were not applied');
    expect(dialog).not.toHaveTextContent('discards your changes');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Close' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(applyBar()).not.toBeInTheDocument();
  });

  it('stays on the scope the user opened while a return to the inherited config was on its way', async () => {
    const release = holdWrites('delete');
    let answered = false;
    server.events.on('response:mocked', ({ request }) => {
      if (request.method === 'DELETE') answered = true;
    });
    const router = renderAgentsPage('/agents?scope=prod-orders%2Forder-processing');
    fireEvent.click(await screen.findByRole('button', { name: 'Use inherited config' }));
    fireEvent.click(await screen.findByRole('button', { name: 'Delete own config' }));

    fireEvent.click(option(await openScopeList(), 'prod-billing'));
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing'));
    expect(await screen.findByText('revision 10')).toBeInTheDocument();
    release();

    // The answer arrives without taking the page back to the scope it deleted.
    await waitFor(() => expect(answered).toBe(true));
    await act(() => new Promise((resolve) => setTimeout(resolve, 0)));
    expect(router.state.location.search).toBe('?scope=prod-billing');
    expect(screen.getByText('revision 10')).toBeInTheDocument();
    expect(screen.getByText(/This scope has no config of its own/)).toBeInTheDocument();
  });

  it('reports a failed return to the inherited config and keeps the own config', async () => {
    server.use(http.delete('/api/v1/agent-config/scopes/:scope', () => new HttpResponse(null, { status: 503 })));
    const router = renderAgentsPage('/agents?scope=prod-orders%2Forder-processing');
    fireEvent.click(await screen.findByRole('button', { name: 'Use inherited config' }));
    fireEvent.click(await screen.findByRole('button', { name: 'Delete own config' }));

    const error = await screen.findByText(/^Could not return to the inherited config: 503/);
    expect(screen.getByText('revision 14')).toBeInTheDocument();
    expect(screen.queryByText(/This scope has no config of its own/)).not.toBeInTheDocument();
    expect(router.state.location.search).toBe('?scope=prod-orders%2Forder-processing');

    const alert = error.closest('[role="alert"]');
    if (!(alert instanceof HTMLElement)) throw new Error('the error is not an alert');
    fireEvent.click(within(alert).getByRole('button', { name: /close/i }));
    await waitFor(() =>
      expect(screen.queryByText(/^Could not return to the inherited config/)).not.toBeInTheDocument(),
    );
  });

  it('offers no way back to an inherited config on Default', async () => {
    renderAgentsPage('/agents');
    expect(await screen.findByText('revision 10')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Use inherited config' })).not.toBeInTheDocument();
  });

  it('says that the config changed, and reloads or keeps the edits', async () => {
    const scope = 'prod-billing';
    renderAgentsPage(`/agents?scope=${scope}`);
    await screen.findByRole('tab', { name: 'Agents (4)' });
    await toggleRecording();

    // Someone else saves the scope while this page holds revision 10.
    const theirs = await fetchAgentConfig(scope);
    await saveAgentConfig(scope, {
      expected_revision: theirs.revision,
      settings: { ...theirs.settings, min_duration_ms: 77 },
    });

    fireEvent.click(screen.getByRole('button', { name: 'Apply to 4 agents' }));
    const dialog = await findDialog('The config changed');
    expect(dialog).toHaveTextContent('your changes were not applied');

    fireEvent.click(within(dialog).getByRole('button', { name: 'Keep editing' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(applyBar()).toBeInTheDocument();
    expect(within(screen.getByRole('group', { name: 'Profiling' })).getByRole('switch')).not.toBeChecked();
    expect(screen.getByText('revision 10')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Apply to 4 agents' }));
    fireEvent.click(
      within(await findDialog('The config changed')).getByRole('button', {
        name: 'Reload',
      }),
    );
    // The old settings leave at once: an edit made on them before the new
    // revision arrives would undo the other save.
    expect(screen.queryByRole('group', { name: 'Profiling' })).not.toBeInTheDocument();
    expect(applyBar()).not.toBeInTheDocument();

    expect(await screen.findByText('revision 15')).toBeInTheDocument();
    expect(applyBar()).not.toBeInTheDocument();
    const profiling = screen.getByRole('group', { name: 'Profiling' });
    expect(within(profiling).getByRole('switch')).toBeChecked();
    expect(within(profiling).getByRole('spinbutton')).toHaveValue('77');
  });

  it('adds no history entry and refreshes agents when Agents is open as an apply goes through', async () => {
    const router = renderAgentsPage('/agents?scope=prod-billing');
    expect(await screen.findByText('4 applied')).toBeInTheDocument();
    await toggleRecording();
    fireEvent.click(screen.getByRole('tab', { name: /^Agents/ }));
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing&tab=agents'));

    fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));
    expect(await screen.findByText('revision 15')).toBeInTheDocument();
    expect(await screen.findByText('4 pending')).toBeInTheDocument();
    expect(router.state.location.search).toBe('?scope=prod-billing&tab=agents');

    void router.navigate(-1);
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing'));
  });

  it('adds no history entry when Agents is opened while an apply is on its way', async () => {
    const release = holdWrites('put');
    const router = renderAgentsPage('/agents?scope=prod-billing');
    expect(await screen.findByText('4 applied')).toBeInTheDocument();
    await toggleRecording();
    fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));
    fireEvent.click(screen.getByRole('tab', { name: /^Agents/ }));
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing&tab=agents'));

    release();
    expect(await screen.findByText('revision 15')).toBeInTheDocument();
    expect(await screen.findByText('4 pending')).toBeInTheDocument();
    void router.navigate(-1);
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing'));
  });

  it('adds no history entry when Agents is selected right before an apply answers', async () => {
    const release = holdWrites('put');
    const router = renderAgentsPage('/agents?scope=prod-billing');
    await toggleRecording();
    fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));

    // Router state switches to the Agents tab before React commits that render.
    void router.navigate('/agents?scope=prod-billing&tab=agents');
    release();
    expect(await screen.findByText('revision 15')).toBeInTheDocument();
    expect(router.state.location.search).toBe('?scope=prod-billing&tab=agents');

    void router.navigate(-1);
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing'));
  });

  it('adds no history entry when Agents is open as a delete goes through', async () => {
    const own = '?scope=prod-orders%2Forder-processing';
    const router = renderAgentsPage(`/agents${own}`);
    await screen.findByRole('button', { name: 'Use inherited config' });
    fireEvent.click(screen.getByRole('tab', { name: /^Agents/ }));
    await waitFor(() => expect(router.state.location.search).toBe(`${own}&tab=agents`));

    fireEvent.click(screen.getByRole('button', { name: 'Use inherited config' }));
    fireEvent.click(await screen.findByRole('button', { name: 'Delete own config' }));
    expect(await screen.findByText(/This scope has no config of its own/)).toBeInTheDocument();

    void router.navigate(-1);
    await waitFor(() => expect(router.state.location.search).toBe(own));
  });

  it('opens the Agents tab after an apply when mounted under a basename', async () => {
    const router = renderAgentsPage('/ui/agents?scope=prod-billing', NO_POLL_MS, { basename: '/ui' });
    await toggleRecording();
    fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));

    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing&tab=agents'));
    expect(router.state.location.pathname).toBe('/ui/agents');
  });

  it('says that the config changed when the scope it inherits from was saved', async () => {
    renderAgentsPage('/agents?scope=prod-billing');
    await screen.findByRole('tab', { name: 'Agents (4)' });
    await toggleRecording();

    // Someone else saves Default, which prod-billing inherits, at revision 10.
    const theirs = await fetchAgentConfig('default');
    await saveAgentConfig('default', {
      expected_revision: theirs.revision,
      settings: { ...theirs.settings, min_duration_ms: 77 },
    });

    fireEvent.click(screen.getByRole('button', { name: 'Apply to 4 agents' }));
    const dialog = await findDialog('The config changed');
    expect(dialog).toHaveTextContent('your changes were not applied');
    expect(dialog).toHaveTextContent('The config that prod-billing uses changed after you opened it');

    fireEvent.click(within(dialog).getByRole('button', { name: 'Reload' }));
    expect(await screen.findByText('revision 15')).toBeInTheDocument();
    expect(within(screen.getByRole('group', { name: 'Profiling' })).getByRole('spinbutton')).toHaveValue('77');
  });

  it('reports a save that fails for another reason and keeps the edits', async () => {
    server.use(http.put('/api/v1/agent-config/scopes/:scope', () => new HttpResponse(null, { status: 503 })));
    renderAgentsPage('/agents?scope=prod-billing');
    await toggleRecording();
    fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));

    expect(await screen.findByText(/^Could not apply the changes: 503/)).toBeInTheDocument();
    expect(applyBar()).toBeInTheDocument();
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });
});

describe('leaving with unsaved changes', () => {
  const leaveDialog = (): Promise<HTMLElement> => findDialog('Discard unsaved changes?');

  it('asks before opening another scope, and stays on "Keep editing"', async () => {
    const router = renderAgentsPage('/agents?scope=prod-billing');
    await toggleRecording();

    fireEvent.click(option(await openScopeList(), 'billing-core'));
    fireEvent.click(within(await leaveDialog()).getByRole('button', { name: 'Keep editing' }));

    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(router.state.location.search).toBe('?scope=prod-billing');
    expect(applyBar()).toBeInTheDocument();
  });

  it('opens the other scope and drops the edits on "Discard changes"', async () => {
    const router = renderAgentsPage('/agents?scope=prod-billing');
    await toggleRecording();

    fireEvent.click(option(await openScopeList(), 'billing-core'));
    fireEvent.click(within(await leaveDialog()).getByRole('button', { name: 'Discard changes' }));

    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing%2Fbilling-core'));
    expect(applyBar()).not.toBeInTheDocument();
    expect(within(await screen.findByRole('group', { name: 'Profiling' })).getByRole('switch')).toBeChecked();

    // The dropped edits do not come back with the scope they were made in.
    fireEvent.click(option(await openScopeList(), 'prod-billing'));
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing'));
    expect(within(await screen.findByRole('group', { name: 'Profiling' })).getByRole('switch')).toBeChecked();
    expect(applyBar()).not.toBeInTheDocument();
  });

  it('asks before opening another scope when an edit undoes an apply on its way', async () => {
    const release = holdWrites('put');
    const router = renderAgentsPage('/agents?scope=prod-billing');
    await toggleRecording();
    fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));
    await toggleRecording();
    expect(within(screen.getByRole('group', { name: 'Profiling' })).getByRole('switch')).toBeChecked();

    fireEvent.click(option(await openScopeList(), 'billing-core'));
    fireEvent.click(within(await leaveDialog()).getByRole('button', { name: 'Keep editing' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(router.state.location.search).toBe('?scope=prod-billing');
    release();
  });

  it('keeps the question about leaving open and refreshes agents when an apply goes through meanwhile', async () => {
    const release = holdWrites('put');
    const router = renderAgentsPage('/agents?scope=prod-billing');
    expect(await screen.findByText('4 applied')).toBeInTheDocument();
    await toggleRecording();
    fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));
    await toggleRecording();
    fireEvent.click(option(await openScopeList(), 'billing-core'));
    const dialog = await leaveDialog();

    release();
    expect(await screen.findByText('revision 15')).toBeInTheDocument();
    expect(await screen.findByText('4 pending')).toBeInTheDocument();
    expect(router.state.location.search).toBe('?scope=prod-billing');

    fireEvent.click(within(dialog).getByRole('button', { name: 'Discard changes' }));
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing%2Fbilling-core'));
  });

  it('keeps a blocked navigation intact when an apply answers before the leave dialog renders', async () => {
    const release = holdWrites('put');
    const router = renderAgentsPage('/agents?scope=prod-billing');
    await toggleRecording();
    fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));
    await toggleRecording();

    // The router blocks the move before React commits the blocked state.
    void router.navigate('/agents?scope=prod-billing%2Fbilling-core');
    release();

    const dialog = await leaveDialog();
    expect(await screen.findByText('revision 15')).toBeInTheDocument();
    expect(router.state.location.search).toBe('?scope=prod-billing');

    fireEvent.click(within(dialog).getByRole('button', { name: 'Discard changes' }));
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing%2Fbilling-core'));
  });

  it('keeps the pending destination and switches to neutral wording when a delete clears edits while the leave dialog is open', async () => {
    const release = holdWrites('delete');
    const router = renderAgentsPage('/agents?scope=prod-orders%2Forder-processing');
    await toggleRecording();
    fireEvent.click(await screen.findByRole('button', { name: 'Use inherited config' }));
    fireEvent.click(await screen.findByRole('button', { name: 'Delete own config' }));
    fireEvent.click(option(await openScopeList(), 'prod-billing'));
    await leaveDialog();

    release();
    expect(await screen.findByText(/This scope has no config of its own/)).toBeInTheDocument();
    expect(router.state.location.search).toBe('?scope=prod-orders%2Forder-processing');

    const neutral = await findDialog('Leave this page?');
    expect(neutral).toHaveTextContent(
      'Your changes to prod-orders / order-processing were saved or cleared. Leaving discards nothing.',
    );
    expect(within(neutral).getByRole('button', { name: 'Stay' })).toBeInTheDocument();
    fireEvent.click(within(neutral).getByRole('button', { name: 'Leave' }));
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing'));
  });

  it('switches the leave dialog to neutral wording when an apply saves the last edit', async () => {
    const release = holdWrites('put');
    const router = renderAgentsPage('/agents?scope=prod-billing');
    expect(await screen.findByText('4 applied')).toBeInTheDocument();
    await toggleRecording();
    fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));
    fireEvent.click(option(await openScopeList(), 'billing-core'));
    await leaveDialog();

    release();
    expect(await screen.findByText('revision 15')).toBeInTheDocument();
    expect(await screen.findByText('4 pending')).toBeInTheDocument();

    const neutral = await findDialog('Leave this page?');
    expect(neutral).toHaveTextContent('Your changes to prod-billing were saved or cleared. Leaving discards nothing.');
    fireEvent.click(within(neutral).getByRole('button', { name: 'Stay' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(router.state.location.search).toBe('?scope=prod-billing');
  });

  it('stays on Calls when a delete finishes after the user leaves the page', async () => {
    const release = holdWrites('delete');
    let answered = false;
    server.events.on('response:mocked', ({ request }) => {
      if (request.method === 'DELETE') answered = true;
    });
    const router = createMemoryRouter(
      [
        {
          path: '*',
          element: (
            <Routes>
              <Route path="/agents" element={<AgentsPage pollIntervalMs={NO_POLL_MS} />} />
              <Route path="/calls" element={<div>Calls screen</div>} />
            </Routes>
          ),
        },
      ],
      { initialEntries: ['/agents?scope=prod-orders%2Forder-processing'] },
    );
    render(
      <ConfigProvider theme={{ token: { motion: false } }}>
        <AntdApp>
          <RouterProvider router={router} />
        </AntdApp>
      </ConfigProvider>,
    );
    fireEvent.click(await screen.findByRole('button', { name: 'Use inherited config' }));
    fireEvent.click(await screen.findByRole('button', { name: 'Delete own config' }));

    void router.navigate('/calls');
    expect(await screen.findByText('Calls screen')).toBeInTheDocument();
    release();
    await waitFor(() => expect(answered).toBe(true));
    await act(() => new Promise((resolve) => setTimeout(resolve, 0)));

    expect(router.state.location.pathname).toBe('/calls');
    expect(router.state.location.search).toBe('');
    expect(screen.getByText('Calls screen')).toBeInTheDocument();
  });

  it('stays on Calls after Back and "Discard changes" while an apply is on its way', async () => {
    const release = holdWrites('put');
    let answered = false;
    server.events.on('response:mocked', ({ request }) => {
      if (request.method === 'PUT') answered = true;
    });
    window.history.replaceState(null, '', '/calls');
    const router = createBrowserRouter([
      {
        path: '*',
        element: (
          <Routes>
            <Route path="/agents" element={<AgentsPage pollIntervalMs={NO_POLL_MS} />} />
            <Route path="/calls" element={<div>Calls screen</div>} />
          </Routes>
        ),
      },
    ]);
    try {
      render(
        <ConfigProvider theme={{ token: { motion: false } }}>
          <AntdApp>
            <RouterProvider router={router} />
          </AntdApp>
        </ConfigProvider>,
      );
      expect(await screen.findByText('Calls screen')).toBeInTheDocument();
      await act(async () => {
        await router.navigate('/agents?scope=prod-billing');
      });
      await toggleRecording();
      fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));

      void router.navigate(-1);
      fireEvent.click(within(await leaveDialog()).getByRole('button', { name: 'Discard changes' }));
      expect(await screen.findByText('Calls screen')).toBeInTheDocument();

      release();
      await waitFor(() => expect(answered).toBe(true));
      await act(() => new Promise((resolve) => setTimeout(resolve, 0)));

      expect(router.state.location.pathname).toBe('/calls');
      expect(router.state.location.search).toBe('');
      expect(window.location.pathname).toBe('/calls');
    } finally {
      router.dispose();
      window.history.replaceState(null, '', '/');
    }
  });

  it('asks before leaving for another screen', async () => {
    const router = renderAgentsPage('/agents?scope=prod-billing');
    await toggleRecording();

    void router.navigate('/calls');
    const dialog = await leaveDialog();
    expect(screen.queryByText('Calls screen')).not.toBeInTheDocument();

    fireEvent.click(within(dialog).getByRole('button', { name: 'Discard changes' }));
    expect(await screen.findByText('Calls screen')).toBeInTheDocument();
  });

  it('asks before Back leaves for another screen, and stays on "Keep editing"', async () => {
    const router = renderAgentsPage('/agents?scope=prod-billing', NO_POLL_MS, { before: ['/calls'] });
    await toggleRecording();

    void router.navigate(-1);
    fireEvent.click(within(await leaveDialog()).getByRole('button', { name: 'Keep editing' }));

    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(router.state.location.search).toBe('?scope=prod-billing');
    expect(screen.queryByText('Calls screen')).not.toBeInTheDocument();
    expect(applyBar()).toBeInTheDocument();
  });

  it('asks before Back or Forward opens another scope', async () => {
    const router = renderAgentsPage('/agents?scope=prod-billing', NO_POLL_MS, {
      before: ['/agents?scope=prod-orders'],
      after: ['/agents?scope=prod-billing%2Fbilling-core'],
    });
    await toggleRecording();

    void router.navigate(-1);
    fireEvent.click(within(await leaveDialog()).getByRole('button', { name: 'Keep editing' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(router.state.location.search).toBe('?scope=prod-billing');

    void router.navigate(1);
    fireEvent.click(within(await leaveDialog()).getByRole('button', { name: 'Discard changes' }));
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing%2Fbilling-core'));
    expect(applyBar()).not.toBeInTheDocument();
  });

  it('goes Back to another tab of the scope without asking and keeps the edits', async () => {
    const router = renderAgentsPage('/agents?scope=prod-billing', NO_POLL_MS, {
      before: ['/agents?scope=prod-billing&tab=agents'],
    });
    await toggleRecording();

    void router.navigate(-1);
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing&tab=agents'));
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    expect(applyBar()).toBeInTheDocument();
  });

  it('switches tabs without asking and keeps the edits', async () => {
    const router = renderAgentsPage('/agents?scope=prod-billing');
    await toggleRecording();

    fireEvent.click(screen.getByRole('tab', { name: /^Agents/ }));
    await waitFor(() => expect(router.state.location.search).toBe('?scope=prod-billing&tab=agents'));
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    expect(applyBar()).toBeInTheDocument();

    fireEvent.click(screen.getByRole('tab', { name: 'Settings' }));
    expect(within(await screen.findByRole('group', { name: 'Profiling' })).getByRole('switch')).not.toBeChecked();
  });

  it('leaves without asking when nothing changed', async () => {
    const router = renderAgentsPage('/agents?scope=prod-billing');
    await screen.findByRole('group', { name: 'Profiling' });
    void router.navigate('/calls');
    expect(await screen.findByText('Calls screen')).toBeInTheDocument();
  });

  it('asks the browser to confirm closing the tab only while there are edits', async () => {
    renderAgentsPage('/agents?scope=prod-billing');
    await screen.findByRole('group', { name: 'Profiling' });
    const closeTab = (): boolean => {
      const event = new Event('beforeunload', { cancelable: true });
      window.dispatchEvent(event);
      return event.defaultPrevented;
    };

    expect(closeTab()).toBe(false);
    await toggleRecording();
    expect(closeTab()).toBe(true);
    fireEvent.click(screen.getByRole('button', { name: 'Discard' }));
    expect(closeTab()).toBe(false);
  });
});

describe('Raw config tab', () => {
  const SCOPE = 'prod-billing';
  const HAND_XML = '<profiler-configuration>\n    <!-- written by hand -->\n</profiler-configuration>';

  const xmlArea = (): Promise<HTMLElement> => screen.findByRole('textbox', { name: 'Raw config XML' });

  /** What the server renders from the settings in effect for the scope. */
  async function generatedXml(change: Partial<AgentConfigSettings> = {}): Promise<string> {
    const { settings } = await fetchAgentConfig(SCOPE);
    return renderAgentConfig({ ...settings, ...change });
  }

  async function openTab(name: string | RegExp): Promise<void> {
    fireEvent.click(screen.getByRole('tab', { name }));
    await waitFor(() => expect(screen.getByRole('tab', { name })).toHaveAttribute('aria-selected', 'true'));
  }

  it('shows the XML that the server renders from the settings', async () => {
    const expected = await generatedXml();
    renderAgentsPage(`/agents?scope=${SCOPE}&tab=raw`);

    await waitFor(async () => expect(await xmlArea()).toHaveValue(expected));
    expect(screen.getByText('Generated from Settings')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Discard raw edits' })).not.toBeInTheDocument();
    expect(applyBar()).not.toBeInTheDocument();
  });

  it('keeps the field read-only until the generated XML arrives', async () => {
    const expected = await generatedXml();
    let release = (): void => {};
    const released = new Promise<void>((resolve) => {
      release = resolve;
    });
    server.use(
      http.post('/api/v1/agent-config/render', async () => {
        await released;
      }),
    );
    renderAgentsPage(`/agents?scope=${SCOPE}&tab=raw`);

    // A keystroke here would save the partial text as the override.
    const area = await xmlArea();
    expect(area).toHaveAttribute('readonly');
    expect(area).toHaveValue('');

    release();
    await waitFor(() => expect(area).toHaveValue(expected));
    expect(area).not.toHaveAttribute('readonly');
  });

  it('renders the unsaved settings, not only the saved ones', async () => {
    const expected = await generatedXml({ enabled: false });
    renderAgentsPage(`/agents?scope=${SCOPE}`);
    await toggleRecording();

    await openTab('Raw config');
    await waitFor(async () => expect(await xmlArea()).toHaveValue(expected));
    expect(expected).toContain('name="profiler.enabled" value="false"');
  });

  it('reports a render that fails and renders again on Retry', async () => {
    const expected = await generatedXml();
    server.use(
      http.post('/api/v1/agent-config/render', () => new HttpResponse(null, { status: 503 }), { once: true }),
    );
    renderAgentsPage(`/agents?scope=${SCOPE}&tab=raw`);

    expect(await screen.findByText('Could not generate the XML')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    await waitFor(async () => expect(await xmlArea()).toHaveValue(expected));
    expect(screen.queryByText('Could not generate the XML')).not.toBeInTheDocument();
  });

  it('makes a hand edit the override, says so on Settings, and saves it as raw_xml', async () => {
    const writes = recordWrites();
    const generated = await generatedXml();
    renderAgentsPage(`/agents?scope=${SCOPE}&tab=raw`);
    await waitFor(async () => expect(await xmlArea()).toHaveValue(generated));
    await screen.findByRole('tab', { name: 'Agents (4)' });

    fireEvent.change(await xmlArea(), { target: { value: HAND_XML } });
    expect(screen.getByText('Edited by hand')).toBeInTheDocument();
    expect(await xmlArea()).toHaveValue(HAND_XML);
    expect(applyBar()).toBeInTheDocument();

    await openTab('Settings');
    expect(
      await screen.findByText('The raw config was edited by hand and overrides these settings.'),
    ).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Apply to 4 agents' }));
    await waitFor(() => expect(writes).toHaveLength(1));
    expect(writes[0]).toMatchObject({ method: 'PUT', body: { expected_revision: 10, raw_xml: HAND_XML } });

    // The saved override comes back from the server and still reads as a hand edit.
    await waitFor(() => expect(applyBar()).not.toBeInTheDocument());
    await openTab('Raw config');
    expect(await xmlArea()).toHaveValue(HAND_XML);
    expect(screen.getByText('Edited by hand')).toBeInTheDocument();
    expect((await fetchAgentConfig(SCOPE)).raw_xml).toBe(HAND_XML);
  });

  it('returns to the generated XML when the unsaved hand edit is discarded', async () => {
    const generated = await generatedXml();
    renderAgentsPage(`/agents?scope=${SCOPE}&tab=raw`);
    await waitFor(async () => expect(await xmlArea()).toHaveValue(generated));

    fireEvent.change(await xmlArea(), { target: { value: HAND_XML } });
    fireEvent.click(screen.getByRole('button', { name: 'Discard raw edits' }));

    await waitFor(async () => expect(await xmlArea()).toHaveValue(generated));
    expect(screen.getByText('Generated from Settings')).toBeInTheDocument();
    // Nothing was saved, so nothing is left to apply.
    expect(applyBar()).not.toBeInTheDocument();
  });

  it('discards a saved override from the Settings banner and saves raw_xml as null', async () => {
    const saved = await fetchAgentConfig(SCOPE);
    await saveAgentConfig(SCOPE, { expected_revision: saved.revision, settings: saved.settings, raw_xml: HAND_XML });
    const generated = await generatedXml();
    const writes = recordWrites();

    renderAgentsPage(`/agents?scope=${SCOPE}`);
    const banner = await screen.findByText('The raw config was edited by hand and overrides these settings.');
    expect(applyBar()).not.toBeInTheDocument();

    const alert = banner.closest('[role="alert"]');
    if (!(alert instanceof HTMLElement)) throw new Error('the banner is not an alert');
    fireEvent.click(within(alert).getByRole('button', { name: 'Discard raw edits' }));
    expect(screen.queryByText('The raw config was edited by hand and overrides these settings.')).toBeNull();
    expect(applyBar()).toBeInTheDocument();

    await openTab('Raw config');
    await waitFor(async () => expect(await xmlArea()).toHaveValue(generated));

    fireEvent.click(screen.getByRole('button', { name: /^Apply/ }));
    await waitFor(() => expect(writes).toHaveLength(1));
    expect(writes[0]).toMatchObject({ method: 'PUT', body: { raw_xml: null } });
    await waitFor(async () => expect((await fetchAgentConfig(SCOPE)).raw_xml).toBeNull());
  });

  it('asks for no render while the XML is hand-edited', async () => {
    const saved = await fetchAgentConfig(SCOPE);
    await saveAgentConfig(SCOPE, { expected_revision: saved.revision, settings: saved.settings, raw_xml: HAND_XML });
    let renders = 0;
    server.events.on('request:start', ({ request }) => {
      if (new URL(request.url).pathname.endsWith('/render')) renders += 1;
    });

    renderAgentsPage(`/agents?scope=${SCOPE}&tab=raw`);
    expect(await xmlArea()).toHaveValue(HAND_XML);
    await new Promise((resolve) => setTimeout(resolve, POLL_MS * 5));
    expect(renders).toBe(0);
  });
});
