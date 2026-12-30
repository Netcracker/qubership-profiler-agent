import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { App as AntdApp } from 'antd';
import { HttpResponse, http } from 'msw';
import { RouterProvider, createMemoryRouter } from 'react-router';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

import { ConfigProvider } from './api/use-config';
import { APP_ROUTES, App } from './app';
import { resetAgentConfigMock } from './mocks/agent-config';
import { server } from './mocks/node';
import { darkPalette, lightPalette } from './theme/profiler-theme';
import { syncThemeMode } from './ui/theme-mode';

// The route table under the app's own providers: /agents exists only when
// /config reports the agent-configuration feature.

beforeAll(() => server.listen({ onUnhandledFrame: 'error' }));
beforeEach(() => resetAgentConfigMock());
afterEach(() => {
  cleanup();
  server.resetHandlers();
  server.events.removeAllListeners();
  localStorage.clear();
  syncThemeMode(); // the theme store is a module singleton; return it to the default
  vi.unstubAllEnvs();
  window.history.pushState({}, '', '/');
});
afterAll(() => server.close());

function renderApp(path: string) {
  const router = createMemoryRouter(APP_ROUTES, { initialEntries: [path] });
  render(
    <AntdApp>
      <ConfigProvider>
        <RouterProvider router={router} />
      </ConfigProvider>
    </AntdApp>,
  );
  return router;
}

describe('the /agents route', () => {
  it('renders the agent-configuration page when /config reports the feature', async () => {
    renderApp('/agents?scope=prod-billing');
    expect(await screen.findByRole('button', { name: /^Scope/ })).toHaveTextContent('prod-billing');
    expect(screen.getByRole('banner')).toHaveTextContent('Agent configuration');
    expect(screen.getByRole('link', { name: 'Agents' })).toHaveAttribute('aria-current', 'page');
  });

  it.each([
    ['a backend that predates the flag', { dumps_collector_url: '' }],
    ['the flag turned off', { dumps_collector_url: '', features: { agent_config: false } }],
  ])('is absent with %s', async (_, config) => {
    server.use(http.get('/api/v1/config', () => HttpResponse.json(config)));
    renderApp('/agents');
    // While /config loads, the path shows the shell around the running check.
    expect(screen.getByRole('banner')).toBeInTheDocument();

    // Then no route matches, so not even the shell renders, as for any unknown path.
    await waitFor(() => expect(screen.queryByRole('banner')).not.toBeInTheDocument());
    expect(screen.queryByRole('button', { name: /^Scope/ })).not.toBeInTheDocument();
    expect(document.body.textContent).toBe('');
  });

  it('reports a failed /config check and opens the page once a retry gets through', async () => {
    let down = true;
    server.use(
      http.get('/api/v1/config', () => (down ? new HttpResponse(null, { status: 503 }) : undefined)),
    );
    renderApp('/agents?scope=prod-billing');

    expect(await screen.findByText('Could not check whether agent configuration is available.')).toBeInTheDocument();
    down = false;
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    expect(await screen.findByRole('button', { name: /^Scope/ })).toHaveTextContent('prod-billing');
  });

  it('asks for /config once, for the routes, the rail, and Pods Info', async () => {
    let requests = 0;
    server.events.on('request:start', ({ request }) => {
      if (new URL(request.url).pathname === '/api/v1/config') requests += 1;
    });
    const to = Date.now();
    renderApp(`/pods?from=${to - 15 * 60 * 1000}&to=${to}&duration_min_ms=0`);

    await screen.findAllByRole('link', { name: 'Thread dumps' }, { timeout: 5000 });
    expect(screen.getAllByRole('link', { name: 'Top dumps' }).length).toBeGreaterThan(0);
    expect(screen.getByRole('link', { name: 'Agents' })).toBeInTheDocument();
    // Give a second, unshared request the time to show up.
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(requests).toBe(1);
  });

  it('asks for /config again when Pods Info opens after a failed request', async () => {
    let requests = 0;
    server.events.on('request:start', ({ request }) => {
      if (new URL(request.url).pathname === '/api/v1/config') requests += 1;
    });
    server.use(http.get('/api/v1/config', () => new HttpResponse(null, { status: 503 }), { once: true }));
    const to = Date.now();
    const search = `?from=${to - 15 * 60 * 1000}&to=${to}&duration_min_ms=0`;
    const router = renderApp(`/calls${search}`);
    await waitFor(() => expect(requests).toBe(1));

    await act(() => router.navigate(`/pods${search}`));
    await screen.findAllByRole('link', { name: 'Thread dumps' }, { timeout: 5000 });
    expect(requests).toBe(2);
  });
});

describe('App', () => {
  it('routes the browser URL through the shell', async () => {
    window.history.pushState({}, '', '/');
    render(<App />);
    await waitFor(() => expect(window.location.pathname).toBe('/calls'));
    expect(screen.getByRole('link', { name: 'Calls' })).toHaveAttribute('aria-current', 'page');
  });

  it('hands the chosen theme to the antd components of the active route', async () => {
    window.history.pushState({}, '', '/');
    render(<App />);
    // The Calls page renders the time range control, so it reads the tokens a route sees.
    const control = await screen.findByRole('button', { name: 'Time range' }, { timeout: 5000 });
    const ground = (): string => getComputedStyle(control).getPropertyValue('--ant-color-bg-layout');
    expect(ground()).toBe(lightPalette.ground);

    fireEvent.click(screen.getByRole('radio', { name: 'Dark' }));
    await waitFor(() => expect(ground()).toBe(darkPalette.ground));
  });

  it('shares one /config answer across visits to Pods Info', async () => {
    let requests = 0;
    server.events.on('request:start', ({ request }) => {
      if (new URL(request.url).pathname === '/api/v1/config') requests += 1;
    });
    const to = Date.now();
    window.history.pushState({}, '', `/pods?from=${to - 15 * 60 * 1000}&to=${to}&duration_min_ms=0`);
    // The router is created once per module load, so a fresh copy starts at this URL.
    vi.resetModules();
    const { App: FreshApp } = await import('./app');
    render(<FreshApp />);
    await screen.findAllByRole('link', { name: 'Thread dumps' }, { timeout: 5000 });

    fireEvent.click(screen.getByRole('link', { name: 'Calls' }));
    await waitFor(() => expect(window.location.pathname).toBe('/calls'));
    fireEvent.click(screen.getByRole('link', { name: 'Pods Info' }));
    await waitFor(() => expect(window.location.pathname).toBe('/pods'));
    await screen.findAllByRole('link', { name: 'Thread dumps' }, { timeout: 5000 });
    expect(requests).toBe(1);
  });

  it('mounts the routes under a non-root build base', async () => {
    // The router is created once per module load, so a fresh copy reads the stubbed base.
    vi.stubEnv('BASE_URL', '/ui/');
    vi.resetModules();
    const { App: AppUnderBase } = await import('./app');
    window.history.pushState({}, '', '/ui/');
    render(<AppUnderBase />);
    await waitFor(() => expect(window.location.pathname).toBe('/ui/calls'));
    // The rail keeps each screen's query string, so match the path only.
    expect(screen.getByRole('link', { name: 'Pods Info' })).toHaveAttribute(
      'href',
      expect.stringMatching(/^\/ui\/pods(\?|$)/),
    );
  });
});
