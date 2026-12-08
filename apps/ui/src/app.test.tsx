import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { App as AntdApp } from 'antd';
import { HttpResponse, http } from 'msw';
import { RouterProvider, createMemoryRouter } from 'react-router';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';

import { ConfigProvider } from './api/use-config';
import { APP_ROUTES, App } from './app';
import { server } from './mocks/node';
import { darkPalette, lightPalette } from './theme/profiler-theme';
import { syncThemeMode } from './ui/theme-mode';

// The route table under the app's own providers.

beforeAll(() => server.listen({ onUnhandledFrame: 'error' }));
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

describe('the route table', () => {
  it('sends the base path to Calls', async () => {
    const router = renderApp('/');
    await waitFor(() => expect(router.state.location.pathname).toBe('/calls'));
    expect(screen.getByRole('link', { name: 'Calls' })).toHaveAttribute('aria-current', 'page');
  });

  it('renders the shell around Pods Info', () => {
    renderApp('/pods');
    expect(screen.getByRole('banner')).toHaveTextContent('Pods Info');
    expect(screen.getByRole('link', { name: 'Pods Info' })).toHaveAttribute('aria-current', 'page');
  });

  it('renders nothing for an unknown path', () => {
    renderApp('/nowhere');
    expect(screen.queryByRole('banner')).not.toBeInTheDocument();
    expect(document.body.textContent).toBe('');
  });

  it('asks for /config once and gives its answer to Pods Info', async () => {
    let requests = 0;
    server.events.on('request:start', ({ request }) => {
      if (new URL(request.url).pathname === '/api/v1/config') requests += 1;
    });
    const to = Date.now();
    renderApp(`/pods?from=${to - 15 * 60 * 1000}&to=${to}&duration_min_ms=0`);

    await screen.findAllByRole('link', { name: 'Thread dumps' }, { timeout: 5000 });
    expect(screen.getAllByRole('link', { name: 'Top dumps' }).length).toBeGreaterThan(0);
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
