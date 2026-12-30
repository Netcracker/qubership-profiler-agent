import { Alert, Button, Layout, Modal, Popconfirm, Skeleton, Tabs } from 'antd';
import { useContext, useEffect, useMemo, useRef } from 'react';
import { UNSAFE_DataRouterContext, matchPath, useSearchParams } from 'react-router';
import type { DataRouter } from 'react-router';

import { AgentsTable } from '../agents/agents-table';
import { ApplyBar } from '../agents/apply-bar';
import { RawConfig } from '../agents/raw-config';
import { fetchAgentConfigAgents, fetchAgentConfigScopes } from '../agents/api';
import {
  STATUS_LABELS,
  countAgentsOwnedBy,
  countByStatus,
  inheritedOwner,
  scopeLabel,
  worstStatus,
} from '../agents/scope';
import { ScopePicker } from '../agents/scope-picker';
import { SettingsCards } from '../agents/settings-cards';
import { StatusDot } from '../agents/status-dot';
import { AGENT_STATUSES, DEFAULT_SCOPE } from '../agents/types';
import type { AgentConfigScopeId } from '../agents/types';
import { useConfigEditor } from '../agents/use-config-editor';
import { useLoadable } from '../agents/use-loadable';
import { useUnsavedGuard } from '../agents/use-unsaved-guard';
import { useConfig, useRetryConfig } from '../api/use-config';
import { AGENTS_PATH } from '../shell/nav-rail';
import { agentsSearchToParams, parseAgentsSearch } from '../url/search-params';
import type { AgentsTab } from '../url/search-params';
import styles from './agents-page.module.css';

/** How long after an answer the page asks again while an agent is pending. */
export const AGENT_POLL_INTERVAL_MS = 2000;

function scopeKindText(scope: AgentConfigScopeId): string {
  if (scope === DEFAULT_SCOPE) return 'Applies to every agent without a more specific config';
  return scope.includes('/') ? 'Service' : 'Namespace';
}

function stripBasename(pathname: string, basename: string): string | null {
  if (basename === '/' || basename === '') return pathname;
  const prefix = basename.endsWith('/') ? basename.slice(0, -1) : basename;
  if (!pathname.toLowerCase().startsWith(prefix.toLowerCase())) return null;
  const nextChar = pathname.charAt(prefix.length);
  if (nextChar !== '' && nextChar !== '/') return null;
  return pathname.slice(prefix.length) || '/';
}

/**
 * Whether the router is still idle on this scope's non-Agents tab with no
 * navigation blocked or proceeding. Reads live router state rather than a
 * render ref so a write that settles before React commits a router transition
 * neither cancels a pending navigation nor pushes a duplicate Agents URL.
 */
function shouldOpenAgentsTab(router: DataRouter | undefined, scope: AgentConfigScopeId): boolean {
  if (router === undefined) return false;
  const { location, blockers, navigation } = router.state;
  if (navigation.state !== 'idle') return false;
  for (const blocker of blockers.values()) {
    if (blocker.state !== 'unblocked') return false;
  }
  const pathname = stripBasename(location.pathname, router.basename ?? '/');
  if (pathname === null || matchPath(AGENTS_PATH, pathname) === null) return false;
  const live = parseAgentsSearch(new URLSearchParams(location.search));
  return live.scope === scope && live.tab !== 'agents';
}

function LoadError({ what, message, onRetry }: { what: string; message: string; onRetry: () => void }) {
  return (
    <Alert
      type="error"
      showIcon
      title={`Could not load ${what}`}
      description={message}
      action={<Button onClick={onRetry}>Retry</Button>}
    />
  );
}

/**
 * What the Agents path shows until /config says whether the deployment has
 * agent configuration: nothing while the request runs, and an error with a
 * retry once it fails. Mounting it retries a failed request once, as any
 * screen that reads /config does.
 */
export function AgentsFeatureCheck() {
  const config = useConfig();
  const retry = useRetryConfig();
  if (config.kind !== 'error') return null;
  return (
    <Layout.Content className={styles.page}>
      <div className={styles.column}>
        <Alert
          type="error"
          showIcon
          title="Could not check whether agent configuration is available."
          action={<Button onClick={retry}>Retry</Button>}
        />
      </div>
    </Layout.Content>
  );
}

/**
 * Agent configuration: pick a scope, then see its config and the agents that
 * run it. The scope and the tab live in the URL. The page exists only when
 * /config reports the feature (see AppRoutes), and the API behind it is a
 * draft that only the mock implements (agents/types.ts).
 */
export function AgentsPage({ pollIntervalMs = AGENT_POLL_INTERVAL_MS }: { pollIntervalMs?: number }) {
  const [searchParams, setSearchParams] = useSearchParams();
  const search = useMemo(() => parseAgentsSearch(searchParams), [searchParams]);
  const { scope, tab } = search;

  const scopes = useLoadable('scopes', fetchAgentConfigScopes);
  const editor = useConfigEditor(scope);
  const config = editor.config;
  const agents = useLoadable(`agents:${scope}`, (signal) => fetchAgentConfigAgents(scope, signal));

  // The rows of the last answer that came through. A failed poll keeps them, so
  // a rollout stays pending until an answer confirms it.
  const agentRows = agents.latest?.agents ?? null;
  const counts = useMemo(() => countByStatus(agentRows ?? []), [agentRows]);

  // Poll only while an agent is pending. Each answer, data or error, is a new
  // `agents.state`, which arms the next request, so a slow answer is never cut
  // off by the next one. The scope tree is asked again too: its dots show the
  // same statuses.
  const pending = counts.pending > 0;
  const refetchAgents = agents.refetch;
  const refetchScopes = scopes.refetch;
  useEffect(() => {
    if (!pending) return;
    const timer = setTimeout(() => {
      refetchAgents();
      refetchScopes();
    }, pollIntervalMs);
    return () => clearTimeout(timer);
  }, [pending, agents.state, pollIntervalMs, refetchAgents, refetchScopes]);

  // The last poll may read the scope tree just before the last agent reports
  // and the agents just after. Once the rollout settles, read the tree once more
  // so that its dots do not stay pending.
  const wasPending = useRef(false);
  useEffect(() => {
    if (wasPending.current && !pending) refetchScopes();
    wasPending.current = pending;
  }, [pending, refetchScopes]);

  const openScope = (next: AgentConfigScopeId): void => setSearchParams(agentsSearchToParams({ scope: next, tab }));
  const openTab = (next: AgentsTab): void => setSearchParams(agentsSearchToParams({ scope, tab: next }));

  const loaded = config.kind === 'ready' ? config.data : null;
  const hasOwnConfig = loaded !== null && loaded.owner === loaded.scope;
  const scopeRows = scopes.latest?.scopes ?? null;
  // Without the scope list every ancestor looks config-less, which would name
  // Default even under a namespace with its own config. So the way back to the
  // inherited config waits for the list.
  const fallback = scopeRows === null ? null : inheritedOwner(scopeRows, scope);
  // Only the agents that get the new revision are counted: not the ones that
  // cannot pull config, and not the ones below a scope with its own config.
  const managedAgents =
    agentRows === null || scopeRows === null ? null : countAgentsOwnedBy(scopeRows, agentRows, scope);

  const dataRouter = useContext(UNSAFE_DataRouterContext);
  const guard = useUnsavedGuard(editor.dirty);

  // A save or a delete hands the agents a new revision: refresh them and the
  // scope tree, and open the Agents tab only when the live router is still on
  // this scope's Settings or Raw tab with no navigation blocked or in flight.
  const showRollout = (): void => {
    refetchAgents();
    refetchScopes();
    if (shouldOpenAgentsTab(dataRouter?.router, scope)) openTab('agents');
  };
  const apply = async (): Promise<void> => {
    if (await editor.apply()) showRollout();
  };
  const revertToInherited = async (): Promise<void> => {
    if (await editor.revertToInherited()) showRollout();
  };

  return (
    <Layout.Content className={styles.page}>
      <div className={styles.column}>
        <div className={styles.top}>
          <ScopePicker
            scopes={scopeRows ?? []}
            value={scope}
            status={agentRows === null ? null : worstStatus(counts)}
            onChange={openScope}
            onOpen={refetchScopes}
          />
          <span className={styles.dim}>{scopeKindText(scope)}</span>
          <div className={styles.summary}>
            {AGENT_STATUSES.filter((status) => counts[status] > 0).map((status) => (
              <span key={status} className={styles.count}>
                <StatusDot status={status} />
                {counts[status]} {STATUS_LABELS[status].toLowerCase()}
              </span>
            ))}
            {loaded === null ? null : <span className={`pf-mono ${styles.dim}`}>revision {loaded.revision}</span>}
            {hasOwnConfig && fallback !== null ? (
              <Popconfirm
                title="Use the inherited config?"
                description={
                  <>
                    This deletes the config of {scopeLabel(scope)}. The agents that use it and can pull config get
                    the config of {scopeLabel(fallback)}.{editor.dirty ? ' Your unsaved changes are discarded.' : ''}
                  </>
                }
                okText="Delete own config"
                cancelText="Cancel"
                okButtonProps={{ disabled: editor.saving }}
                onConfirm={revertToInherited}
              >
                <Button disabled={editor.saving}>Use inherited config</Button>
              </Popconfirm>
            ) : null}
          </div>
        </div>

        {scopes.state.kind === 'error' ? (
          <LoadError what="the scopes" message={scopes.state.message} onRetry={scopes.refetch} />
        ) : null}
        {config.kind === 'error' ? (
          <LoadError what={`the config of ${scopeLabel(scope)}`} message={config.message} onRetry={editor.reload} />
        ) : null}
        {agents.state.kind === 'error' ? (
          <LoadError what="the agents" message={agents.state.message} onRetry={agents.refetch} />
        ) : null}
        {editor.error === null ? null : (
          <Alert type="error" showIcon closable title={editor.error} onClose={editor.clearError} />
        )}

        {loaded !== null && loaded.owner !== loaded.scope ? (
          <div className={styles.inherited}>
            This scope has no config of its own and uses the one from <strong>{scopeLabel(loaded.owner)}</strong>.
            Change any setting to give it its own.
          </div>
        ) : null}

        <Tabs
          activeKey={tab}
          // A hidden tab would keep working: Raw config renders the XML again on every settings edit.
          destroyOnHidden
          onChange={(key) => openTab(key as AgentsTab)}
          items={[
            {
              key: 'settings',
              label: 'Settings',
              children:
                loaded === null || editor.settings === null ? (
                  config.kind === 'loading' ? (
                    <Skeleton active />
                  ) : null
                ) : (
                  <div className={styles.settings}>
                    {editor.rawXml === null ? null : (
                      <Alert
                        type="warning"
                        showIcon
                        title="The raw config was edited by hand and overrides these settings."
                        action={<Button onClick={editor.discardRawXml}>Discard raw edits</Button>}
                      />
                    )}
                    <SettingsCards
                      settings={editor.settings}
                      loadedPlugins={loaded.settings.plugins}
                      availablePlugins={loaded.available_plugins}
                      startup={loaded.startup}
                      onChange={editor.editSettings}
                    />
                  </div>
                ),
            },
            {
              key: 'raw',
              label: 'Raw config',
              children:
                editor.settings === null ? (
                  config.kind === 'loading' ? (
                    <Skeleton active />
                  ) : null
                ) : (
                  <RawConfig
                    settings={editor.settings}
                    rawXml={editor.rawXml}
                    onEdit={editor.editRawXml}
                    onDiscardRaw={editor.discardRawXml}
                  />
                ),
            },
            {
              key: 'agents',
              label: agentRows === null ? 'Agents' : `Agents (${agentRows.length})`,
              children: <AgentsTable agents={agentRows ?? []} loading={agents.state.kind === 'loading'} />,
            },
          ]}
        />

        {editor.dirty ? (
          <ApplyBar
            createsOwnConfig={!hasOwnConfig}
            managedAgents={managedAgents}
            saving={editor.saving}
            onDiscard={editor.discard}
            onApply={apply}
          />
        ) : null}
      </div>

      <Modal
        open={editor.conflict !== null}
        title="The config changed"
        destroyOnHidden
        closable={false}
        mask={{ closable: false }}
        footer={[
          <Button key="keep" onClick={editor.dismissConflict}>
            {editor.conflict === 'delete' && !editor.dirty ? 'Close' : 'Keep editing'}
          </Button>,
          <Button key="reload" type="primary" onClick={editor.reload}>
            Reload
          </Button>,
        ]}
      >
        {editor.conflict === 'delete' ? (
          editor.dirty ? (
            <>
              The config that {scopeLabel(scope)} uses changed after you opened it, so its own config was not deleted.
              Reload shows the saved config and discards your changes. Keep editing leaves them on the page, but
              nothing can be applied or deleted until you reload.
            </>
          ) : (
            <>
              The config that {scopeLabel(scope)} uses changed after you opened it, so its own config was not deleted.
              Reload shows the saved config. Close leaves the older config on the page, and its own config cannot be
              deleted until you reload.
            </>
          )
        ) : editor.conflict === 'apply' ? (
          <>
            The config that {scopeLabel(scope)} uses changed after you opened it, so your changes were not applied.
            Reload shows the saved config and discards your changes. Keep editing leaves them on the page, but they
            cannot be applied until you reload.
          </>
        ) : null}
      </Modal>

      <Modal
        open={guard.state === 'blocked'}
        destroyOnHidden
        title={editor.dirty ? 'Discard unsaved changes?' : 'Leave this page?'}
        okText={editor.dirty ? 'Discard changes' : 'Leave'}
        cancelText={editor.dirty ? 'Keep editing' : 'Stay'}
        onOk={() => guard.proceed?.()}
        onCancel={() => guard.reset?.()}
      >
        {editor.dirty
          ? `The changes to ${scopeLabel(scope)} are not applied. Leaving discards them.`
          : `Your changes to ${scopeLabel(scope)} were saved or cleared. Leaving discards nothing.`}
      </Modal>
    </Layout.Content>
  );
}
