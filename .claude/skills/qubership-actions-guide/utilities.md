# Utilities

Covers: config-resolver, sync-files-action, wait-for-workflow,
custom-event, store-input-params, verify-json.

## config-resolver (generic configuration files)

Reads a JSON configuration file from the repository, validates it, and outputs flat JSON.
Without a schema it resolves the Docker components format (that flow lives in `docker.md`);
with any non-docker `schema` it resolves **generically** — no schema-specific fields are
required, nested objects are flattened into prefixed keys (`sonar.skip` → `sonar_skip`),
arrays are preserved.

The action only validates and normalizes. Deciding what to do with the resolved values
(skip a job, force dry-run, gate a release) always stays in the consuming workflow.

### When to use

- A repository keeps workflow behaviour settings in a config file — e.g. a workflow policy
  with `restricted-actor-ids` used to force Docker dry-runs, skip Sonar submission, or skip
  integration tests for bot-authored PRs.
- Any custom JSON config that jobs need as a flat object or as a `matrix:` source, without
  parsing files manually with `jq`.
- Requires a hub release that contains `actions/config-resolver`; check before pinning.

### Inputs

| Input | Required | Default | Notes |
| --- | --- | --- | --- |
| `file-path` | No | `.qubership/docker.cfg` | Path to the JSON config file — always set it explicitly for non-Docker configs |
| `schema` | No | `""` | Empty or `docker/v1` → Docker mode; any other value → generic flattening. Must match the file's optional top-level `"schema"` field if both are set |

### Outputs

| Output | Description |
| --- | --- |
| `config` | Resolved flat JSON (object or array, matching the file root) |
| `schema` | Effective schema id (`docker/v1` when none declared) |

### Usage pattern

Config file `.qubership/workflow-policy.cfg`:

```json
{
  "schema": "workflow-policy/v1",
  "restricted-actor-ids": ["49699333", "29139614"]
}
```

Workflow — resolve, then evaluate in the consuming job:

```yaml
jobs:
  policy:
    runs-on: ubuntu-latest
    permissions:
      contents: read
    outputs:
      restricted: ${{ steps.check.outputs.restricted }}
    steps:
      - uses: actions/checkout@df4cb1c069e1874edd31b4311f1884172cec0e10  # v6.0.3
        with:
          persist-credentials: false

      - name: Resolve workflow policy
        id: resolve
        uses: netcracker/qubership-workflow-hub/actions/config-resolver@<resolved-sha>  # <resolved-tag>
        with:
          file-path: .qubership/workflow-policy.cfg
          schema: workflow-policy/v1

      - name: Evaluate actor
        id: check
        env:
          CONFIG: ${{ steps.resolve.outputs.config }}
          ACTOR_ID: ${{ github.actor_id }}
          PR_AUTHOR_ID: ${{ github.event.pull_request.user.id }}
        run: |
          RESTRICTED=false
          for id in "$ACTOR_ID" "$PR_AUTHOR_ID"; do
            [ -n "$id" ] || continue
            if echo "$CONFIG" | jq -e --arg id "$id" '."restricted-actor-ids" // [] | index($id)' > /dev/null; then
              RESTRICTED=true
            fi
          done
          echo "restricted=$RESTRICTED" >> "$GITHUB_OUTPUT"
```

Check the PR author id in addition to `github.actor_id` — a human may rerun or synchronize
a bot-authored pull request.

---

## sync-files-action

Copies files/directories inside the checked-out workspace per a JSON `from`/`to` mapping and
opens a pull request with the resulting changes. A run that produces no changes is a no-op —
no empty PR is created.

### When to use

- Distributing a file (docs, config, troubleshooting reference) from one path in a repo to
  another and opening a PR automatically — e.g. syncing `docs/troubleshooting.md` into an
  APM skill's `references/` folder.
- Any "copy files, then PR the result" step that doesn't need a full custom script.

### Prerequisites

- Workspace-scoped only: every `from`/`to` is resolved against `GITHUB_WORKSPACE`; paths that
  escape it (e.g. via `../`) are rejected. This action does not fetch files from other repos —
  checkout whatever source the mapping needs before calling it.
- Enabling `auto-merge` requires the repository setting "Allow auto-merge" to be turned on.

### Permissions

```yaml
permissions:
  contents: write
  pull-requests: write
```

### Inputs

| Input | Required | Default | Notes |
| --- | --- | --- | --- |
| `files` | Yes | — | JSON array of `{ "from": string, "to": string, "overwrite"?: boolean }`; `overwrite` defaults to `true` per mapping |
| `branch` | No | `main` | Base branch for the pull request |
| `pr-branch` | No | `chore/sync-files` | Branch to create/update with the synced files |
| `title` | No | `chore: sync files` | Pull request title |
| `commit-message` | No | `chore: sync files` | Commit message for the synced files |
| `create-pr` | No | `true` | Open a pull request with the synced changes; set to `false` to only copy files |
| `auto-merge` | No | `false` | Enable GitHub auto-merge on the created PR; has no effect when `create-pr` is `false` or when no PR is opened |
| `merge-method` | No | `squash` | `merge`, `squash`, or `rebase`; used only when `auto-merge` is `true` |
| `delete-branch` | No | `true` | Delete `pr-branch` after the PR is merged |
| `sign-off` | No | `false` | Sign off commits on the created PR |
| `reviewers` | No | `""` | Comma-separated GitHub usernames to request review from |
| `team-reviewers` | No | `""` | Comma-separated GitHub team slugs to request review from |
| `token` | No | `""` | Required when `create-pr` is `true`; not needed when `create-pr` is `false`. Needs push + PR-create permission in the target repo |

### Usage pattern

```yaml
name: Sync documentation into APM skill

on:
  push:
    branches: [main]
    paths:
      - "docs/troubleshooting.md"

permissions:
  contents: write
  pull-requests: write

jobs:
  sync:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@df4cb1c069e1874edd31b4311f1884172cec0e10  # v6.0.3
        with:
          persist-credentials: false

      - name: Sync documentation into skill
        uses: netcracker/qubership-workflow-hub/actions/sync-files-action@<resolved-sha>  # <resolved-tag>
        with:
          files: |
            [
              { "from": "docs/troubleshooting.md", "to": "agent-packages/my-skill/.apm/skills/my-skill/references/troubleshooting.md" }
            ]
          auto-merge: "true"
          token: ${{ secrets.GITHUB_TOKEN }}
```

---

## wait-for-workflow

Polls the GitHub API until a target workflow run starts and completes. Use when a
workflow must gate on another workflow that runs in parallel or in a different repo.

### When to use

- A caller workflow triggers a downstream workflow via `repository_dispatch` and needs
  its result before continuing.
- A PR workflow needs to wait for a separate build workflow to finish on the same commit.
- A `workflow_dispatch` job needs to wait for a specific run by ID.

### Matching logic

The action resolves which run to wait for using this precedence:

1. `workflow` is a numeric value → treated as a direct workflow **run ID**.
2. `workflow` ends with `.yml` or `.yaml` → treated as a **workflow filename**;
   the action then searches for the most recent run matching either:
   - `pr-number` (when provided) — looks for PR-triggered runs
   - `sha` (default: `github.sha`) — looks for runs on the same commit

### Permissions

```yaml
permissions:
  contents: read
  actions: read   # required to query workflow runs via API
```

### Inputs

| Input | Required | Default | Notes |
| --- | --- | --- | --- |
| `workflow` | Yes | — | Workflow filename (e.g. `build.yml`) or numeric run ID |
| `token` | Yes | — | `secrets.GITHUB_TOKEN` is sufficient for same-repo queries |
| `sha` | No | `${{ github.sha }}` | Commit SHA used to match runs when `pr-number` not set |
| `pr-number` | No | `${{ github.event.pull_request.number }}` | PR number; takes precedence over `sha` for matching |
| `timeout` | No | `30` | Minutes to wait after the run starts before failing |
| `max-wait` | No | `10` | Minutes to wait for the run to appear before failing |
| `poll-interval` | No | `10` | Seconds between API polls |

### Outputs

| Output | Description |
| --- | --- |
| `conclusion` | `success`, `failure`, `cancelled`, etc. |
| `run-id` | The numeric ID of the run that was waited on |

The action exits with status code 1 if the run fails, is cancelled, or times out —
the job fails automatically without needing an explicit `if:` check.

### Usage pattern

```yaml
jobs:
  trigger:
    runs-on: ubuntu-latest
    permissions:
      contents: write
    steps:
      - name: Dispatch downstream workflow
        uses: netcracker/qubership-workflow-hub/actions/custom-event@cdfcd0a8abd7ba80d7a04a4e9debfb4e24995f1a  # v3.0.1
        with:
          event-type: run-integration-tests
          client-payload: '{"ref": "${{ github.sha }}"}'
          github-token: ${{ secrets.GITHUB_TOKEN }}

  wait:
    needs: trigger
    runs-on: ubuntu-latest
    permissions:
      contents: read
      actions: read
    steps:
      - name: Wait for integration tests
        uses: netcracker/qubership-workflow-hub/actions/wait-for-workflow@cabbb90e9471163cfac84bd50ff0296b2803b44c  # v2.3.0
        with:
          workflow: integration-tests.yml
          token: ${{ secrets.GITHUB_TOKEN }}
          timeout: 60
          poll-interval: 15
```

---

## custom-event

Dispatches a `repository_dispatch` event to the same or a different repository with a
JSON payload. The receiving workflow must declare `on: repository_dispatch` with a
matching `types` filter.

### Token requirements

| Token | Required access |
| --- | --- |
| `GITHUB_TOKEN` (same repository) | `permissions: contents: write` in the workflow or the job |
| Classic PAT | `repo` scope |
| Fine-grained PAT | Repository permission **Contents: Read and write** on the target repository |
| GitHub App installation token | Repository permission **Contents: Read and write** on the target repository |

Use `GITHUB_TOKEN` only for the same repository; use a PAT or a GitHub App token for another repository.

### Permissions (caller job)

```yaml
permissions:
  contents: write  # required to create the dispatch event with GITHUB_TOKEN
```

### Inputs

| Input | Required | Default | Notes |
| --- | --- | --- | --- |
| `event-type` | Yes | — | Becomes `github.event.event_type` in the receiving workflow; 1 to 100 characters |
| `github-token` | No | — | Falls back to the `GITHUB_TOKEN` env var if not set; fails before any API call if neither is set. Releases up to `v3.0.1` require the input, so pass it explicitly there |
| `client-payload` | No | — | Must be a JSON object string with at most 10 top-level properties (GitHub also limits the total size, below 64 KB); available as `github.event.client_payload`; empty sends `{}`; cannot be combined with `payload-file` |
| `payload-file` | No | — | Path of a JSON file inside the workspace (at most 64 KiB) whose object is the payload; keep a committed file in `.qubership/` (for example `.qubership/deploy-event.json`), there is no default path; links and `..` out of the workspace fail; cannot be combined with `client-payload`; not in releases up to `v3.0.1` |
| `payload-vars` | No | — | Names of environment variables (comma, space or new line separated) added to the payload as string properties; an unset variable or a name already in the payload fails; never list secrets; not in releases up to `v3.0.1` |
| `owner` | No | current owner | Target repo owner — provide both `owner` and `repo` for cross-repo dispatch |
| `repo` | No | current repo | Target repository name |
| `dry-run` | No | `false` | `true` checks the inputs and resolves the target without a token or any request; `true` or `false` only, other values fail; not in releases up to `v3.0.1` |
| `inject-context` | No | `false` | `true` adds `context` (`sha`, `ref`, `run-id` as a string, `actor`, `repository` of the sender) to the payload; fails if the payload already has `context`; counts toward the 10-property limit; `true` or `false` only; not in releases up to `v3.0.1` |
| `retries` | No | `0` | Repeats after no response, `429`, `500`, `502`, `503`, `504` or a `403` with `retry-after` or no requests left; waits as GitHub asks (`retry-after`, `x-ratelimit-reset`, 60 s for a bare `429`), at most 60 s; integer `0`-`5`; not after `401`, `404`, `422`; a repeat can deliver the event twice, so the receiver must tolerate a duplicate; not in releases up to `v3.0.1` |
| `retry-delay` | No | `2` | Base pause in seconds, doubled per repeat, at most 60; integer `1`-`60`; honours a longer `retry-after`; not in releases up to `v3.0.1` |

### Output

| Output | Description |
| --- | --- |
| `status` | HTTP status code — `204` on success; not set in a dry run |
| `payload-size` | Size in bytes (UTF-8) of the payload that is sent, including the injected `context`; also set in a dry run and after a failed request; not in releases up to `v3.0.1` |
| `target` | Target repository as `owner/repo`; also set in a dry run and after a failed request; not in releases up to `v3.0.1` |
| `attempts` | Number of requests that were sent, set after the last attempt even when it failed; not set in a dry run; not in releases up to `v3.0.1` |

### Receiving workflow pattern

The receiving workflow file must exist on the default branch of the target repository; the run uses the latest
commit of that branch. A workflow without a `types` filter receives every `repository_dispatch` event.

```yaml
on:
  repository_dispatch:
    types: [deploy-staging]

jobs:
  handle:
    runs-on: ubuntu-latest
    steps:
      - name: Print the version
        env:
          VERSION: ${{ github.event.client_payload.version }}
        run: echo "Version $VERSION"
```

### Same-repo dispatch

```yaml
- uses: netcracker/qubership-workflow-hub/actions/custom-event@cdfcd0a8abd7ba80d7a04a4e9debfb4e24995f1a  # v3.0.1
  with:
    event-type: deploy-staging
    client-payload: '{"version": "1.2.3", "environment": "staging"}'
    github-token: ${{ secrets.GITHUB_TOKEN }}
```

### Cross-repo dispatch

```yaml
- uses: netcracker/qubership-workflow-hub/actions/custom-event@cdfcd0a8abd7ba80d7a04a4e9debfb4e24995f1a  # v3.0.1
  with:
    event-type: deploy-staging
    client-payload: '{"version": "1.2.3"}'
    github-token: ${{ secrets.PAT_TOKEN }}
    owner: my-org
    repo: my-other-repo
```

---

## store-input-params

Persists `workflow_dispatch` inputs as a JSON artifact at the start of a release
workflow. Downstream jobs download the artifact to reconstruct the original inputs
without relying on environment variables or job outputs.

**Do not pass secrets** via `workflow_dispatch` inputs — they appear in the GitHub UI
and in the artifact file.

### Inputs

| Input | Required | Default | Notes |
| --- | --- | --- | --- |
| `input` | No | `{}` | JSON string of params to save — pass `${{ toJSON(inputs) }}` |
| `stored_file_name` | No | `input_params.json` | Filename inside the artifact |
| `artifact_name` | No | `input_params` | Artifact name used for download in downstream jobs |

### Pattern

Always place this step first in the `workflow_dispatch` job, before any side-effecting steps:

```yaml
on:
  workflow_dispatch:
    inputs:
      release:
        description: Release version
        required: true
        type: string
      environment:
        required: false
        type: string
        default: staging

jobs:
  store-params:
    runs-on: ubuntu-latest
    permissions:
      contents: read
    steps:
      - uses: netcracker/qubership-workflow-hub/actions/store-input-params@cabbb90e9471163cfac84bd50ff0296b2803b44c  # v2.3.0
        with:
          input: ${{ toJSON(inputs) }}
```

Download in a downstream job:

```yaml
  downstream:
    needs: store-params
    runs-on: ubuntu-latest
    steps:
      - uses: actions/download-artifact@3e5f45b2cfb9172054b4087a40e8e0b5a5461e7c  # v8.0.1
        with:
          name: input_params
      - name: Read params
        run: cat input_params.json
```

---

## Renovate health actions

Use `renovate-validate`, `renovate-lookup`, and `renovate-monitor` together in a
repository-owned workflow. These actions do not provide checkout, a Renovate container,
permissions, scheduling, or job orchestration.

### When to use

- A repository validates `renovate.json` on changes and on a schedule.
- A scheduled or manual run must check dependency lookup behavior and the hosted Renovate
  Dependency Dashboard.
- Renovate failures should create or update one health issue and close it after recovery.

### Pipeline pattern

Keep validation and lookup in separate jobs. Pass each complete job result and its optional
`reason` output to monitor. This allows repository-specific validation steps to fail the
health check even after the shared validation action succeeds.

The caller must keep its own cron, Renovate image, branch filters, and local policy tests.
Set `RENOVATE_HEALTH_CHECK=false` to skip lookup and monitor while leaving validation active.

Read the action readmes before writing the caller:

- [renovate-validate](../../../../../actions/renovate-validate/README.md)
- [renovate-lookup](../../../../../actions/renovate-lookup/README.md)
- [renovate-monitor](../../../../../actions/renovate-monitor/README.md)

---

## verify-json

Validates a JSON file against a JSON Schema file using the `jsonschema` Python library.
Fails the step on schema violations, malformed JSON, or a missing `json-file`/`schema-file`,
halting the pipeline unless the step sets `continue-on-error: true`.

### When to use

- Gate a pipeline on a repository config file matching a schema before consuming it
  (e.g. validate `.qubership/*.cfg` or any project JSON before `config-resolver` or a
  downstream job reads it).
- Any step needs a plain pass/fail JSON Schema check without hand-rolling `jq`/`ajv` calls.

### Inputs

| Input | Required | Default | Notes |
| --- | --- | --- | --- |
| `json-file` | Yes | — | Path to the JSON file to validate |
| `schema-file` | Yes | — | Path to the JSON Schema file to validate against |

### Outputs

| Output | Description |
| --- | --- |
| `valid` | `'true'` or `'false'` — always a string, never a real boolean |

`steps.<id>.outputs.valid` is a string even when it holds `'false'`, and GitHub Actions
treats any non-empty string as truthy in `if:`. Always compare explicitly
(`== 'true'` / `== 'false'`) — never use the output bare in an `if:` condition.

### Usage pattern

```yaml
- name: Verify config against schema
  id: verify
  continue-on-error: true
  uses: netcracker/qubership-workflow-hub/actions/verify-json@<resolved-sha>  # <resolved-tag>
  with:
    json-file: .qubership/workflow-policy.cfg
    schema-file: .qubership/workflow-policy.schema.json

- name: Fail if invalid
  if: steps.verify.outputs.valid != 'true'
  run: exit 1
```

Omit `continue-on-error: true` when the step should simply fail the job on invalid JSON —
the action already exits non-zero on its own; the `if:`-gated follow-up step above is only
needed when the caller wants to inspect or react to the result before deciding to fail.
