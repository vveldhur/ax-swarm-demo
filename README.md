# ax-swarm-demo

A Go multi-agent swarm orchestrator built on top of [`github.com/google/ax/client`](https://github.com/google/ax) (`axclient`) and `github.com/google/ax/pkg/apis/v1alpha1`.

## Architecture

The orchestrator (`internal/orchestrator`) executes a five-stage lifecycle over the AX gRPC control plane:

1. **Parallel fan-out (`errgroup`)**: Creates and resumes `N` hypothesis `Task`s bound to a shared pre-warmed `Workspace` (`spec.workspace`) and optional egress `Gateway` (`spec.gateway`). Individual hypothesis failures are isolated so healthy siblings continue.
2. **Status polling with backoff**: Polls `GetTask` with a per-task context timeout and exponential backoff, watching `TaskStatus.State` (`TASK_STATE_RUNNING`, `TASK_STATE_CRASHED`, `TASK_STATE_DELETING`) and `TaskStatus.Conditions` (`Ready`, `WorkspaceReady`).
3. **Winner selection**: Selects the best healthy candidate (fastest ready candidate by default, customizable via `WithSelector`).
4. **Isolated verification**: Spawns a dedicated Verifier `Task` (`<run-id>-verifier`) on the same baseline `Workspace` with `spec.debug: false` and no `Gateway` by default (zero external egress).
5. **Human-in-the-loop suspend & cleanup**: Calls `SuspendTask` on the winning `Task` to checkpoint `/workspace` for human review, and calls `DeleteTask` concurrently on all losing `Task`s.

## Project Layout

- `cmd/swarm/main.go` — CLI entrypoint using `axclient.Dial`
- `internal/orchestrator/orchestrator.go` — Swarm orchestration engine
- `internal/orchestrator/orchestrator_test.go` — Unit tests with a mock `v1alpha1.AXClient`
- `manifests/workspace.yaml` — Pre-warmed shared `Workspace` manifest
- `manifests/gateway.yaml` — Optional egress `Gateway` manifest for hypothesis tasks

## Prerequisites (`ax local`)

Install `ax` and start a local Kind + Agent Substrate + AX cluster:

```bash
curl -fsSL https://raw.githubusercontent.com/google/ax/main/install.sh | AX_VERSION=v0.4.0-rc.2 sh
export PATH="$HOME/.ax/bin:$PATH"

ax local start
ax local status
```

## Quickstart against `ax local`

1. Apply the shared `Workspace` (and optional `Gateway`):

```bash
ax apply -f manifests/gateway.yaml
ax apply -f manifests/workspace.yaml
ax describe workspace swarm-workspace
```

2. Run the swarm orchestrator (uses your active `ax-local` kubeconfig context via `axclient.Dial`):

```bash
go run ./cmd/swarm \
  --context ax-local \
  --workspace swarm-workspace \
  --gateway swarm-egress \
  --hypothesis "Try minimal targeted bug fix" \
  --hypothesis "Refactor parser with defensive bounds checks" \
  --hypothesis "Add edge-case regression suite" \
  --verifier-cmd "./verify.sh"
```

> Omit `--gateway` to run hypothesis tasks without external network access. Omit `--image` to inherit `swarm-workspace`'s pre-warmed compute profile and snapshot.

3. Inspect and review the suspended winning `Task`:

```bash
ax list tasks
ax describe task <winner-task>
ax resume task <winner-task>
ax ssh <winner-task> -- ls -la /workspace
```

## Running Tests

```bash
go test -race -v ./...
```
