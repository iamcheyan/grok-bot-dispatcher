# Task Dispatcher

A small, self-hosted task queue for dispatching bounded work to one or more remote workers. The local broker owns durable state and retries; workers claim one allowlisted task, run it through local Pi, and return machine-verified command status. The initial adapter is Unix + systemd + Pi. Project-specific tasks live in JSON manifests; no project paths or task names are compiled into the dispatcher.

> This repository contains no credentials or deploy-specific environment files. `.env.example` lists variable names and placeholder values only. Put real values in private service configuration with restrictive permissions.

## Current scope

- SQLite WAL state with atomic claims, attempt IDs, bounded leases/retries, late-callback grace, and idempotent callbacks.
- Exact peer-IP plus Bearer authentication; intended for a private encrypted network such as Tailscale.
- Durable worker outbox: callback failure survives worker restart and blocks claiming another task until delivered.
- Allowlisted argv arrays from a trusted local task manifest. Commands execute without a shell; task input cannot supply arbitrary command text.
- Pi worker with configurable provider/model and machine-readable command exit-code evidence.
- Manual retry for terminal failures.

The dispatcher does not yet implement result-branch Git push/acceptance, wake-provider adapters, multi-worker fairness, or a UI. These are explicit extension points, not claimed features. The current upstream integration sends SVC wake using the separately configured SVC webhook; the dispatcher itself does not call it.

## Quick start

```sh
python3 -m unittest discover -s tests -v
cp .env.example .env  # local convenience only; .env is ignored
```

For a real deployment, create a private state directory (`0700`), create a 48-byte random token with `init-token`, set the broker/worker environment privately, and install one of the systemd units. Do not use the sample manifest as-is: set a real source SHA, trusted command paths, project worktree, and task definitions first.

```sh
python3 src/task_dispatcher.py --manifest /etc/task-dispatcher/tasks.json --db /var/lib/task-dispatcher/state.sqlite3 init-token --token-file /var/lib/task-dispatcher/worker.token
python3 src/task_dispatcher.py --manifest /etc/task-dispatcher/tasks.json --db /var/lib/task-dispatcher/state.sqlite3 status
```

`serve` binds only a Tailscale IPv4 address and requires the expected worker peer's Tailscale IPv4. Keep the token file `0600`, state directory `0700`, and do not expose the broker publicly.

## Manifest format

See [`examples/zircon/tasks.json`](examples/zircon/tasks.json). A manifest pins one source SHA and maps task IDs to named command definitions. Each command is an argv array, never a shell string. Command definitions are trusted deployment configuration: review them before use and do not accept manifests from untrusted senders.

```json
{
  "version": 1,
  "source_sha": "0123456789ab",
  "commands": {"unit-check": ["pytest", "-q", "tests/unit"]},
  "tasks": [{"id":"project-unit-check","kind":"test","command":"unit-check","lease_seconds":900,"max_attempts":2}]
}
```

Environment placeholders like `${TASK_DISPATCHER_DOTNET}` are expanded in argv values. They are not shell-evaluated.

## Environment variables

See [`.env.example`](.env.example) for the full names-only template. Core variables include:

- `TASK_DISPATCHER_STATE_DIR`, `TASK_DISPATCHER_DB`, `TASK_DISPATCHER_MANIFEST`
- `TASK_DISPATCHER_LISTEN`, `TASK_DISPATCHER_PORT`, `TASK_DISPATCHER_WORKER_PEER`
- `TASK_DISPATCHER_BROKER_URL`, `TASK_DISPATCHER_TOKEN_FILE`, `TASK_DISPATCHER_WORKTREE`, `TASK_DISPATCHER_SOURCE_SHA`
- `TASK_DISPATCHER_OUTBOX`, `TASK_DISPATCHER_WORKER_ID`, `TASK_DISPATCHER_POLL_SECONDS`, `TASK_DISPATCHER_TASK_TIMEOUT_SECONDS`
- `TASK_DISPATCHER_PI_BIN`, `TASK_DISPATCHER_PI_PROVIDER`, `TASK_DISPATCHER_PI_MODEL`, `TASK_DISPATCHER_PI_THINKING`
- `TASK_DISPATCHER_DOTNET`, `TASK_DISPATCHER_CALLBACK_GRACE_SECONDS`

For existing SVC webhook configuration, the SVC-owned names are `SVC_DASHBOARD_GROK_WAKE_CONFIG`, `SVC_GROK_WAKE_URL`, and `SVC_GROK_WAKE_SECRET`. They are listed for integration compatibility only. Do not copy their values into this repository. The webhook URL and secret belong in the private SVC configuration, and waking a machine is separate from dispatching work. See [SVC integration notes](docs/svc-integration.md).

## systemd

Templates are in [`systemd/`](systemd/). Copy them to a user or system unit directory, create private environment files, review paths and service account, then reload and enable. Templates do not enable themselves. Store the broker token out of Git and transfer it through an authenticated private channel.

## Security and result semantics

- A callback is accepted only for the current attempt ID; late valid callbacks are allowed only during the configured grace period.
- A repeated identical callback is idempotent. Stale or malformed callbacks are rejected.
- `done` requires the wrapper-recorded command exit code and Pi process exit code to both be zero. Pi prose alone never makes a task pass.
- Worker results are written to a mode-`0600` outbox file before network delivery. A transient callback failure leaves that file for retry.
- Summaries are length-capped and basic secret patterns are redacted. Do not place secrets or private raw logs in task output.

## Origin

The first adapter and reliability tests were extracted from the Zircon Issue #247 pilot. The source project remains separate; no Zircon source checkout or report history is stored in this repository.
