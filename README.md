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

## svc-dashboard and grok-bot wake (working notes)

Findings from reading the sibling `svc-dashboard` repository and testing the wake path. All hostnames, IPs, URLs, secrets and local paths are intentionally omitted.

### svc-dashboard

- A mobile-first ops dashboard reached over Tailscale. Pure Python standard library: thin `dashboard.py` entry, backend package `svcdash/`, static frontend in `static/`. Deployed as a root systemd service. UI languages: zh/en/ja.
- It manages two machines: `pve` and `grok-bot`.

### grok-bot wake flow (`svcdash/grok_wake.py`)

1. Probe `grok-bot` with a Tailscale ping. If online, do nothing.
2. If asleep, POST a small JSON to a private HTTPS webhook (Standard Webhooks signing when the secret is `whsec_...`). The body only carries `event`, `source`, `reason`, `timestamp`; there is no prompt text.
3. Poll the probe every 5 s, up to 6 times. When online, refresh machine and Magpie caches.
4. Guards: HTTPS only, private/internal/`.ts.net` hosts blocked (SSRF), 15 s cooldown between wakes.
5. A systemd timer (`svc-dashboard-grok-wake.timer`) runs the check every 30 minutes. The code comment still says "hourly"; the unit is authoritative. Keep it off here unless separately requested.

Commands, run from the svc-dashboard checkout:

```sh
python3 -m svcdash.grok_wake                 # read-only probe, never wakes
python3 -m svcdash.grok_wake --check-and-wake  # probe, wake if asleep
```

### Shared environment file

- The three wake variables (`SVC_DASHBOARD_GROK_WAKE_CONFIG`, `SVC_GROK_WAKE_URL`, `SVC_GROK_WAKE_SECRET`) live in this repository's ignored, mode-`0600` `.env`.
- `svc-dashboard/.env` is a symlink to this file, so both projects share one copy. Both repositories git-ignore `.env`.
- Neither project parses dotenv itself. Use `set -a; . ./.env; set +a` or systemd `EnvironmentFile=`.
- The same secret may also exist in svc-dashboard's private wake JSON. Rotate both together.

### Test results (2026-12-21)

- Probe showed grok-bot offline (Tailscale ping timed out).
- `--check-and-wake` sent the webhook (HTTP 200) and grok-bot came online after about 24 s (about 165 ms ping); caches refreshed. The shared `.env` values work.

### Open points

- The webhook host is a Cursor cloud endpoint, which is unusual for a wake hook; confirm it is intended.
- The message "local machine online, OK" seen on wake is not defined in either repository. Confirmed by Grok Bot itself: it comes from the instructions saved in the Grok Bot "Webhook trigger" (written on 2026-12-20). For event `svc_dashboard.wake` they say to confirm the machine is online and reply only "OK", without reporting request fields. The agent additionally echoed its "confirm online" step, producing "local machine online, OK". This is the agent over-reporting, not a configured string. To get a bare "OK", ask Grok Bot to reply only "OK"; the fix lives in the trigger instructions, not in this code.
- This repository's docs say the 30-minute timer should stay off unless requested, while svc-dashboard's latest commit enabled a 30-minute check. Reconcile the two.
- Dispatcher and wake flow are not yet wired together in code: wake, verify worker online, then let the worker claim.

See the full design in [docs/design-grok-bot-dispatch.md](docs/design-grok-bot-dispatch.md) and service/API usage in [docs/usage.md](docs/usage.md).

## Origin

The first adapter and reliability tests were extracted from the Zircon Issue #247 pilot. The source project remains separate; no Zircon source checkout or report history is stored in this repository.
