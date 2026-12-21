# Design: generic task dispatch to grok-bot

Status: design plus verified facts (2026-12-21). Hostnames are role names only. No IPs, URLs, secrets, or account names are recorded here.

## Goal

A general tool that can send any task to the remote `grok-bot` machine, wake it if asleep, let it execute, return feedback, and then accept the next task. Results are displayed in the SVC workbench (under development).

## Decisions made

| Question | Answer |
|---|---|
| Executor on grok-bot | `pi-agent` |
| Task kinds | Natural-language prompts and fixed commands |
| Result display | SVC workbench (reads the broker API) |
| Broker location | `pve` |

## Verified facts

### svc-dashboard wake path

- `svcdash/grok_wake.py` in svc-dashboard probes the peer with a Tailscale ping; if asleep it POSTs a small signed JSON to a private HTTPS webhook, then polls up to 6 x 5 s for the peer to come online and refreshes caches.
- Webhook body carries only `event` (`svc_dashboard.wake`), `source`, `reason`, `timestamp`. No prompt text. It is one-way: HTTP 200 only, no result.
- Guards: HTTPS only, private and internal hosts blocked, 15 s cooldown. A systemd timer checks every 30 minutes.
- Read-only probe: `python3 -m svcdash.grok_wake`. Probe and wake: `python3 -m svcdash.grok_wake --check-and-wake`.
- Test on 2026-12-21: peer was offline; wake returned HTTP 200 and the peer was online after about 24 s.
- Wake variables live in the shared private `.env` (see README). Neither project parses dotenv itself.

### The "local machine online, OK" reply

Not defined in either repository. Grok Bot confirmed it comes from the instructions saved in its Webhook trigger: for event `svc_dashboard.wake`, confirm online and reply only "OK". The agent over-reported its confirm step. It is only a wake acknowledgement and does no work. Changing it means editing the trigger instructions in Grok Bot, not this code.

### grok-bot host (read-only inspection, via Tailscale SSH)

- Online, long uptime (not a cold boot on each wake), Python 3.13, git and node present, ordinary user account.
- `pi` 1.10.0 installed in the user's local bin, config under `~/.pi/agent`. Supports `-p/--print` (non-interactive), `--mode json|rpc`, `--provider`, `--model`. Verified on 2026-12-21: `pi --print` works end to end against the local model gateway (loopback on grok-bot; direct chat completion returns in about 1 s). Gotcha: `pi` blocks forever if its stdin is left open (for example over a non-TTY SSH session), so always run it with stdin closed (`</dev/null`). The worker now passes `stdin=DEVNULL`.
- task-dispatcher worker is NOT installed: no units, no `/etc/task-dispatcher`, no checkout. No user systemd units and no crontab.
- grok-bot can see `pve` over Tailscale with a direct connection, so a worker can pull from the broker without inbound ports.
- Plain `ssh` failed on host-key verification (not bypassed). Tailscale SSH works.

## Architecture

```
SVC workbench --HTTP--> broker (pve, SQLite)
                          | pending work and worker offline
                          v
                 svc-dashboard wake (webhook doorbell)
                          v
grok-bot boots/wakes -> worker (systemd) starts
   worker connects back to broker over Tailscale:
   claim -> execute -> callback result -> claim next -> exit when empty
        |- command task: allowlisted argv, no shell
        '- prompt task: run by local pi-agent
```

Principles:

1. Pull model. The webhook is only a doorbell and never carries task content.
2. The worker is a boot-time systemd service on grok-bot. It does not depend on the Grok Bot trigger agent. The trigger may keep replying "OK".
3. One task at a time. The next task is claimed only after the previous result is delivered (the durable outbox already enforces this).
4. Results need evidence: command exit code, Pi exit code, test output, produced Git branch. Agent prose alone never marks a task done.
5. The workbench reads only the broker API, never the SQLite file.

## Work to add

| Area | Change |
|---|---|
| Task model | `type` (`command` or `prompt`), `prompt`, `workdir`, `timeout`, `depends_on`, `priority`. Prompt tasks need no manifest entry |
| Broker API | `POST /tasks`, `GET /tasks`, `GET /tasks/{id}` (logs and artifacts), `POST /tasks/{id}/cancel`, `POST /tasks/{id}/retry`, `GET /worker` (online state) |
| Auto wake | On enqueue, if work is pending and the worker is offline, call the svc-dashboard wake with cooldown; alert on timeout |
| Events | Event feed for the workbench (poll first, SSE later): queued, claimed, running, done, failed |
| Artifacts | Log upload, Git branch push and acceptance (listed as not implemented today) |

## Security boundaries

- Submission requires the same Bearer plus Tailscale peer authentication as workers. Only the pve host and the workbench may submit.
- Command tasks may only reference named commands from the trusted manifest. No arbitrary shell text.
- Prompt tasks are higher risk: length cap, restricted workdir, timeout, low-privilege worker account.
- Secrets stay in private environment files, never in task content, logs, or Git.

## Implementation order

1. Done: inspect grok-bot (above).
2. Done: minimal experiment on grok-bot (command task + `pi -p` prompt task end to end).
3. Done: prompt task type and broker submit/query/cancel/retry/worker HTTP API + CLI, with unit tests.
4. Done: self-contained on-demand wake (`src/wake.py`) + pve-side `SshDispatcher` (`--dispatch-ssh`, `--remote-worktree /workspace`), no daemon or systemd needed on `grok-bot`, no periodic timer (`svc-dashboard-grok-wake.timer` disabled). Verified end to end: `POST /v1/tasks` automatically dispatched via Tailscale SSH to `/workspace` on `grok-bot` and returned `status=done`, `exit_code=0` in ~9 s.
5. Next: install broker as a pve systemd service + workbench integration (task and result pages reading the broker API).
6. Git branch return and acceptance.

## Experiment results (2026-12-21)

Minimal end-to-end run, manual and temporary (no systemd, no auto-wake):

- Broker on pve (Tailscale address, pinned to the worker peer, separate port and fresh token). Worker on grok-bot ran `--once` twice in the foreground, with a throwaway one-commit Git worktree as the pinned source SHA.
- Two allowlisted command tasks (`echo`, `uname`) were claimed, run through local Pi, reported back, and both ended `done` with `exit_code=0` and the real command output in the summary. The result outbox was left empty (delivered).
- Each worker run took about 6 s per task.
- Broker stopped afterwards. Experiment files remain on both machines under a `dispatcher-exp` directory (manifest, token, state); they are private and not in Git.

Findings:

1. The existing worker only supports command tasks. There is no prompt task type yet.
2. `pi` must run with stdin closed. Fixed in `run_pi` with `stdin=subprocess.DEVNULL`.
3. Port 18948 on pve was already used by another dispatcher-like service (a Zircon batch runner pinned to the same worker peer). It was not touched; the experiment used another port. Choose a distinct port per deployment and do not reuse that peer pin without checking.
4. The worker requires a clean Git worktree at the manifest source SHA. For generic tasks this constraint needs relaxing or a per-task workdir.
5. Pi's provider and model must be set through `TASK_DISPATCHER_PI_*` on grok-bot (the defaults in code point at a different provider). The values that worked there are the locally configured default provider and model.

Still not verified: install as a boot-time systemd unit, and that it starts after a real wake.

## Implemented API & prompt tasks (2026-12-21)

- **Schema migration**: `jobs` adds `origin` (`manifest`/`api`), `task_type` (`command`/`prompt`), `title`, `prompt`, `tools`, `created_at`; new `workers(id, last_seen)` table tracks worker liveness.
- **Separate submit auth**: `--submit-token-file` (`TASK_DISPATCHER_SUBMIT_TOKEN_FILE`) and `--submit-peer` (defaults to listen IP). Submit token must differ from the worker token; worker token cannot submit and submit token cannot claim.
- **Broker HTTP endpoints** (submit auth):
  - `POST /v1/tasks`: submit `command` (by allowlisted manifest command name only) or `prompt` (capped to 8000 chars, explicit `tools` list).
  - `GET /v1/tasks?status=&limit=`: list tasks (summary view, prompt omitted).
  - `GET /v1/tasks/{id}`: task detail (includes `prompt`).
  - `POST /v1/tasks/{id}/cancel`: cancel a `pending` task.
  - `POST /v1/tasks/{id}/retry`: retry a `failed` task.
  - `GET /v1/worker`: worker online status (`last_seen` within 90 s) plus `pending`/`running` counts.
- **Worker prompt execution**: `_run_prompt` enforces `origin == "api"`, caps tools against `TASK_DISPATCHER_PROMPT_TOOLS` (defaults to `read`), and runs `pi --print --no-session --no-mcp --no-extensions --tools ...` with `stdin=DEVNULL`.
- **End-to-end verification**: submitted a read-only `prompt` task via `POST /v1/tasks`, claimed and executed it via `pi` on `grok-bot` (~5 s), and read back `status=done`, `exit_code=0`, `pi_exit_code=0` and `GET /v1/worker` showing online.

## Open items

- Install the worker as a system-level unit running as the ordinary user (user units need linger enabled, which was not confirmed), and verify it starts after a wake.
- Reconcile the 30-minute auto-wake timer with the "keep off unless requested" note in `docs/svc-integration.md`.
- Check whether the passwordless-sudo observation on grok-bot is real before relying on it.
