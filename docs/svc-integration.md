# Environment and SVC integration

The dispatcher reads only `TASK_DISPATCHER_*` variables documented in the root `.env.example`. The example is deliberately inert: it contains template addresses and an empty path, never live values.

## Configuration sources

For systemd deployments, use distinct private `broker.env` and `worker.env` files (mode `0600`) under `/etc/task-dispatcher/`. Systemd loads them directly. For local interactive use, operators may source a private ignored `.env`; do not commit it. The daemon does not automatically parse dotenv files.

## Existing SVC wake variables

The current SVC grok-bot wake integration uses these existing names:

- `SVC_DASHBOARD_GROK_WAKE_CONFIG`: local path to SVC's private JSON config file.
- `SVC_GROK_WAKE_URL`: optional environment override for the HTTPS wake webhook URL.
- `SVC_GROK_WAKE_SECRET`: optional environment override for the webhook credential.

The dispatcher documents these for compatibility but does not read or forward them. Keep their values in the SVC-owned private configuration only. A wake webhook starts a machine; it is not a task payload endpoint. Wake first, verify the worker is online, and then let the worker claim from the authenticated broker. The 30-minute timer is independent and should stay off unless separately requested.

## Adding another SVC-managed service

Add the service's variable names and meaning to `.env.example` and this document, then use a private systemd EnvironmentFile. Include only non-secret sample values or obvious placeholders. Never copy a production EnvironmentFile into Git. Secrets should be supplied by the owning service's private credential/config mechanism, not stored in the public task manifest.
