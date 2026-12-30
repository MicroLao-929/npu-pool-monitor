# NPU Pool

Local Ascend NPU selection / observation / reservation queue / dashboard service.
The repository contains **code only**; machine IPs, SSH users, passwords, container
names, private workdirs and all runtime state live in a **local state directory**
that is never tracked by git.

## Layout

- `src/npu_pool/common/` – state dir, machine registry/settings, arch map, npu-smi parser, SSH argv, redaction
- `src/npu_pool/server/` – service loop, HTTP API, admission/ranking, queue, HCCL probes, dashboard renderer
- `src/npu_pool/server/web/dashboard.html` – self-contained dashboard template (A5/A3 tabs, presets, queue panels)
- `src/npu_pool/client/` – thin HTTP CLI (`python -m npu_pool.client.cli`)
- `src/npu_pool/node/agent.py` – standalone stdlib script streamed to hosts over SSH
- `src/npu_pool/tools/` – `machine_cli.py`, `service_ctl.py`, migration tool
- `bin/`, `skills/`, `integrations/`, `docs/`, `examples/`, `schemas/`, `tests/`

Dependency direction: `client -> common`; `server -> common`; `tools -> common`; `node` depends on the standard library only and is sent over SSH stdin.

## State directory

Default: `<repo>/.npu-pool` (override with `NPU_POOL_STATE_DIR`).
This runtime directory lives inside the repository checkout but is listed in `.gitignore`
and must never be committed. It contains:

`machines.json`, `settings.json`, `config.json`, `clusters.json`, `latest.json`,
`observations.sqlite3`, `logs/`, `results/`, `service.json`, `service.lock`,
`api.token`, `known_hosts`, and the generated offline `NPU机器池.html`.

See `examples/machines.example.json` / `examples/settings.example.json` for schemas.
Never commit real IPs, usernames, passwords, container names, or `*.local.json` files.

## Quick start

```powershell
$env:PYTHONPATH = "<repo>\src"
python -m npu_pool.tools.machine_cli list
python -m npu_pool.tools.machine_cli add --host <ip> --arch A5 --ssh-user <user> --workdir /mnt/share/<user>
python -m npu_pool.tools.service_ctl start
# open http://127.0.0.1:18868/
```

A single-operator Agent guides onboarding: it runs `machine_cli list`, asks the user for
missing values (host, SSH user/port, key/password, optional jump host, NPU generation
A5/A3/auto, container name, workdir), calls `machine_cli add/verify`, and reports
blockers. **The workdir is the user's chosen shared directory; the Agent must prompt
the user and pass it with `--workdir` — never infer or hardcode a personal username in
the repository.** Passwords can be supplied via `--password-stdin` (stdin only) and are kept
in the local state dir; never put them in command arguments, logs or the repo.

By default `add` creates a container named `vllm-ascend-latest1313`: it picks the
newest local image matching `vllm-ascend`/`vllm_ascend` for the machine's generation
(A5/A3, by `CreatedAt`); if none, it picks the newest matching archive (by mtime) from
`/mnt/share` top level or `/mnt/share/images`, runs `docker load`, and creates the
container with the standard docker-run specification. Existing same-name containers
are reused or started, never recreated. Override with `--container`; skip with
`--no-create` / `--no-verify`.

## Client

```powershell
# default arch is A5; pass -Arch A3 for A3 machines
bin\npu-pool.ps1 -Select
bin\npu-pool.ps1 -Arch A3 -Select
bin\npu-pool.ps1 -Count 2 -ExpectedMinutes 60
bin\npu-pool.ps1 -Pick "192.0.2.10,192.0.2.11" -ExpectedMinutes 60
bin\npu-pool.ps1 -ExpectedMinutes 60 -Wait -Run @('bash','/mnt/share/<user>/run.sh')
bin\npu-pool.ps1 -Queue
```

`-ExpectedMinutes` is mandatory for `-Run`/`-Reserve`; `-Wait -Run` submits a persistent
reservation and follows logs. A5 tasks default to model `Ascend950DT`, A3 to `Ascend910`.

## Single instance

The server takes an OS-level exclusive lock `<state>/service.lock` before binding the
port, opening the queue DB, or starting the sampler. Starting again is idempotent
(`already running`). A different state directory on the same port fails with a clear
port-owner error and never kills or overwrites another instance. Stale locks from a
crashed process are released automatically by the OS.

## Tests

```sh
PYTHONPATH=src python -m unittest discover -s tests -v
```

## Security

- Service listens on 127.0.0.1 only; POST endpoints enforce loopback + CSRF/content-type checks and reservations require the local `api.token`.
- `GET /api/machines` never returns passwords or identity keys.
- The runtime directory is `<repo>/.npu-pool`; `.gitignore` excludes it and legacy/runtime files.
- This is a single-operator local tool, not a multi-tenant remote service.

## Withdraw only a queued reservation

Use the authenticated client with --cancel-if-queued RID, --project, --task-key,
--request-id, --expected-attempts and --queue-revision from the observed reservation.
Persist the same request ID and conditions for retries. A skipped decision is final for
that request. Reconcile the provider before changing the intent. This command never
signals workers and does not fall back to the general cancellation command.
