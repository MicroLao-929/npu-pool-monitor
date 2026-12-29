# Architecture

```
browser ──► server HTTP API (127.0.0.1) ──► snapshot / SQLite / queue
                  │
client CLI ───────┘ (HTTP only; no server imports)
                  │
server observer ──► common/ssh.py ──► ssh stdin ──► node/agent.py (stdlib only)
tools/machine_cli ──► common/registry + ssh ──► node/agent.py (onboard checks)
```

- `common/` has no server/client imports. It owns state directory resolution, machine
  registry/settings schemas, arch mapping, npu-smi parsing and SSH argv.
- `client/` is a thin HTTP CLI (select/count/pick, reserve/follow/queue, status).
- `server/` owns observation, admission/ranking, queue scheduling, HCCL probes, HTTP
  API, machine read API and the dashboard (`server/web/dashboard.html`).
- `node/agent.py` is streamed over SSH stdin and has no dependency on the package or
  local state directory. Container/workdir/model always come from argv/payload.
- `tools/` are local admin commands: machine onboarding registry and service control.

## State directory

Default `%LOCALAPPDATA%\npu-pool` on Windows or `$XDG_STATE_HOME/npu-pool` on POSIX;
override with `NPU_POOL_STATE_DIR`. Nothing in it is tracked by git.

`machines.json` stores host, arch, SSH user/port/jump/identity reference, container,
enabled/preferred/last_resort flags. `settings.json` stores arch workdir/models,
service port and remote lock paths. `config.json` is the dashboard-editable policy
(threshold, preset, host_presets, blacklist, admission, enforcement, queue).

## Single instance

`server/lifecycle.py::InstanceLock` holds an OS exclusive lock on `<state>/service.lock`
before binding the service port, opening the queue DB or starting the sampler. A second
start is idempotent if the matching health endpoint is up; otherwise it exits 2 and never
steals the lock/port. `/health` includes `state_dir_id` so another instance's health
response cannot be mistaken for this one.
