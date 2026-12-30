"""Snapshot-driven admission for retryable reservations. No background poller."""
import json
import math
from ..common.arch import ARCH_MODELS, DEFAULT_ARCH, model_arch

MAX_AGE = 30
QUIET_SECONDS = 60


def fresh(snapshot, now):
    stamp = snapshot.get("time")
    return isinstance(stamp, (int, float)) and 0 <= now - stamp <= MAX_AGE


def ready(snapshot, config, arch, reserved=()):
    blocked = set(config.get("blacklist", ())) | set(reserved)
    overrides = config.get("host_presets", {})
    floor = config.get("min_external_idle_s", 180)
    result = []
    for host, row in snapshot["rows"].items():
        if host in blocked or row.get("arch") != arch:
            continue
        if overrides.get(host, config.get("preset")) == "conservative":
            continue
        if (row.get("eligible") and row.get("known") and not row.get("occupied")
                and not row.get("reserved") and (row.get("external_idle_s") or 0) > floor):
            result.append(host)
    return result


def observe(snapshot, previous, now, reserved=()):
    """Called once on publication. Never count repeated or stale samples."""
    cfg = snapshot["config"]
    result = {}
    stamp = snapshot["time"]
    for arch in ARCH_MODELS:
        n = len(ready(snapshot, cfg, arch, reserved))
        old = (previous or {}).get(arch, {})
        if not 0 <= stamp-old.get("time", stamp) <= MAX_AGE:
            old = {}
        since, relaxed = None, False
        if not cfg.get("dynamic_admission", True):
            reason = "disabled"
        elif not fresh(snapshot, now):
            reason = "stale"
        elif n <= 1:
            reason = "insufficient"
        elif n == 2:
            relaxed = bool(old.get("relaxed"))
            reason = "hold"
        else:
            since = old.get("since")
            if since is None:
                since = stamp
            relaxed = bool(old.get("relaxed")) or stamp-since >= QUIET_SECONDS
            reason = "available" if relaxed else "settling"
        result[arch] = dict(time=stamp, since=since, free=n, relaxed=relaxed,
                            reason=reason, seconds=0 if since is None else stamp-since)
    return result


def retryable(item, now):
    # attempts counts only launches that have already taken place.
    if not item.get("explicit_retry") or not item.get("retry_on_conflict"):
        return False
    if int(item.get("attempts", 0))+1 >= int(item.get("max_attempts", 1)):
        return False
    d = float(item["effective_minutes"])
    if not math.isfinite(d) or d <= 0:
        return False
    return all(item.get(k) is None or now+d*60 < item[k]
               for k in ("expires_at", "stop_at_epoch"))


def architecture(item):
    return model_arch(item.get("model") or ARCH_MODELS[DEFAULT_ARCH]) or DEFAULT_ARCH


def eligible_for(item, hosts):
    only = item.get("only_host")
    excluded = set(json.loads(item.get("exclude_hosts_json") or "[]"))
    return [h for h in hosts if (not only or h == only) and h not in excluded]


def relax(snapshot, config, item, admission, now, reserved, earlier):
    """Return ordered fallback hosts. Caller must recheck the lease and CAS."""
    arch = architecture(item)
    signal = snapshot.get("dynamic", {}).get(arch, {})
    if (not fresh(snapshot, now) or not config.get("dynamic_admission", True)
            or signal.get("time") != snapshot.get("time") or not signal.get("relaxed")
            or admission.get("tier") != "long" or not retryable(item, now)):
        return []
    pool = ready(snapshot, config, arch, reserved)
    if len(pool) < 2:
        return []
    allowed = set(eligible_for(item, pool))
    if any(architecture(q) == arch and eligible_for(q, allowed) for q in earlier):
        return []
    # Preserve the original risk ranking and only lift the two historical gates.
    return [h for h, reasons in admission.get("deferred", {}).items()
            if h in allowed and reasons and all(r.startswith(("busyness=", "risk="))
            and "缺失" not in r for r in reasons)]
