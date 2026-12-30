"""Local producer for the NPU pool. Consumers read the latest completed observation."""
import concurrent.futures
import contextlib
import datetime
import hashlib
import hmac
import json
import logging
from logging.handlers import RotatingFileHandler
import math
import os
import re
import secrets
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import URLError
from urllib.parse import parse_qs, urlparse
from urllib.request import build_opener, ProxyHandler
import zlib

from .dashboard import render
from . import hccl as hccl_mod
from . import queue as queue_mod
from . import dynamic
from .core import (ARCH_MODELS, DEFAULT_ARCH, MODEL, PREFERRED, SOURCE,
                             STARTABLE_CONTAINERS, atomic_write, fits, idle_host,
                             load_host_arch, load_inventory, model_arch, remote, row_arch)

from ..common import registry
from ..common.state import state_dir, repo_root

WORKSPACE = repo_root()
STATE = state_dir()
DB = STATE / "observations.sqlite3"
LATEST = STATE / "latest.json"
PAGE = STATE / "NPU机器池.html"
SERVICE_INFO = STATE / "service.json"
SERVICE_LOCK = STATE / "service.lock"
CONFIG = STATE / "config.json"
API_TOKEN = STATE / "api.token"
PORT = registry.service_port()
ADDRESS = "127.0.0.1"
URL = f"http://127.0.0.1:{PORT}"
PERIOD = 10
STALE = 30
IDLE_GAP_TOLERANCE_S = 300
MIN_EXTERNAL_IDLE_SECONDS = 180
DEFAULT_CONFIG = {"min_external_idle_s": MIN_EXTERNAL_IDLE_SECONDS, "blacklist": []}
ADMISSION_DEFAULTS = {
    "short_task_max_minutes": 10.0,
    "busyness_at_short": 0.55,
    "busyness_at_long": 0.25,
    "long_task_ref_minutes": 60.0,
    "max_conflict_prob": 0.40,
}
PRESET_NAMES = ("conservative", "moderate", "aggressive")
PRESET_LABELS = {"conservative": "保守", "moderate": "一般", "aggressive": "激进"}
PRESET_DEFAULTS = {
    "conservative": {"max_conflict_prob": 0.20, "busyness_at_short": 0.40, "busyness_at_long": 0.12},
    "moderate": {"max_conflict_prob": 0.40, "busyness_at_short": 0.55, "busyness_at_long": 0.25},
    "aggressive": {"max_conflict_prob": 0.60, "busyness_at_short": 0.70, "busyness_at_long": 0.45},
}
DEFAULT_PRESET = "moderate"
MAX_IDLE_SECONDS = 24 * 3600
START_RETRY_INTERVAL = 60
LOCAL_FAULT = re.compile(
    r"^(?:TypeError|NameError|AttributeError|SyntaxError|IndentationError|"
    r"ImportError|ModuleNotFoundError|UnboundLocalError|KeyError|IndexError):")
IDENTITY = "ascend-npu-pool-v1"
LOG = logging.getLogger(IDENTITY)
LOCAL_HTTP = build_opener(ProxyHandler({}))


def pack(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def load_config():
    """Runtime policy: internal idle floor, blacklist, risk preset and admission sections."""
    config = dict(DEFAULT_CONFIG, dynamic_admission=True, blacklist=[], preset=DEFAULT_PRESET, host_presets={},
                  admission=dict(ADMISSION_DEFAULTS),
                  enforcement=dict(queue_mod.ENFORCEMENT_DEFAULTS),
                  queue=dict(queue_mod.QUEUE_DEFAULTS))
    try:
        raw = json.loads(CONFIG.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return config
    if not isinstance(raw, dict):
        return config
    config["dynamic_admission"] = raw.get("dynamic_admission", True) is True
    value = raw.get("min_external_idle_s")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        config["min_external_idle_s"] = int(min(max(value, 0), MAX_IDLE_SECONDS))
    hosts = raw.get("blacklist")
    if isinstance(hosts, list):
        config["blacklist"] = sorted({h for h in hosts if isinstance(h, str)})
    for section, defaults in (("admission", ADMISSION_DEFAULTS),
                              ("enforcement", queue_mod.ENFORCEMENT_DEFAULTS),
                              ("queue", queue_mod.QUEUE_DEFAULTS)):
        config[section] = _merge_section(raw.get(section), defaults)
    preset = raw.get("preset")
    config["preset"] = preset if preset in PRESET_DEFAULTS else DEFAULT_PRESET
    overrides = raw.get("host_presets")
    if isinstance(overrides, dict):
        config["host_presets"] = {
            host: name for host, name in overrides.items()
            if isinstance(host, str) and host and isinstance(name, str) and name in PRESET_DEFAULTS
        }
    return config


def admission_settings(policy):
    """Effective admission settings: admission block overlaid with the selected preset."""
    settings = dict(policy.get("admission") or ADMISSION_DEFAULTS)
    preset = policy.get("preset")
    if preset not in PRESET_DEFAULTS:
        preset = DEFAULT_PRESET
    settings.update(PRESET_DEFAULTS[preset])
    return settings


def preset_profiles(policy):
    base = dict(policy.get("admission") or ADMISSION_DEFAULTS)
    profiles = {}
    for name in PRESET_NAMES:
        merged = dict(base)
        merged.update(PRESET_DEFAULTS[name])
        profiles[name] = dict(merged, label=PRESET_LABELS[name])
    return profiles


def host_preset(policy, host):
    """Effective preemption-tolerance preset for one host (host override > global)."""
    overrides = policy.get("host_presets")
    name = overrides.get(host) if isinstance(overrides, dict) else None
    if name in PRESET_DEFAULTS:
        return name
    preset = policy.get("preset")
    return preset if preset in PRESET_DEFAULTS else DEFAULT_PRESET


def with_preset_fields(snapshot, config):
    """Return a copy of snapshot with global/per-host preset fields refreshed."""
    if not snapshot:
        return None
    updated = dict(snapshot)
    overrides = dict(config.get("host_presets") or {})
    preset = config.get("preset", DEFAULT_PRESET)
    if isinstance(updated.get("config"), dict):
        updated["config"] = dict(updated["config"], preset=preset, host_presets=overrides)
    updated["preset"] = preset
    updated["presets"] = preset_profiles(config)
    updated["host_presets"] = overrides
    rows = {}
    for host, row in (updated.get("rows") or {}).items():
        item = dict(row)
        item["preset_override"] = overrides.get(host)
        item["preset_effective"] = overrides.get(host) or preset
        rows[host] = item
    updated["rows"] = rows
    return updated


def _merge_section(value, defaults):
    result = dict(defaults)
    if not isinstance(value, dict):
        return result
    for key, default in defaults.items():
        candidate = value.get(key)
        if isinstance(default, bool):
            if isinstance(candidate, bool):
                result[key] = candidate
        elif isinstance(default, str):
            if isinstance(candidate, str) and candidate:
                result[key] = candidate
        elif isinstance(candidate, (int, float)) and not isinstance(candidate, bool) and math.isfinite(candidate):
            result[key] = float(candidate) if isinstance(default, float) else int(candidate)
    return result


def save_config(config):
    STATE.mkdir(parents=True, exist_ok=True)
    atomic_write(CONFIG, pack(config))
    return config


def api_token():
    STATE.mkdir(parents=True, exist_ok=True)
    try:
        token = API_TOKEN.read_text(encoding="utf-8").strip()
        if len(token) >= 16:
            return token
    except OSError:
        pass
    token = secrets.token_hex(32)
    atomic_write(API_TOKEN, token.encode("utf-8"))
    return token


def unknown(reason):
    return dict(time=time.time(), known=False, reason=str(reason), container="unknown",
                cards={}, occupied=[], reserved=False, raw="")


def collect(executor, inventory, pending, timeout=PERIOD - 1):
    # Discard late samples. Reusing one in a later tick could dispatch a job
    # using device ownership from before an external workload started.
    for host, job in list(pending.items()):
        if job.done():
            del pending[host]
    current = {}
    for host, container in inventory.items():
        if host not in pending:
            job = executor.submit(remote, host, "query", container=container)
            pending[host] = job
            current[job] = host
    for_host = {}
    complete, _ = concurrent.futures.wait(current, timeout=timeout)
    for job in complete:
        host = current[job]
        del pending[host]
        try:
            for_host[host] = job.result()
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
            for_host[host] = unknown(exc)
    rows = {}
    for host, container in inventory.items():
        row = for_host.get(host)
        if row is None:
            row = unknown("本轮未按时收到 SSH 观测")
        rows[host] = dict(row, container_name=container)
    return rows


def restore_container(host, container):
    try:
        if load_inventory().get(host) != container:
            return
        result = remote(host, "start-container", container=container)
        level = logging.WARNING if result["status"] == "failed" else logging.INFO
        LOG.log(level, "Container start %s %s: %s %s", host, container,
                result["status"], result["reason"])
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        LOG.exception("Container start failed for %s %s", host, container)


def schedule_container_starts(executor, rows, attempts):
    now = time.monotonic()
    targets = {(host, row["container_name"]) for host, row in rows.items()}
    for target in attempts.keys() - targets:
        if attempts[target][1].done():
            del attempts[target]
    for host, row in rows.items():
        if row["container"] not in STARTABLE_CONTAINERS or not idle_host(row):
            continue
        target = (host, row["container_name"])
        last = attempts.get(target)
        if last and (not last[1].done() or now - last[0] < START_RETRY_INTERVAL):
            continue
        attempts[target] = (now, executor.submit(restore_container, *target))


def initialize(db):
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS observations (
            tick INTEGER NOT NULL, host TEXT NOT NULL, measured REAL NOT NULL,
            busy_cards INTEGER, reserved INTEGER NOT NULL, eligible INTEGER NOT NULL,
            external_busy INTEGER,
            PRIMARY KEY(tick, host)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS raw_info (
            tick INTEGER NOT NULL, host TEXT NOT NULL, content BLOB NOT NULL,
            PRIMARY KEY(tick, host)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS interruptions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            lease_id TEXT UNIQUE,
            ts REAL NOT NULL,
            host TEXT NOT NULL,
            project TEXT NOT NULL,
            program TEXT NOT NULL,
            argv TEXT NOT NULL,
            kind TEXT NOT NULL,
            started_at REAL,
            runtime_s REAL,
            expected_minutes REAL,
            busyness_at_start REAL,
            foreign_pids TEXT,
            reason TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_interruptions_ts ON interruptions(ts);
        CREATE INDEX IF NOT EXISTS idx_interruptions_host_ts ON interruptions(host, ts);
    """)
    queue_mod.initialize(db)
    if "external_busy" not in {column[1] for column in db.execute("PRAGMA table_info(observations)")}:
        with db:
            db.execute("BEGIN")
            db.execute("ALTER TABLE observations ADD COLUMN external_busy INTEGER")
            # Earlier samples can prove zero occupation, but a held lease
            # does not say who owned the reported NPU processes.
            db.execute("""
                UPDATE observations SET external_busy = (busy_cards > 0)
                WHERE tick >= (SELECT MAX(tick) FROM observations) - ?
                  AND (busy_cards = 0 OR (reserved = 0 AND busy_cards IS NOT NULL))
            """, (MIN_EXTERNAL_IDLE_SECONDS // PERIOD + 1,))


def write_cycle(db, tick, rows):
    with db:
        for host, row in rows.items():
            valid = row.get("known", False)
            external_busy = int(bool(row.get("external_occupied", row["occupied"]))) if valid else None
            # Historical conflict estimates use instantaneous hardware eligibility.
            db.execute("""
                INSERT OR REPLACE INTO observations
                (tick, host, measured, busy_cards, reserved, eligible, external_busy)
                VALUES (?,?,?,?,?,?,?)
            """, (tick, host, row["time"], len(row["occupied"]) if valid else None,
                        int(row["reserved"]), int(fits(row)), external_busy))
            raw = row.get("raw") or row.get("reason", "")
            db.execute("INSERT OR REPLACE INTO raw_info VALUES(?,?,?)",
                       (tick, host, zlib.compress(raw.encode("utf-8"))))
        db.execute("DELETE FROM raw_info WHERE tick < ?", (tick - 7 * 8640,))
        if tick % 360 == 0:
            db.execute("DELETE FROM interruptions WHERE ts < ?", (time.time() - 90 * 86400,))
            queue_mod.cleanup(db, time.time())


def observation_external_state(busy_cards, reserved, external_busy):
    """Classify one observation row for idle accounting.

    Returns None for a missing sample (idle streak may be bridged), 0/1 for
    external occupancy, or "reset" when a held lease cannot prove external
    idleness (legacy rows without external_busy).
    """
    if busy_cards is None:
        return None
    busy = bool(busy_cards)
    if external_busy is None and busy and reserved:
        return "reset"
    return int(bool(external_busy)) if external_busy is not None else int(busy and not reserved)


def external_idle_seconds(db, tick, min_seconds=MIN_EXTERNAL_IDLE_SECONDS):
    # Report the true consecutive idle streak up to 24h. A confirmed busy
    # sample resets it; a run of missing/unknown samples (SSH jitter) shorter
    # than IDLE_GAP_TOLERANCE_S is bridged and still counted as idle.
    gap_ticks = max(1, IDLE_GAP_TOLERANCE_S // PERIOD)
    streaks = {}
    first_tick = tick - MAX_IDLE_SECONDS // PERIOD
    for sample, host, busy_cards, reserved, external_busy in db.execute("""
        SELECT tick, host, busy_cards, reserved, external_busy FROM observations
        WHERE tick BETWEEN ? AND ? ORDER BY tick, host
    """, (first_tick, tick)):
        hstate = observation_external_state(busy_cards, reserved, external_busy)
        if hstate is None:
            continue
        if hstate != 0:
            streaks.pop(host, None)
            continue
        state = streaks.get(host)
        if state is None or sample - state[1] - 1 > gap_ticks:
            streaks[host] = (sample, sample)
        else:
            streaks[host] = (state[0], sample)
    return {host: min(MAX_IDLE_SECONDS, (tick - start) * PERIOD)
            for host, (start, last) in streaks.items() if last == tick}


def row_is_arch(row, arch):
    if arch is None:
        return True
    return (row.get("arch") or row_arch(row)) == arch


def dispatch_eligible(row, model=None, min_seconds=MIN_EXTERNAL_IDLE_SECONDS):
    return row.get("external_idle_s", 0) > min_seconds and fits(row, model)


def local_fault(rows):
    """Every host failing with the same exception from our own code is a bug, not an outage."""
    if not rows:
        return None
    reasons = set()
    for row in rows.values():
        if row.get("known"):
            return None
        reasons.add((row.get("reason") or "").strip())
    if len(reasons) != 1:
        return None
    reason = reasons.pop()
    return reason if LOCAL_FAULT.match(reason) else None


def report(db, tick, rows):
    # The primary key supports a streaming range scan. One pass feeds both the
    # 10-minute history buckets and the busyness inputs; never scan twice.
    gap_ticks = max(1, IDLE_GAP_TOLERANCE_S // PERIOD)
    history = {}
    totals_24h = {h: [0, 0, 0, 0, 0, 0] for h in rows}
    totals_2h = {h: [0, 0, 0, 0, 0, 0] for h in rows}
    stats = {h: dict(w1=0.0, w1e=0.0, w2=0.0, w2e=0.0, w3_idle=0.0, w3_arr=0.0,
                     arrivals=0, last_arrival=None, prev_tick=None, prev_ext=None,
                     idle_start=None, idle_last=None, valid=0, ext=0, ext_2h=0,
                     valid_2h=0, ext_cards_2h=0.0) for h in rows}
    samples = db.execute("""
        SELECT tick, host, busy_cards, reserved, external_busy FROM observations
        WHERE tick >= ? AND tick <= ? ORDER BY tick, host
    """, (tick - 8641, tick))
    for sample_tick, host, busy_cards, reserved, external_busy in samples:
        if host not in rows:
            continue
        bucket = history.setdefault(sample_tick // 60, {}).setdefault(host, [0, 0, 0, 0, 0, 0])
        busy = bool(busy_cards)
        own = int(busy and reserved and not external_busy)
        values = 1, int(busy_cards is not None), int(busy), busy_cards or 0, own, int(busy) - own
        windows = [bucket]
        if sample_tick > tick - 8640:
            windows.append(totals_24h[host])
        if sample_tick > tick - 720:
            windows.append(totals_2h[host])
        for aggregate in windows:
            for i, value in enumerate(values):
                aggregate[i] += value
        st = stats[host]
        hstate = observation_external_state(busy_cards, reserved, external_busy)
        if hstate is None:
            # Missing sample: keep the idle streak for a short outage.
            st["prev_tick"] = st["prev_ext"] = None
            continue
        if hstate == "reset":
            # A held lease without external_busy cannot prove external idleness.
            st["idle_start"] = st["idle_last"] = None
            st["prev_tick"] = st["prev_ext"] = None
            continue
        ext = hstate
        own_clean = busy and reserved and not ext
        if not own_clean:
            age = (tick - sample_tick) * PERIOD
            w1 = 2.0 ** (-age / 7200.0)
            w2 = 2.0 ** (-age / 43200.0)
            w3 = 2.0 ** (-age / 21600.0)
            st["w1"] += w1
            st["w1e"] += w1 * ext
            st["w2"] += w2
            st["w2e"] += w2 * ext
            st["valid"] += 1
            st["ext"] += ext
            if age < 7200:
                st["valid_2h"] += 1
                st["ext_2h"] += ext
                if ext:
                    st["ext_cards_2h"] += busy_cards
            if ext == 0:
                st["w3_idle"] += w3 * (PERIOD / 3600.0)
            previous_tick, previous_ext = st["prev_tick"], st["prev_ext"]
            if (previous_tick is not None and sample_tick - previous_tick <= 6
                    and previous_ext == 0 and ext == 1
                    and (st["last_arrival"] is None or sample_tick - st["last_arrival"] >= 6)):
                st["arrivals"] += 1
                st["w3_arr"] += w3
                st["last_arrival"] = sample_tick
            st["prev_tick"] = sample_tick
            st["prev_ext"] = ext
        else:
            st["prev_tick"] = sample_tick
            st["prev_ext"] = ext
        if ext != 0:
            st["idle_start"] = st["idle_last"] = None
        else:
            if st["idle_last"] is None or sample_tick - st["idle_last"] - 1 > gap_ticks:
                st["idle_start"] = sample_tick
            st["idle_last"] = sample_tick

    bucket_fields = ("attempts", "valid", "busy", "cards", "self", "ext")
    history = {slot: {host: dict(zip(bucket_fields, values)) for host, values in hosts.items()}
               for slot, hosts in history.items()}

    def usage(totals):
        attempts, valid, busy, cards = totals[:4]
        return dict(samples=valid, busy_samples=busy, attempts=attempts,
                    busy_rate=busy / valid if valid else None,
                    card_rate=cards / (8 * valid) if valid else None)

    def busyness_of(st, idle_s):
        p0, a1, a2 = 0.35, 30.0, 180.0
        r_short = (st["w1e"] + a1 * p0) / (st["w1"] + a1)
        r_day = (st["w2e"] + a2 * p0) / (st["w2"] + a2)
        occ = 0.65 * r_short + 0.35 * r_day
        lam = (st["w3_arr"] + 0.5 * 0.5) / (st["w3_idle"] + 0.5)
        arr = 1.0 - math.exp(-0.5 * lam)
        heat = math.exp(-idle_s / 1800.0)
        total = 0.45 * occ + 0.35 * arr + 0.20 * heat
        detail = dict(occ=round(occ, 4), arr=round(arr, 4), heat=round(heat, 4),
                      r_short=round(r_short, 4), r_day=round(r_day, 4),
                      arrival_rate_per_h=round(lam, 3),
                      ext_transitions_24h=st["arrivals"],
                      ext_busy_rate_2h=round(st["ext_2h"] / st["valid_2h"], 4) if st["valid_2h"] else 0.0,
                      ext_busy_rate_24h=round(st["ext"] / st["valid"], 4) if st["valid"] else 0.0,
                      ext_card_rate_2h=round(st["ext_cards_2h"] / (8 * st["valid_2h"]), 4) if st["valid_2h"] else 1.0)
        return round(total, 4), detail

    config = load_config()
    blacklist = set(config["blacklist"])
    min_seconds = config["min_external_idle_s"]
    host_overrides = config.get("host_presets") or {}
    arch_map = load_host_arch()
    try:
        cluster_data = hccl_mod.load_clusters()
    except (OSError, ValueError, TypeError):
        cluster_data = {"updated": 0, "clusters": []}
    cluster_of = {}
    clusters = []
    for cluster in sorted(cluster_data.get("clusters") or [],
                          key=lambda item: str(item.get("id") or "")):
        members = [h for h in cluster.get("members") or [] if h in rows]
        cid = str(cluster.get("id") or "")
        if not cid or not members:
            continue
        for host in members:
            cluster_of[host] = cid
        clusters.append(dict(id=cid, members=members, size=len(members),
                             updated=(cluster.get("evidence") or {}).get("ts")))
    short_rows = {}
    for host in rows:
        row = {k: v for k, v in rows[host].items() if k != "raw"}
        st = stats[host]
        idle_s = (min(MAX_IDLE_SECONDS, (tick - st["idle_start"]) * PERIOD)
                  if st["idle_last"] == tick and st["idle_start"] is not None else 0)
        busyness, detail = busyness_of(st, idle_s)
        row["usage"] = usage(totals_24h[host])
        row["usage_2h"] = usage(totals_2h[host])
        row["external_idle_s"] = idle_s
        row["busyness"] = busyness
        row["busyness_detail"] = detail
        row["blacklisted"] = host in blacklist
        row["cluster"] = cluster_of.get(host)
        row["preset_override"] = host_overrides.get(host)
        row["preset_effective"] = host_preset(config, host)
        actual_arch = row_arch(row)
        declared_arch = arch_map.get(host, DEFAULT_ARCH)
        row["arch"] = actual_arch or declared_arch
        row["arch_declared"] = declared_arch
        row["arch_model"] = ARCH_MODELS.get(row["arch"])
        row["eligible"] = host not in blacklist and dispatch_eligible(row, min_seconds=min_seconds)
        short_rows[host] = row
    rank = ranked(short_rows, inventory=rows, blacklist=blacklist, min_seconds=min_seconds)
    order = rank + [h for h in rows if h not in rank]
    published = time.time()
    try:
        interruptions = interruptions_summary(db, tick * PERIOD)
    except sqlite3.Error:
        interruptions = dict(windows={}, recent=[], retention_days=90)
    try:
        reservations = queue_mod.reservations_summary(db, tick * PERIOD)
    except sqlite3.Error:
        reservations = dict(counts={}, active=[], recent=[], totals=dict(terminal=0))
    try:
        duration_audit = queue_mod.runs_summary(db, tick * PERIOD)
    except sqlite3.Error:
        duration_audit = dict(windows={}, recent=[])
    return dict(time=tick * PERIOD, completed=published,
                utc=datetime.datetime.fromtimestamp(tick * PERIOD, datetime.timezone.utc).isoformat(),
                generation=tick, sample_interval_s=PERIOD, min_external_idle_s=min_seconds,
                preset=config.get("preset", DEFAULT_PRESET),
                presets=preset_profiles(config),
                host_presets=dict(host_overrides),
                clusters=clusters,
                usage_window_hours=24,
                usage_2h_window_hours=2, model=MODEL,
                arch_models=dict(ARCH_MODELS), default_arch=DEFAULT_ARCH,
                config=config,
                containers={h: row.get("container_name") for h, row in rows.items()},
                mode="本机后台采样", history_ok=True, history=history,
                local_error=local_fault(rows),
                interruptions=interruptions,
                reservations=reservations,
                duration_audit=duration_audit,
                eligible=rank, rows={h: short_rows[h] for h in order})


def forecast_conflicts(snapshot, minutes):
    if minutes is None:
        return None, {}
    from .risk import HISTORY_DAYS, forecast
    details = dict(expected_minutes=minutes, history_days=HISTORY_DAYS)
    try:
        return details, forecast(DB, snapshot["generation"], PERIOD, snapshot["rows"], minutes)
    except (sqlite3.Error, OSError) as exc:
        return dict(details, error=str(exc)), {}


def ranked(rows, model=None, preferred=None, inventory=None, risk=None, blacklist=(), min_seconds=MIN_EXTERNAL_IDLE_SECONDS, arch=None):
    positions = {host: i for i, host in enumerate(load_inventory() if inventory is None else inventory)}
    if preferred is None:
        preferred = registry.preferred_host(arch)
    blocked = set(blacklist)
    def order(host):
        usage_24h = rows[host]["usage"]
        usage_2h = rows[host].get("usage_2h") or usage_24h
        busyness = rows[host].get("busyness")
        if busyness is None:
            busyness = usage_2h["busy_rate"] if usage_2h["busy_rate"] is not None else 1
        ext_card_2h = (rows[host].get("busyness_detail") or {}).get("ext_card_rate_2h")
        if ext_card_2h is None:
            ext_card_2h = usage_2h["card_rate"] if usage_2h["card_rate"] is not None else 1
        if risk:
            probability = risk.get(host, {}).get("probability")
            mix = round(0.6 * probability + 0.4 * busyness, 3) if probability is not None else round(busyness, 3)
            return (host in registry.last_resort_hosts(), probability is None, mix, round(busyness, 3),
                    host != preferred, positions[host])
        return (host in registry.last_resort_hosts(), round(busyness, 3), ext_card_2h,
                -usage_24h["samples"], host != preferred, positions[host])
    return sorted((h for h in positions
                   if h in rows and h not in blocked and row_is_arch(rows[h], arch)
                   and dispatch_eligible(rows[h], model, min_seconds)), key=order)


def admission_thresholds(policy, expected_minutes):
    settings = admission_settings(policy)
    short = float(settings["short_task_max_minutes"])
    # The dashboard threshold is the single idle gate for every task length.
    req_idle = int(policy["min_external_idle_s"])
    ref = float(settings["long_task_ref_minutes"])
    if short > 0 and ref > short and expected_minutes > short:
        frac = min(1.0, math.log(expected_minutes / short) / math.log(ref / short))
    else:
        frac = 1.0
    max_b = (float(settings["busyness_at_short"])
             - (float(settings["busyness_at_short"]) - float(settings["busyness_at_long"])) * frac)
    return dict(req_idle_s=req_idle, max_busyness=round(max_b, 3),
                max_conflict_prob=float(settings["max_conflict_prob"]))


def evaluate_admission(snapshot, expected_minutes, risk=None, policy=None, only=None, exclude=(), arch=None):
    """Decide whether a task of `expected_minutes` may start now on each eligible host."""
    if policy is None:
        policy = load_config()
    settings = admission_settings(policy)
    preset = policy.get("preset") if policy.get("preset") in PRESET_DEFAULTS else DEFAULT_PRESET
    rows = snapshot.get("rows") or {}
    eligible = [h for h in (snapshot.get("eligible") or []) if row_is_arch(rows.get(h) or {}, arch)]
    risk = risk or {}
    exclude = set(exclude or ())
    preset_by_host = {host: host_preset(policy, host) for host in eligible}
    if expected_minutes is None:
        admitted = [h for h in eligible if (not only or h == only) and h not in exclude]
        return dict(expected_minutes=None, tier="unspecified",
                    action="apply" if admitted else "wait",
                    thresholds=None, admitted=admitted, deferred={}, preset=preset, arch=arch,
                    preset_by_host=preset_by_host, thresholds_by_host={},
                    min_external_idle_s=policy["min_external_idle_s"])
    short = float(settings["short_task_max_minutes"])
    if expected_minutes <= short:
        admitted = [h for h in eligible if (not only or h == only) and h not in exclude]
        return dict(expected_minutes=expected_minutes, tier="short",
                    action="apply" if admitted else "wait",
                    thresholds=None, admitted=admitted, deferred={}, preset=preset, arch=arch,
                    preset_by_host=preset_by_host, thresholds_by_host={},
                    min_external_idle_s=policy["min_external_idle_s"])
    thresholds = admission_thresholds(policy, expected_minutes)
    thresholds_by_host = {}
    admitted, deferred = [], {}
    for host in eligible:
        if only and host != only:
            continue
        if host in exclude:
            continue
        host_thresholds = admission_thresholds(dict(policy, preset=preset_by_host[host]),
                                               expected_minutes)
        thresholds_by_host[host] = host_thresholds
        row = rows.get(host, {})
        reasons = []
        idle_s = row.get("external_idle_s", 0) or 0
        if idle_s <= host_thresholds["req_idle_s"]:
            reasons.append(f"idle={idle_s}s<={host_thresholds['req_idle_s']}s")
        busyness = row.get("busyness")
        if busyness is None:
            reasons.append("busyness=缺失")
        elif busyness > host_thresholds["max_busyness"]:
            reasons.append(f"busyness={busyness:.2f}>{host_thresholds['max_busyness']:.2f}")
        estimate = risk.get(host) or {}
        probability = estimate.get("probability")
        if probability is not None and probability > host_thresholds["max_conflict_prob"]:
            reasons.append(f"risk={probability:.0%}>{host_thresholds['max_conflict_prob']:.0%}")
        elif estimate.get("reason") == "beyond_observed_horizon":
            reasons.append("risk=超过7天最长空闲窗口")
        if reasons:
            deferred[host] = reasons
        else:
            admitted.append(host)
    return dict(expected_minutes=expected_minutes, tier="long",
                action="apply" if admitted else "wait",
                thresholds=thresholds, thresholds_by_host=thresholds_by_host,
                admitted=admitted, deferred=deferred, preset=preset, arch=arch,
                preset_by_host=preset_by_host,
                min_external_idle_s=policy["min_external_idle_s"])


def record_interruption(payload):
    """Persist one interruption row. Idempotent on lease_id."""
    host = payload.get("host")
    kind = payload.get("kind")
    if kind not in ("external_conflict", "observer_abort"):
        raise ValueError("kind must be external_conflict or observer_abort")
    if host not in load_inventory():
        raise ValueError(f"unknown host {host!r}")
    lease_id = str(payload.get("lease_id") or "")[:64] or None
    foreign = payload.get("foreign_pids")
    raw_argv = payload.get("argv")
    argv_text = queue_mod.redact_argv(raw_argv) if isinstance(raw_argv, list) else \
        queue_mod.redact_text(str(raw_argv or ""))
    values = (
        lease_id,
        float(payload.get("ts") or time.time()),
        host,
        str(payload.get("project") or "unknown")[:120],
        queue_mod.redact_text(str(payload.get("program") or ""))[:200],
        argv_text[:240],
        kind,
        float(payload["started_at"]) if payload.get("started_at") is not None else None,
        float(payload["runtime_s"]) if payload.get("runtime_s") is not None else None,
        float(payload["expected_minutes"]) if payload.get("expected_minutes") is not None else None,
        float(payload["busyness_at_start"]) if payload.get("busyness_at_start") is not None else None,
        json.dumps(foreign) if foreign is not None else None,
        str(payload.get("reason") or "")[:400],
    )
    insert_sql = """
        INSERT OR IGNORE INTO interruptions
        (lease_id, ts, host, project, program, argv, kind, started_at, runtime_s,
         expected_minutes, busyness_at_start, foreign_pids, reason)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
    """
    with contextlib.closing(sqlite3.connect(DB, timeout=15)) as db:
        try:
            cur = db.execute(insert_sql, values)
        except sqlite3.OperationalError:
            initialize(db)
            cur = db.execute(insert_sql, values)
        db.commit()
    return dict(ok=True, new=cur.rowcount == 1, lease_id=lease_id, host=host, kind=kind)


def interruptions_summary(db, now):
    def _touch(target, prefix, last, loss):
        target[prefix + "loss_s"] += float(loss or 0)
        if last is not None and (target[prefix + "last_ts"] is None or last > target[prefix + "last_ts"]):
            target[prefix + "last_ts"] = last

    windows = {}
    for label, seconds in (("24h", 86400), ("7d", 7 * 86400), ("30d", 30 * 86400)):
        by_host = {}
        total = 0
        for host, project, kind, count, loss, last in db.execute("""
            SELECT host, project, kind, COUNT(*), COALESCE(SUM(runtime_s), 0), MAX(ts)
            FROM interruptions WHERE ts > ? GROUP BY host, project, kind
        """, (now - seconds,)):
            entry = by_host.setdefault(host, dict(count=0, abort=0, loss_s=0.0, abort_loss_s=0.0,
                                                  projects={}, by_project={},
                                                  last_ts=None, abort_last_ts=None))
            key = project or "unknown"
            per_project = entry["by_project"].setdefault(key, dict(
                count=0, abort=0, loss_s=0.0, abort_loss_s=0.0, last_ts=None, abort_last_ts=None))
            if kind == "observer_abort":
                entry["abort"] += count
                _touch(entry, "abort_", last, loss)
                per_project["abort"] += count
                _touch(per_project, "abort_", last, loss)
            else:
                entry["count"] += count
                total += count
                _touch(entry, "", last, loss)
                per_project["count"] += count
                _touch(per_project, "", last, loss)
                if project:
                    entry["projects"][project] = entry["projects"].get(project, 0) + count
        windows[label] = dict(by_host=by_host, total=total)
    recent = []
    for row in db.execute("""
        SELECT ts, host, project, program, argv, kind, runtime_s, expected_minutes,
               busyness_at_start, foreign_pids, reason
        FROM interruptions ORDER BY ts DESC LIMIT 20
    """):
        (ts, host, project, program, argv, kind, runtime_s, expected_minutes,
         busyness, foreign, reason) = row
        recent.append(dict(ts=ts, host=host, project=project, program=program, argv=argv,
                           kind=kind, runtime_s=runtime_s, expected_minutes=expected_minutes,
                           busyness_at_start=busyness, foreign_pids=foreign, reason=reason))
    return dict(windows=windows, recent=recent, retention_days=90)


PROBE_HOST = "192.0.2.10"
PROBE_PORT = 22
RECOVER_COOLDOWN = 60
_last_recover = {"at": 0.0}


def tcp_ok(host=PROBE_HOST, port=PROBE_PORT, timeout=4):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def connected_profiles():
    """RAS entries currently dialed, parsed from `rasdial` (en or zh output)."""
    try:
        result = subprocess.run(["rasdial"], capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        return []
    names, inside = [], False
    for line in result.stdout.splitlines():
        text = line.strip()
        low = text.lower()
        if low.startswith(("connected to", "已连接到")):
            inside = True
            continue
        if inside:
            if not text or low.startswith(("command completed", "命令已完成")):
                break
            names.append(text)
    return names


def recover_vpn(timeout=90):
    """Disconnect stale PPP sessions so the VPN client redials. No elevation needed."""
    started = time.time()
    if tcp_ok():
        return dict(ok=True, action="none", elapsed=0.0, profiles=[], probe=PROBE_HOST)
    if started - _last_recover["at"] < RECOVER_COOLDOWN:
        return dict(ok=False, action="cooldown", elapsed=0.0, profiles=[], probe=PROBE_HOST,
                    reason=f"距上次恢复不足 {RECOVER_COOLDOWN} 秒")
    _last_recover["at"] = started
    profiles = connected_profiles()
    for name in profiles:
        try:
            subprocess.run(["rasdial", name, "/disconnect"], capture_output=True, timeout=20)
        except (OSError, subprocess.TimeoutExpired):
            pass
    while time.time() - started < timeout:
        time.sleep(2)
        if tcp_ok():
            return dict(ok=True, action="redial", elapsed=round(time.time() - started, 1),
                        profiles=profiles, probe=PROBE_HOST)
    return dict(ok=False, action="timeout", elapsed=round(time.time() - started, 1),
                profiles=profiles, probe=PROBE_HOST,
                reason="断开后客户端没有自动重拨；需要时运行 vpn-fix\\fix-vpn.cmd（需 UAC）")

def state_dir_id():
    return hashlib.sha256(str(STATE).encode("utf-8")).hexdigest()[:16]


def read_health():
    try:
        with LOCAL_HTTP.open(URL + "/health", timeout=1.3) as response:
            health = json.load(response)
        if (isinstance(health, dict) and health.get("service") == IDENTITY
                and health.get("workspace") == str(WORKSPACE)
                and health.get("state_dir_id") == state_dir_id()):
            return health
    except (URLError, TimeoutError, ValueError, OSError):
        pass
    return None


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        route = self.path.split("?", 1)[0]
        snapshot, html = self.server.published
        if route == "/health":
            self.reply(200, "application/json", pack(dict(self.server.identity,
                       generation=snapshot.get("generation"), sample_interval_s=PERIOD, cancel_if_queued=1, dynamic_admission_version=1)))
        elif route == "/api/admit":
            if not snapshot:
                self.reply(503, "text/plain", "正在获取首次采样".encode())
                return
            query = parse_qs(urlparse(self.path).query)
            raw = (query.get("expected_minutes") or [None])[0]
            try:
                expected = float(raw) if raw not in (None, "") else None
            except ValueError:
                self.reply(400, "text/plain", b"expected_minutes must be a number")
                return
            if expected is not None and (not math.isfinite(expected) or expected <= 0):
                self.reply(400, "text/plain", b"expected_minutes must be > 0")
                return
            only = (query.get("only") or [None])[0]
            exclude = [h for part in query.get("exclude", ()) for h in part.split(",") if h]
            arch = str((query.get("arch") or [DEFAULT_ARCH])[0] or DEFAULT_ARCH).strip().upper()
            if arch not in ARCH_MODELS:
                self.reply(400, "text/plain", b"arch must be A5 or A3")
                return
            project = (query.get("project") or [None])[0]
            task_key = (query.get("task_key") or [None])[0]
            duration = None
            if expected is not None and (project or task_key):
                policy = load_config()
                short = float((policy.get("admission") or {}).get("short_task_max_minutes", 10))
                with contextlib.closing(sqlite3.connect(DB, timeout=15)) as db:
                    queue_mod.initialize(db)
                    duration = queue_mod.compute_effective_duration(
                        db, project or "unknown", task_key or "generic", expected,
                        policy.get("enforcement") or queue_mod.ENFORCEMENT_DEFAULTS, short)
                    effective = duration["effective_minutes"]
            else:
                effective = expected
            forecast, risk = forecast_conflicts(snapshot, effective) if effective is not None else (None, {})
            policy = load_config()
            ordered = ranked(snapshot["rows"], model=None,
                             inventory=snapshot.get("containers") or snapshot["rows"],
                             risk=(risk or None), blacklist=policy["blacklist"],
                             min_seconds=policy["min_external_idle_s"], arch=arch)
            view = dict(snapshot, eligible=ordered)
            result = evaluate_admission(view, effective, risk=risk, policy=policy,
                                        only=only, exclude=exclude, arch=arch)
            manager = getattr(self.server, "manager", None)
            if manager:
                held = manager.reserved_hosts()
                result["admitted"] = [h for h in result["admitted"] if h not in held]
            result["dynamic_grant"] = False
            if not dynamic.fresh(snapshot, time.time()):
                result["admitted"] = []
                result["stale"] = True
            elif (manager and expected and not result["admitted"] and
                  query.get("retry_on_conflict")==["1"]):
                try:
                    maximum = int(query.get("max_attempts",[policy["queue"]["default_max_attempts"]])[0])
                except (TypeError,ValueError):
                    maximum = 1
                extra = manager.preview_retryable(snapshot,policy,result,arch,only,exclude,maximum,time.time())
                if extra:
                    result.update(dynamic_grant=True, admitted=extra)
                    for host in extra:
                        result["deferred"].pop(host,None)
            result["action"] = "apply" if result["admitted"] else "wait"
            if duration is not None:
                result["duration"] = duration
            if forecast is not None:
                result["conflict_forecast"] = forecast
            self.reply(200, "application/json", pack(result))
        elif route == "/api/runs":
            with contextlib.closing(sqlite3.connect(DB, timeout=15)) as db:
                queue_mod.initialize(db)
                payload = queue_mod.runs_summary(db, time.time())
            self.reply(200, "application/json", pack(payload))
        elif route == "/api/reservations" or route.startswith("/api/reservations/"):
            manager = getattr(self.server, "manager", None)
            if manager is None:
                self.reply(503, "text/plain", b"queue manager not ready")
            elif route == "/api/reservations":
                self.reply(200, "application/json", pack(manager.list()))
            else:
                parts = route.strip("/").split("/")
                rid = parts[2] if len(parts) >= 3 else ""
                if len(parts) >= 4 and parts[3] == "logs":
                    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", rid or ""):
                        self.reply(400, "text/plain", b"invalid reservation id")
                    else:
                        query = parse_qs(urlparse(self.path).query)
                        try:
                            offset = int((query.get("offset") or ["0"])[0] or 0)
                            tail = int((query.get("tail") or ["200"])[0] or 200)
                        except ValueError:
                            self.reply(400, "text/plain", b"invalid offset/tail")
                        else:
                            try:
                                payload = manager.log_text(rid, offset=offset, tail=tail)
                            except ValueError as exc:
                                self.reply(400, "text/plain", str(exc).encode("utf-8"))
                            else:
                                self.reply(200, "application/json", pack(payload))
                else:
                    item = manager.get(rid)
                    if item is None:
                        self.reply(404, "text/plain", b"unknown reservation")
                    else:
                        self.reply(200, "application/json", pack(item))
        elif route == "/api/machines":
            from ..common import registry
            rows = []
            for host, m in registry.load_machines().items():
                ssh = m.get("ssh") or {}
                rows.append(dict(host=host, arch=m.get("arch"), container=m.get("container"),
                                 enabled=m.get("enabled"), preferred=m.get("preferred"),
                                 last_resort=m.get("last_resort"),
                                 ssh=dict(user=ssh.get("user"), port=ssh.get("port"),
                                          jump=bool(ssh.get("jump")), auth=ssh.get("auth"))))
            self.reply(200, "application/json", pack({"machines": rows,
                        "default_arch": registry.load_settings().get("default_arch", DEFAULT_ARCH),
                        "port": registry.service_port()}))
        elif route == "/api/select":
            if not snapshot:
                self.reply(503, "text/plain", "正在获取首次采样".encode())
                return
            from ..common import registry
            query = parse_qs(urlparse(self.path).query)
            policy = load_config()
            arch = str((query.get("arch") or [registry.load_settings().get("default_arch") or DEFAULT_ARCH])[0] or DEFAULT_ARCH).strip().upper()
            if arch not in ARCH_MODELS:
                self.reply(400, "text/plain", b"arch must be A5 or A3")
                return
            only = (query.get("only") or [None])[0]
            exclude = [h for part in query.get("exclude", ()) for h in part.split(",") if h]
            raw = (query.get("expected_minutes") or [None])[0]
            try:
                expected = float(raw) if raw not in (None, "") else None
            except ValueError:
                self.reply(400, "text/plain", b"expected_minutes must be a number")
                return
            if expected is not None and (not math.isfinite(expected) or expected <= 0):
                self.reply(400, "text/plain", b"expected_minutes must be > 0")
                return
            forecast, risk = forecast_conflicts(snapshot, expected) if expected is not None else (None, {})
            ordered = ranked(snapshot["rows"], model=None,
                             inventory=snapshot.get("containers") or snapshot["rows"],
                             risk=(risk or None), blacklist=policy["blacklist"],
                             min_seconds=policy["min_external_idle_s"], arch=arch)
            admission = None
            if expected is not None:
                view = dict(snapshot, eligible=ordered)
                admission = evaluate_admission(view, expected, risk=risk, policy=policy,
                                               only=only, exclude=exclude, arch=arch)
                choices = list(admission.get("admitted") or [])
            else:
                choices = [h for h in ordered if (not only or h == only) and h not in exclude]
            count_raw = (query.get("count") or [None])[0]
            pick_raw = (query.get("pick") or [None])[0]
            rejected = {}
            clusters = hccl_mod.load_clusters().get("clusters", [])
            if count_raw not in (None, ""):
                try:
                    cnt = int(count_raw)
                except ValueError:
                    self.reply(400, "text/plain", b"count must be an integer")
                    return
                picked = hccl_mod.pick(choices, clusters, cnt)
                if not picked:
                    self.reply(200, "application/json", pack(dict(ok=False, arch=arch, hosts=[],
                                choices=choices, error="no eligible same-pool machines")))
                    return
            elif pick_raw not in (None, ""):
                requested = [h.strip() for h in str(pick_raw).split(",") if h.strip()]
                picked, rejected = hccl_mod.pick_explicit(requested, choices, clusters)
                if rejected:
                    self.reply(200, "application/json", pack(dict(ok=False, arch=arch, hosts=[],
                                rejected=rejected, choices=choices, error="pick rejected")))
                    return
            else:
                picked = choices[:1]
            result = dict(ok=bool(picked), arch=arch, hosts=picked, choices=choices,
                          rejected=rejected, conflict_forecast=forecast)
            if admission is not None:
                for key in ("tier", "action", "admitted", "deferred", "thresholds", "thresholds_by_host", "preset_by_host"):
                    result[key] = admission.get(key)
            self.reply(200, "application/json", pack(result))
        elif route in ("/api/latest", "/latest.json") and snapshot:
            query = parse_qs(urlparse(self.path).query)
            after = (query.get("after_generation") or [None])[0]
            if after not in (None, ""):
                try:
                    after_i = int(after)
                except ValueError:
                    self.reply(400, "text/plain", b"after_generation must be an integer")
                    return
                deadline = time.monotonic() + 15
                while snapshot and int(snapshot.get("generation") or 0) <= after_i and time.monotonic() < deadline:
                    time.sleep(0.2)
                    snapshot, html = self.server.published
            self.reply(200, "application/json", pack(snapshot))
        elif route in ("/", "/index.html") and html:
            self.reply(200, "text/html", html)
        elif route in ("/api/latest", "/latest.json", "/", "/index.html"):
            self.reply(503, "text/plain", "正在获取首次采样".encode())
        else:
            self.reply(404, "text/plain", b"Not found")

    def reply(self, status, kind, data):
        self.send_response(status)
        self.send_header("Content-Type", kind + "; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        with contextlib.suppress(ConnectionError, OSError):
            self.wfile.write(data)

    def do_POST(self):
        # Policy edits are accepted from the loopback dashboard only.
        if not str(self.client_address[0]).startswith("127."):
            self.reply(403, "text/plain", b"loopback only")
            return
        if not self._post_guard():
            return
        route = self.path.split("?", 1)[0]
        if route == "/api/recover":
            try:
                self.reply(200, "application/json", pack(recover_vpn()))
            except OSError as exc:
                self.reply(500, "text/plain", str(exc).encode("utf-8"))
            return
        if route == "/api/hccl/probe":
            try:
                from ..common import registry
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length) or b"{}")
                raw_hosts = body.get("hosts") if isinstance(body, dict) else None
                inv = registry.load_inventory()
                if raw_hosts:
                    hosts = [h.strip() for h in (raw_hosts.split(",") if isinstance(raw_hosts, str) else raw_hosts) if h.strip() in inv]
                    full = False
                else:
                    hosts = list(inv)
                    full = True
                if not hosts:
                    raise ValueError("no known hosts to probe")
                clusters = hccl_mod.load_clusters().get("clusters", [])
                notes = []
                if full:
                    clusters, notes = hccl_mod.build_clusters(hosts)
                else:
                    free = hccl_mod.free_devices(hccl_mod.current_snapshot())
                    for host in hosts:
                        if not free.get(host):
                            notes.append(dict(host=host, cluster="-", members=[], ok=False, skipped=True, reason="busy-host"))
                            continue
                        cluster, evidence, reason = hccl_mod.assign(host, clusters)
                        if cluster is None:
                            notes.append(dict(host=host, cluster="-", members=[], ok=False, skipped=False, reason=reason))
                        else:
                            notes.append(dict(host=host, cluster=cluster["id"], members=cluster["members"], ok=True, skipped=False, reason=reason))
                hccl_mod.save_clusters({"clusters": clusters})
                self.reply(200, "application/json", pack({"clusters": clusters, "notes": notes}))
            except (ValueError, TypeError, OSError, RuntimeError) as exc:
                self.reply(400, "text/plain", str(exc).encode("utf-8"))
            return
        if route == "/api/interruptions":
            try:
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length) or b"{}")
                self.reply(200, "application/json", pack(record_interruption(body)))
            except (ValueError, TypeError, OSError, sqlite3.Error) as exc:
                self.reply(400, "text/plain", str(exc).encode("utf-8"))
            return
        if route == "/api/runs":
            try:
                body = self._body()
                if body.get("argv") is not None:
                    body["argv"] = (queue_mod.redact_argv(body["argv"])
                                    if isinstance(body["argv"], list)
                                    else queue_mod.redact_text(str(body["argv"])))
                policy = load_config()
                short = float((policy.get("admission") or {}).get("short_task_max_minutes", 10))
                with contextlib.closing(sqlite3.connect(DB, timeout=15)) as db:
                    queue_mod.initialize(db)
                    result = queue_mod.record_run(db, body, short_max=short)
                self.reply(200, "application/json", pack(result))
            except (ValueError, TypeError, OSError, sqlite3.Error) as exc:
                self.reply(400, "text/plain", str(exc).encode("utf-8"))
            return
        if route == "/api/dispatch/prepare":
            try:
                result = self._prepare(self._body())
                self.reply(200, "application/json", pack(result))
            except (ValueError, TypeError, OSError, sqlite3.Error) as exc:
                self.reply(400, "text/plain", str(exc).encode("utf-8"))
            return
        if route == "/api/preset":
            try:
                body = self._body()
                if not isinstance(body, dict):
                    raise ValueError("json object required")
                name = body.get("preset")
                if name not in PRESET_DEFAULTS:
                    raise ValueError("preset must be one of conservative/moderate/aggressive")
                config = load_config()
                config["preset"] = name
                save_config(config)
                LOG.info("Preset updated from dashboard: %s", name)
                profiles = preset_profiles(config)
                snapshot, html = self.server.published
                updated = None
                if snapshot:
                    updated = with_preset_fields(snapshot, config)
                    self.server.published = (updated, html)
                    manager = getattr(self.server, "manager", None)
                    if manager is not None and hasattr(manager, "notify_snapshot"):
                        with contextlib.suppress(Exception):
                            manager.notify_snapshot(updated)
                self.reply(200, "application/json", pack({"preset": name, "profiles": profiles}))
            except (ValueError, TypeError, OSError) as exc:
                self.reply(400, "text/plain", str(exc).encode("utf-8"))
            return
        if route == "/api/host-preset":
            try:
                body = self._body()
                if not isinstance(body, dict):
                    raise ValueError("json object required")
                host = body.get("host")
                if not isinstance(host, str) or not host.strip():
                    raise ValueError("host is required")
                host = host.strip()
                raw_name = body.get("preset")
                if raw_name in (None, "", "global", "inherit"):
                    name = None
                elif raw_name in PRESET_DEFAULTS:
                    name = raw_name
                else:
                    raise ValueError("preset must be global/conservative/moderate/aggressive")
                snapshot, html = self.server.published
                known = set((snapshot or {}).get("rows") or {})
                if not known:
                    try:
                        known = set(load_inventory().keys())
                    except (OSError, ValueError, TypeError):
                        known = set()
                if host not in known:
                    raise ValueError("unknown host")
                config = load_config()
                overrides = dict(config.get("host_presets") or {})
                if name is None:
                    overrides.pop(host, None)
                else:
                    overrides[host] = name
                config["host_presets"] = overrides
                save_config(config)
                LOG.info("Host preset updated from dashboard: %s -> %s", host, name or "global")
                updated = None
                if snapshot:
                    updated = with_preset_fields(snapshot, config)
                    self.server.published = (updated, html)
                    manager = getattr(self.server, "manager", None)
                    if manager is not None and hasattr(manager, "notify_snapshot"):
                        with contextlib.suppress(Exception):
                            manager.notify_snapshot(updated)
                self.reply(200, "application/json", pack({
                    "host": host, "preset": name or "global",
                    "host_presets": overrides, "profiles": preset_profiles(config)}))
            except (ValueError, TypeError, OSError) as exc:
                self.reply(400, "text/plain", str(exc).encode("utf-8"))
            return
        if route == "/api/reservations" or route.startswith("/api/reservations/"):
            if not self._token_ok():
                self.reply(403, "text/plain", b"bad or missing X-NPU-Pool-Token")
                return
            manager = getattr(self.server, "manager", None)
            if manager is None:
                self.reply(503, "text/plain", b"queue manager not ready")
                return
            parts = route.strip("/").split("/")
            if route == "/api/reservations":
                try:
                    result = manager.submit(self._body())
                    if result.get("existing"):
                        self.reply(200, "application/json", pack(result))
                    else:
                        self.reply(201, "application/json", pack(result))
                except queue_mod.DuplicateReservation as exc:
                    self.reply(409, "text/plain", str(exc).encode("utf-8"))
                except (ValueError, TypeError, OSError, sqlite3.Error) as exc:
                    self.reply(400, "text/plain", str(exc).encode("utf-8"))
                return
            if len(parts) == 4 and parts[3] == "cancel-if-queued":
                try:
                    result = manager.cancel_if_queued(parts[2], self._body())
                    self.reply(200, "application/json", pack(result))
                except (ValueError, TypeError, sqlite3.Error) as exc:
                    self.reply(409, "text/plain", str(exc).encode("utf-8"))
                return
            if len(parts) >= 4 and parts[3] == "cancel":
                try:
                    result = manager.cancel(parts[2])
                    self.reply(200, "application/json", pack(result))
                except ValueError as exc:
                    self.reply(404, "text/plain", str(exc).encode("utf-8"))
                return
            self.reply(404, "text/plain", b"Not found")
            return
        if route not in ("/api/config", "/api/blacklist"):
            self.reply(404, "text/plain", b"Not found")
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}")
            config = load_config()
            if route == "/api/config":
                if "dynamic_admission" in body:
                    if type(body["dynamic_admission"]) is not bool:
                        raise ValueError("dynamic_admission must be boolean")
                    config["dynamic_admission"] = body["dynamic_admission"]
                value = body.get("min_external_idle_s",config["min_external_idle_s"] if "dynamic_admission" in body else None)
                if not isinstance(value, (int, float)) or isinstance(value, bool):
                    raise ValueError("min_external_idle_s must be a number")
                config["min_external_idle_s"] = int(min(max(value, 0), MAX_IDLE_SECONDS))
            else:
                host = body.get("host")
                hosts = load_inventory()
                if host not in hosts:
                    raise ValueError(f"unknown host {host!r}")
                blocked = set(config["blacklist"])
                if body.get("blocked", True):
                    blocked.add(host)
                else:
                    blocked.discard(host)
                config["blacklist"] = sorted(blocked)
            save_config(config)
            LOG.info("Config updated from dashboard: %s", config)
            self.reply(200, "application/json", pack(config))
        except (ValueError, TypeError, OSError) as exc:
            self.reply(400, "text/plain", str(exc).encode("utf-8"))

    def _body(self):
        length = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(length) or b"{}")

    def _post_guard(self):
        host = (self.headers.get("Host") or "").split(",")[0].strip().lower()
        if host not in ("127.0.0.1:18868", "localhost:18868"):
            self.reply(403, "text/plain", b"bad host")
            return False
        origin = self.headers.get("Origin")
        if origin is not None and origin.strip().lower() not in ("http://127.0.0.1:18868", "http://localhost:18868"):
            self.reply(403, "text/plain", b"bad origin")
            return False
        referer = self.headers.get("Referer")
        if referer is not None and not referer.strip().lower().startswith(
                ("http://127.0.0.1:18868/", "http://localhost:18868/")):
            self.reply(403, "text/plain", b"bad referer")
            return False
        kind = (self.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        if kind != "application/json":
            self.reply(415, "text/plain", b"application/json required")
            return False
        return True

    def _token_ok(self):
        return hmac.compare_digest(self.headers.get("X-NPU-Pool-Token") or "", api_token())

    def _prepare(self, body):
        project = str(body.get("project") or "unknown")
        argv = body.get("argv") or []
        arch = str(body.get("arch") or DEFAULT_ARCH).strip().upper()
        if arch not in ARCH_MODELS:
            raise ValueError("arch must be A5 or A3")
        declared = body.get("expected_minutes")
        if declared is None:
            raise ValueError("expected_minutes is required")
        declared = float(declared)
        policy = load_config()
        enforcement = policy.get("enforcement") or queue_mod.ENFORCEMENT_DEFAULTS
        short = float((policy.get("admission") or {}).get("short_task_max_minutes", 10))
        if not math.isfinite(declared) or declared <= 0 or declared > float(enforcement.get("max_expected_minutes", 1440)):
            raise ValueError("expected_minutes must be within (0, max_expected_minutes]")
        task_key = queue_mod.derive_task_key(argv, body.get("task_key"))
        with contextlib.closing(sqlite3.connect(DB, timeout=15)) as db:
            queue_mod.initialize(db)
            duration = queue_mod.compute_effective_duration(db, project, task_key, declared,
                                                            enforcement, short)
        snapshot = self.server.published[0]
        if not snapshot:
            raise ValueError("no snapshot yet")
        forecast, risk = forecast_conflicts(snapshot, duration["effective_minutes"])
        ordered = ranked(snapshot["rows"], model=None,
                         inventory=snapshot.get("containers") or snapshot["rows"],
                         risk=(risk or None), blacklist=policy["blacklist"],
                         min_seconds=policy["min_external_idle_s"], arch=arch)
        manager = getattr(self.server, "manager", None)
        blocked_hosts = (manager.reserved_hosts()
                         if manager is not None and hasattr(manager, "reserved_hosts") else set())
        view = dict(snapshot, eligible=[h for h in ordered if h not in blocked_hosts])
        admission = evaluate_admission(view, duration["effective_minutes"], risk=risk, policy=policy,
                                       only=body.get("only"), exclude=body.get("exclude") or [], arch=arch)
        return dict(duration, tier=admission.get("tier"), action=admission.get("action"),
                    admitted=admission.get("admitted"), deferred=admission.get("deferred"),
                    thresholds=admission.get("thresholds"),
                    thresholds_by_host=admission.get("thresholds_by_host"),
                    task_key=task_key,
                    arch=arch,
                    preset=policy.get("preset", DEFAULT_PRESET),
                    preset_by_host=admission.get("preset_by_host"),
                    program=queue_mod.program_name(argv), argv_redacted=queue_mod.redact_argv(argv))

    def log_message(self, fmt, *args):
        pass


class LocalServer(ThreadingHTTPServer):
    def server_bind(self):
        if os.name == "nt":
            self.allow_reuse_address = False
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


def publish_snapshot(http, snapshot):
    manager = getattr(http, "manager", None)
    try:
        reserved = manager.reserved_hosts() if manager else ()
        snapshot["dynamic"] = dynamic.observe(snapshot, http.published[0].get("dynamic"),time.time(),reserved)
    except (sqlite3.Error, ValueError, KeyError, TypeError, OSError):
        LOG.exception("Cannot determine load, keeping standard admission")
        snapshot["dynamic"] = {}
    http.published = (snapshot, http.published[1])
    try:
        atomic_write(LATEST, pack(snapshot))
    except OSError:
        LOG.exception("Cannot update %s", LATEST)
    try:
        html = render(snapshot).encode("utf-8")
        http.published = (snapshot, html)
        atomic_write(PAGE, html)
    except (OSError, ValueError):
        LOG.exception("Cannot update %s", PAGE)
    manager = getattr(http, "manager", None)
    if manager is not None:
        with contextlib.suppress(Exception):
            manager.notify_snapshot(snapshot)


def serve():
    STATE.mkdir(parents=True, exist_ok=True)
    handler = RotatingFileHandler(STATE / "service.log", maxBytes=1_000_000,
                                  backupCount=3, encoding="utf-8")
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    LOG.addHandler(handler)
    LOG.setLevel(logging.INFO)
    from .lifecycle import InstanceLock
    lock = InstanceLock()
    if not lock.acquire():
        owner = lock.owner()
        health = read_health()
        if health:
            print(f"NPU pool service already running pid={health.get('pid')} url={URL}", flush=True)
            return 0
        LOG.error("Another service instance holds %s: %s", lock.path, owner)
        print(f"NPU pool service lock is held by another instance: {owner}", flush=True)
        return 2
    lock.write_owner(dict(pid=os.getpid(), started=time.time(), port=PORT,
                          workspace=str(WORKSPACE), state_dir=str(STATE), state_dir_id=state_dir_id()))
    try:
        http = LocalServer((ADDRESS, PORT), Handler)
    except OSError as exc:
        lock.release()
        if read_health():
            return 0
        LOG.error("Cannot bind %s: %s", URL, exc)
        print(f"Cannot bind {URL}: {exc} (port may belong to another pool instance)", flush=True)
        return 2
    identity = dict(service=IDENTITY, pid=os.getpid(), workspace=str(WORKSPACE),
                    state_dir_id=state_dir_id(), started=time.time(), url=URL)
    http.identity = identity
    http.published = ({}, b"")
    api_token()
    with contextlib.closing(sqlite3.connect(DB, timeout=15)) as schema_db:
        initialize(schema_db)
    manager = queue_mod.ReservationManager(DB, load_config, lambda: http.published[0],
                                           evaluate_admission, forecast_conflicts,
                                           rank=ranked,
                                           logger=lambda message: LOG.warning("%s", message))
    http.manager = manager
    atomic_write(SERVICE_INFO, pack(identity))
    threading.Thread(target=http.serve_forever, daemon=True).start()
    manager.start()
    LOG.info("Started PID %s, %ss period, %s", os.getpid(), PERIOD, URL)
    try:
        with (contextlib.closing(sqlite3.connect(DB, timeout=15)) as db,
              concurrent.futures.ThreadPoolExecutor(max_workers=max(16, len(load_inventory()))) as observers,
              concurrent.futures.ThreadPoolExecutor(max_workers=4) as starters):
            initialize(db)
            last_tick = -1
            attempts = {}
            pending = {}
            while True:
                now = time.time()
                tick = int(now // PERIOD)
                if tick == last_tick:
                    time.sleep(max(0.05, (tick + 1) * PERIOD - now))
                    continue
                last_tick = tick
                try:
                    inventory = load_inventory()
                    rows = collect(observers, inventory, pending)
                    collected = time.monotonic()
                    write_cycle(db, tick, rows)
                    snapshot = report(db, tick, rows)
                    publish_snapshot(http, snapshot)
                    elapsed = time.monotonic() - collected
                    if elapsed >= PERIOD:
                        LOG.warning("Observation %s took %.1fs to store and publish", tick, elapsed)
                    schedule_container_starts(starters, rows, attempts)
                except Exception:
                    LOG.exception("Observation %s failed", tick)
    finally:
        with contextlib.suppress(Exception):
            manager.stop()
        http.shutdown()
        http.server_close()
        LOG.info("Stopped PID %s", os.getpid())


def ensure_service():
    health = read_health()
    if health:
        return health
    STATE.mkdir(parents=True, exist_ok=True)
    python = Path(sys.executable)
    flags = 0
    if os.name == "nt":
        windowless = python.with_name("pythonw.exe")
        if windowless.is_file():
            python = windowless
        flags = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP
    subprocess.Popen([str(python), str(Path(__file__).with_name("main.py")), "--serve"], cwd=WORKSPACE,
                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                     creationflags=flags, start_new_session=os.name != "nt", close_fds=True)
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        health = read_health()
        if health:
            return health
        time.sleep(0.2)
    raise RuntimeError(f"本机观测服务未能在 {URL} 启动，请查看 {STATE / 'service.log'}")


def cached(after=None):
    # Ignore earlier instances' snapshots at startup. The TCP endpoint belongs to
    # this workspace and only publishes complete observation cycles for its inventory.
    ensure_service()
    deadline = time.monotonic() + STALE
    while time.monotonic() < deadline:
        try:
            with LOCAL_HTTP.open(URL + "/api/latest", timeout=2) as response:
                snap = json.load(response)
            if (time.time() - snap["time"] <= STALE and
                    (after is None or snap["generation"] > after)):
                return snap
        except (URLError, TimeoutError, ValueError, KeyError, OSError):
            if not read_health():
                ensure_service()
        time.sleep(0.35)
    raise RuntimeError("本机服务 30 秒内未发布新鲜的观测数据，暂不分配 NPU")


def export_raw(rep, directory):
    path = Path(directory) / str(rep["generation"])
    path.mkdir(parents=True, exist_ok=True)
    atomic_write(path / "pool.json", pack(rep))
    with contextlib.closing(sqlite3.connect(DB.as_uri() + "?mode=ro", uri=True)) as db:
        for host, content in db.execute("SELECT host, content FROM raw_info WHERE tick=?",
                                        (rep["generation"],)):
            atomic_write(path / (host + ".txt"), zlib.decompress(content))
