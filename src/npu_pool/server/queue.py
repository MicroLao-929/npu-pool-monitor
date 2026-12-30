"""Persistent reservation queue and run-duration enforcement for the NPU pool."""
import contextlib
import hashlib
import json
import math
import os
from pathlib import Path
import posixpath
import re
import shutil
import sqlite3
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from . import dynamic
from ..common.arch import ARCH_MODELS, DEFAULT_ARCH, model_arch
from ..common import registry
from ..common.state import state_dir

STATE = state_dir()
LOGS = STATE / "logs"
RESULTS = STATE / "results"
API_TOKEN = STATE / "api.token"

ENFORCEMENT_DEFAULTS = {
    "mode": "enforce",
    "require_expected_minutes": True,
    "max_expected_minutes": 1440.0,
    "allow_fallback_bypass": False,
    "history_window_days": 30,
    "history_max_samples": 20,
    "history_min_samples": 3,
    "history_quantile": 0.80,
    "short_hard_cap_max_minutes": 15.0,
    "hard_cap_ratio": 1.5,
    "short_grace_minutes": 3.0,
    "long_grace_minutes": 10.0,
    "ref_long_grace_minutes": 30.0,
    "penalty_window_days": 7,
    "penalty_warn_count": 2,
    "penalty_strict_count": 3,
}
QUEUE_DEFAULTS = {
    "enabled": True,
    "default_max_wait_minutes": 1440.0,
    "max_concurrent_total": 4,
    "max_concurrent_per_project": 2,
    "default_max_attempts": 3,
    "admitted_timeout_s": 45,
    "starvation_aging_minutes": 30,
    "starvation_reserve_eta_minutes": 10,
    "avoid_host_cooldown_s": 600,
    "retention_days": 30,
    "runs_retention_days": 90,
    "max_log_bytes": 50 * 1024 * 1024,
}
ACTIVE_STATUSES = ("admitted", "running")
TERMINAL_STATUSES = ("done", "failed", "expired", "cancelled")
SECRET_KEY = re.compile(r"(?i)(password|passwd|pwd|secret|token|api[_-]?key|auth|credential)")
URL_CREDENTIAL = re.compile(r"://[^/\s:@]+:[^/\s@]+@")

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    lease_id TEXT UNIQUE NOT NULL,
    reservation_id TEXT,
    attempt INTEGER NOT NULL DEFAULT 1,
    host TEXT NOT NULL,
    project TEXT NOT NULL,
    task_key TEXT NOT NULL,
    program TEXT NOT NULL,
    argv_redacted TEXT NOT NULL,
    declared_minutes REAL NOT NULL,
    effective_minutes REAL NOT NULL,
    hard_cap_minutes REAL NOT NULL,
    admission_tier TEXT NOT NULL,
    penalty_multiplier REAL NOT NULL DEFAULT 1.0,
    hist_floor_minutes REAL,
    busyness_at_start REAL,
    idle_s_at_start INTEGER,
    started_at REAL NOT NULL,
    ended_at REAL,
    runtime_s REAL,
    exit_code INTEGER,
    outcome TEXT NOT NULL,
    overrun_ratio REAL,
    violation_level TEXT NOT NULL DEFAULT 'none',
    reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_runs_proj_task ON runs(project, task_key, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_runs_proj_viol ON runs(project, violation_level, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_runs_res ON runs(reservation_id);
CREATE INDEX IF NOT EXISTS idx_runs_started ON runs(started_at DESC);
CREATE TABLE IF NOT EXISTS reservations (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT UNIQUE,
    dedupe_hash TEXT,
    status TEXT NOT NULL,
    project TEXT NOT NULL,
    task_key TEXT NOT NULL,
    program TEXT NOT NULL,
    argv_json TEXT,
    resume_argv_json TEXT,
    argv_redacted TEXT NOT NULL,
    workdir TEXT NOT NULL DEFAULT '/mnt/share/<user>',
    declared_minutes REAL NOT NULL,
    effective_minutes REAL NOT NULL,
    hard_cap_minutes REAL NOT NULL,
    only_host TEXT,
    exclude_hosts_json TEXT NOT NULL DEFAULT '[]',
    preferred_host TEXT,
    model TEXT NOT NULL DEFAULT 'Ascend950DT',
    retry_on_conflict INTEGER NOT NULL DEFAULT 1,
    retry_on_failure INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    expires_at REAL,
    stop_at_epoch REAL,
    admitted_at REAL,
    started_at REAL,
    finished_at REAL,
    assigned_host TEXT,
    current_lease_id TEXT,
    last_exit_code INTEGER,
    last_outcome TEXT,
    wait_reason TEXT,
    avoid_hosts_json TEXT NOT NULL DEFAULT '{}',
    log_path TEXT,
    result_path TEXT,
    revoked INTEGER NOT NULL DEFAULT 0,
    penalty_multiplier REAL NOT NULL DEFAULT 1.0,
    hist_floor_minutes REAL
);
CREATE INDEX IF NOT EXISTS idx_res_status_created ON reservations(status, created_at ASC);
CREATE INDEX IF NOT EXISTS idx_res_proj_status ON reservations(project, status);
CREATE INDEX IF NOT EXISTS idx_res_finished ON reservations(finished_at);
"""


def initialize(db):
    db.executescript(SCHEMA)
    columns = {row[1] for row in db.execute("PRAGMA table_info(reservations)")}
    for name, ddl in (("penalty_multiplier", "REAL NOT NULL DEFAULT 1.0"),
                      ("hist_floor_minutes", "REAL")):
        if name not in columns:
            db.execute(f"ALTER TABLE reservations ADD COLUMN {name} {ddl}")
    for name in ("explicit_retry", "dynamic_grant"):
        if name not in columns:
            db.execute(f"ALTER TABLE reservations ADD COLUMN {name} INTEGER NOT NULL DEFAULT 0")
    if "queue_revision" not in columns:
        db.execute("ALTER TABLE reservations ADD COLUMN queue_revision INTEGER NOT NULL DEFAULT 1")
    db.executescript("""
    CREATE TRIGGER IF NOT EXISTS reservation_requeued_v1
      AFTER UPDATE OF status ON reservations
      WHEN NEW.status='queued' AND OLD.status!='queued'
      BEGIN
        UPDATE reservations SET queue_revision=OLD.queue_revision+1 WHERE id=NEW.id;
      END;
    CREATE TABLE IF NOT EXISTS conditional_revocations (
        request_id TEXT PRIMARY KEY, binding TEXT NOT NULL,
        receipt TEXT NOT NULL, created REAL NOT NULL
    );
    """)
    db.commit()


def cleanup(db, now):
    with contextlib.suppress(Exception):
        if db.execute("SELECT 1 FROM runs WHERE started_at < ? LIMIT 1", (now - 90 * 86400,)).fetchone():
            db.execute("DELETE FROM runs WHERE started_at < ?", (now - 90 * 86400,))
    with contextlib.suppress(Exception):
        if db.execute("SELECT 1 FROM reservations WHERE finished_at IS NOT NULL AND finished_at < ? LIMIT 1",
                      (now - 30 * 86400,)).fetchone():
            old = [r[0] for r in db.execute(
                "SELECT id FROM reservations WHERE finished_at IS NOT NULL AND finished_at < ?",
                (now - 30 * 86400,))]
            db.execute("DELETE FROM reservations WHERE finished_at IS NOT NULL AND finished_at < ?",
                       (now - 30 * 86400,))
            for rid in old:
                for path in (LOGS / f"{rid}.log", RESULTS / f"{rid}.json"):
                    with contextlib.suppress(OSError):
                        path.unlink()
    db.commit()


def redact_argv(argv):
    parts = [str(a) for a in (argv or ())]
    out = []
    skip_next = False
    for part in parts:
        if skip_next:
            out.append("***")
            skip_next = False
            continue
        part = URL_CREDENTIAL.sub("://***@", part)
        if SECRET_KEY.search(part):
            if "=" in part:
                key, _, _ = part.partition("=")
                out.append(key + "=***")
            elif part.startswith("-") and not any(ch.isspace() for ch in part):
                out.append(part)
                skip_next = True
            else:
                out.append("***")
        else:
            out.append(part)
    return " ".join(out)[:240]


def redact_text(text):
    """Redact a pre-joined argv string."""
    return redact_argv(str(text or "").split())


GENERIC_NAMES = {"bash", "sh", "python", "python3", "python3.11", "python3.12", "docker", "unknown"}


def derive_task_key(argv, explicit=None):
    if explicit:
        return str(explicit)[:120]
    args = [str(a) for a in (argv or ()) if a]
    return _key_from_tokens(args)


def _strip_shell_prefix(command):
    command = str(command or "").strip()
    for _ in range(8):
        command = command.lstrip(" \t")
        if not command:
            break
        match = re.match(r"^(?:cd|source|\.)\s+\S+\s*(?:&&\s*)?", command)
        if match:
            command = command[match.end():]
            continue
        match = re.match(r"^(?:export|set)\s+(?-i:[A-Za-z_][A-Za-z0-9_]*=\S*)\s*(?:&&\s*)?", command)
        if match:
            command = command[match.end():]
            continue
        match = re.match(r"^[A-Za-z_][A-Za-z0-9_]*=\S*\s*", command)
        if match:
            command = command[match.end():]
            continue
        break
    return command


def _key_from_tokens(args):
    if not args:
        return "generic"
    first = Path(args[0]).name
    index = 1 if first in GENERIC_NAMES else 0
    if first in ("python", "python3", "python3.11", "python3.12"):
        while index < len(args) and args[index].startswith("-"):
            if args[index] in ("-c", "-"):
                return "generic"
            if args[index] == "-m":
                module = args[index + 1] if index + 1 < len(args) else ""
                return Path(module).name if module else "generic"
            index += 1
    while index < len(args) and args[index].startswith("-"):
        index += 1
    if index >= len(args):
        return "generic"
    token = args[index]
    if first in ("bash", "sh"):
        command = _strip_shell_prefix(token)
        if not command:
            return "generic"
        inner = command.split()[0]
        if Path(inner).name in GENERIC_NAMES:
            return _key_from_tokens(command.split()[:4])
        token = command.split("&&")[0].split(";")[0].split()[0]
    name = Path(token).name
    if not name or name in GENERIC_NAMES or SECRET_KEY.search(name) or "=" in name or URL_CREDENTIAL.search(name):
        return "generic"
    return name


def program_name(argv):
    args = [str(a) for a in (argv or ()) if a]
    if not args:
        return "unknown"
    index = 1 if Path(args[0]).name in GENERIC_NAMES else 0
    while index < len(args) and args[index].startswith("-"):
        index += 1
    if index >= len(args):
        return Path(args[0]).name
    if Path(args[0]).name in ("bash", "sh"):
        tokens = _strip_shell_prefix(args[index]).split()
        if not tokens:
            return "unknown"
        key = _key_from_tokens(tokens[:4])
        if key and key != "generic":
            return key
        head = tokens[0]
        if SECRET_KEY.search(head) or "=" in head or URL_CREDENTIAL.search(head):
            return "unknown"
        return Path(head).name or "unknown"
    token = str(args[index])
    if SECRET_KEY.search(token) or "=" in token or URL_CREDENTIAL.search(token):
        return "unknown"
    return Path(token).name or "unknown"


def percentile(values, q):
    ordered = sorted(values)
    if not ordered:
        return None
    if len(ordered) == 1:
        return ordered[0]
    pos = (len(ordered) - 1) * q
    low = int(math.floor(pos))
    high = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (pos - low)


def penalty_state(db, project, now, enforcement):
    window = int(enforcement.get("penalty_window_days", 7)) * 86400
    severe = 0
    clean_streak = 0
    for outcome, level in db.execute("""
        SELECT outcome, violation_level FROM runs
        WHERE project=? AND started_at > ?
          AND outcome NOT IN ('running','external_conflict','observer_abort',
                              'service_restarted','cancelled','stopped')
        ORDER BY started_at DESC, id DESC
    """, (project, now - window)):
        if outcome == "done" and level == "none":
            clean_streak += 1
            if clean_streak >= 5:
                break
            continue
        clean_streak = 0
        if level == "severe":
            severe += 1
    if severe >= int(enforcement.get("penalty_strict_count", 3)):
        return 1.5, True, severe
    if severe >= int(enforcement.get("penalty_warn_count", 2)):
        return 1.25, False, severe
    return 1.0, False, severe


def hard_cap_for(effective_minutes, enforcement, short_max):
    ratio = float(enforcement.get("hard_cap_ratio", 1.5))
    if effective_minutes <= short_max:
        cap = max(effective_minutes * ratio, effective_minutes + float(enforcement.get("short_grace_minutes", 3)))
        cap = min(cap, float(enforcement.get("short_hard_cap_max_minutes", 15)))
    elif effective_minutes < 60:
        cap = max(effective_minutes * ratio, effective_minutes + float(enforcement.get("long_grace_minutes", 10)))
    else:
        cap = max(effective_minutes * ratio,
                  effective_minutes + float(enforcement.get("ref_long_grace_minutes", 30)))
    return round(cap, 2)


def compute_effective_duration(db, project, task_key, declared_minutes, enforcement=None, short_max=10.0, now=None):
    enforcement = enforcement or ENFORCEMENT_DEFAULTS
    now = now or time.time()
    floor = None
    samples = []
    if task_key and task_key != "generic":
        cutoff = now - int(enforcement.get("history_window_days", 30)) * 86400
        rows = db.execute("""
            SELECT runtime_s, outcome, hard_cap_minutes FROM runs
            WHERE project=? AND task_key=? AND started_at > ? AND runtime_s IS NOT NULL
              AND runtime_s >= 15 AND outcome IN ('done', 'duration_exceeded')
            ORDER BY started_at DESC LIMIT ?
        """, (project, task_key, cutoff, int(enforcement.get("history_max_samples", 20)))).fetchall()
        for runtime_s, outcome, hard_cap in rows:
            value = float(runtime_s)
            if outcome == "duration_exceeded" and hard_cap:
                value = max(value, float(hard_cap) * 60.0 * 1.3)
            samples.append(value)
        if len(samples) >= int(enforcement.get("history_min_samples", 3)):
            floor = round(percentile(samples, float(enforcement.get("history_quantile", 0.8))) / 60.0, 2)
    multiplier, revoked, severe = penalty_state(db, project, now, enforcement)
    base = max(float(declared_minutes), floor or 0.0)
    effective = base * multiplier
    if revoked:
        effective = max(effective, short_max + 1.0)
    return dict(declared_minutes=float(declared_minutes), effective_minutes=round(effective, 2),
                hist_floor_minutes=floor, penalty_multiplier=multiplier,
                short_tier_revoked=revoked, severe_7d=severe,
                hard_cap_minutes=hard_cap_for(effective, enforcement, short_max))


def classify_violation(declared_minutes, runtime_s, outcome, short_max=10.0):
    if outcome in ("external_conflict", "observer_abort", "service_restarted", "cancelled",
                   "stopped", "running"):
        return "none", None
    if runtime_s is None:
        return "none", None
    declared_s = float(declared_minutes) * 60.0
    ratio = runtime_s / declared_s if declared_s > 0 else None
    if outcome == "duration_exceeded":
        return "severe", ratio
    if declared_minutes <= short_max and runtime_s > short_max * 60 + 120:
        return "severe", ratio
    if runtime_s > declared_s * 1.5 + 180 and runtime_s - declared_s > 300:
        return "severe", ratio
    if runtime_s > declared_s * 1.25 + 120:
        return "warn", ratio
    return "none", ratio


def record_run(db, payload, short_max=10.0):
    raw_argv = payload.get("argv")
    if isinstance(raw_argv, (list, tuple)):
        argv_text = redact_argv(raw_argv)
    else:
        argv_text = redact_text(str(raw_argv or ""))
    program_text = redact_text(str(payload.get("program") or ""))
    values = (
        str(payload.get("lease_id") or ""),
        payload.get("reservation_id"),
        int(payload.get("attempt") or 1),
        str(payload.get("host") or ""),
        str(payload.get("project") or "unknown")[:120],
        str(payload.get("task_key") or "generic")[:120],
        program_text[:200],
        argv_text[:240],
        float(payload.get("declared_minutes") or 0.0),
        float(payload.get("effective_minutes") or payload.get("declared_minutes") or 0.0),
        float(payload.get("hard_cap_minutes") or 0.0),
        str(payload.get("admission_tier") or "short"),
        float(payload.get("penalty_multiplier") or 1.0),
        payload.get("hist_floor_minutes"),
        payload.get("busyness_at_start"),
        payload.get("idle_s_at_start"),
        float(payload.get("started_at") or time.time()),
        payload.get("ended_at"),
        payload.get("runtime_s"),
        payload.get("exit_code"),
        str(payload.get("outcome") or "done"),
        payload.get("overrun_ratio"),
        str(payload.get("reason") or "")[:400],
    )
    outcome = str(payload.get("outcome") or "done")
    level, ratio = classify_violation(values[8], payload.get("runtime_s"), outcome, short_max)
    values = values[:21] + (ratio,) + (level,) + (str(payload.get("reason") or "")[:400],)
    db.execute("""
        INSERT INTO runs (lease_id, reservation_id, attempt, host, project, task_key, program,
            argv_redacted, declared_minutes, effective_minutes, hard_cap_minutes, admission_tier,
            penalty_multiplier, hist_floor_minutes, busyness_at_start, idle_s_at_start,
            started_at, ended_at, runtime_s, exit_code, outcome, overrun_ratio, violation_level, reason)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(lease_id) DO UPDATE SET
            ended_at=excluded.ended_at, runtime_s=excluded.runtime_s, exit_code=excluded.exit_code,
            outcome=excluded.outcome, overrun_ratio=excluded.overrun_ratio,
            violation_level=excluded.violation_level, reason=excluded.reason
    """, values)
    db.commit()
    return dict(ok=True, lease_id=values[0], violation_level=level, overrun_ratio=ratio)


def runs_summary(db, now):
    windows = {}
    for label, seconds in (("24h", 86400), ("7d", 7 * 86400), ("30d", 30 * 86400)):
        start = now - seconds
        projects = {}
        for project, total, severe, warn, exceeded, ratio_avg in db.execute("""
            SELECT project, COUNT(*), SUM(violation_level='severe'), SUM(violation_level='warn'),
                   SUM(outcome='duration_exceeded'),
                   AVG(CASE WHEN declared_minutes > 0 AND runtime_s IS NOT NULL
                            THEN runtime_s / (declared_minutes * 60.0) END)
            FROM runs WHERE started_at > ? GROUP BY project
        """, (start,)):
            projects[project] = dict(total=total, severe=int(severe or 0), warn=int(warn or 0),
                                     exceeded=int(exceeded or 0),
                                     ratio_avg=round(ratio_avg, 3) if ratio_avg is not None else None)
        windows[label] = projects
    recent = []
    for row in db.execute("""
        SELECT ts, host, project, task_key, program, declared_minutes, effective_minutes,
               runtime_s, outcome, violation_level, overrun_ratio, reservation_id, argv_redacted
        FROM (SELECT started_at AS ts, * FROM runs ORDER BY started_at DESC LIMIT 20)
    """):
        (ts, host, project, task_key, program, declared, effective, runtime, outcome,
         level, ratio, rid, argv_redacted) = row
        recent.append(dict(ts=ts, host=host, project=project, task_key=task_key, program=program,
                           declared_minutes=declared, effective_minutes=effective,
                           runtime_s=runtime, outcome=outcome, violation_level=level,
                           overrun_ratio=ratio, reservation_id=rid, argv=argv_redacted))
    return dict(windows=windows, recent=recent)


def reservation_dict(row):
    keys = ("id", "status", "project", "task_key", "program", "argv_redacted", "workdir",
            "declared_minutes", "effective_minutes", "hard_cap_minutes", "only_host",
            "exclude_hosts_json", "attempts", "max_attempts", "created_at", "updated_at",
            "expires_at", "admitted_at", "started_at", "finished_at", "assigned_host",
            "last_exit_code", "last_outcome", "wait_reason", "log_path", "result_path",
            "retry_on_conflict", "retry_on_failure", "reservation_id")
    record = dict(zip(keys, row))
    return record


RES_COLUMNS = ("id", "status", "project", "task_key", "program", "argv_redacted", "workdir",
               "declared_minutes", "effective_minutes", "hard_cap_minutes", "only_host",
               "exclude_hosts_json", "attempts", "max_attempts", "created_at", "updated_at",
               "expires_at", "admitted_at", "started_at", "finished_at", "assigned_host",
               "last_exit_code", "last_outcome", "wait_reason", "log_path", "result_path",
               "retry_on_conflict", "retry_on_failure", "avoid_hosts_json", "stop_at_epoch",
               "model", "preferred_host", "penalty_multiplier", "hist_floor_minutes", "queue_revision",
               "explicit_retry", "dynamic_grant")
RES_SELECT = ",".join(RES_COLUMNS)


class DuplicateReservation(ValueError):
    """An identical reservation is already active."""


def reservations_summary(db, now):
    counts = dict((s, 0) for s in ("queued", "admitted", "running", "done", "failed", "expired", "cancelled"))
    for status, count in db.execute("SELECT status, COUNT(*) FROM reservations GROUP BY status"):
        counts[status] = count
    active = []
    for row in db.execute(f"SELECT {RES_SELECT} FROM reservations WHERE status IN "
                          "('queued','admitted','running') ORDER BY created_at ASC LIMIT 30"):
        active.append(dict(zip(RES_COLUMNS, row)))
    recent = []
    for row in db.execute(f"SELECT {RES_SELECT} FROM reservations WHERE status IN "
                          "('done','failed','expired','cancelled') ORDER BY finished_at DESC LIMIT 15"):
        recent.append(dict(zip(RES_COLUMNS, row)))
    return dict(counts=counts, active=active, recent=recent,
                totals=dict(terminal=sum(counts[s] for s in TERMINAL_STATUSES)))


class ReservationManager:
    """Owns the persistent queue: scheduler thread + worker pool (daemon)."""

    def __init__(self, db_path, get_config, get_snapshot, evaluate, forecast, runner=None,
                 logger=None, rank=None):
        self.db_path = Path(db_path)
        self.get_config = get_config
        self.get_snapshot = get_snapshot
        self.evaluate = evaluate
        self.forecast = forecast
        self.runner = runner
        self.rank = rank
        self.logger = logger or (lambda message: print(message, file=sys.stderr))
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._lock = threading.RLock()
        self._reserved_hosts = {}
        self._active = {}
        self._snapshot = None
        self._executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="res-worker")
        self._thread = None

    # -- lifecycle -------------------------------------------------------
    def start(self):
        try:
            self.recover_orphans()
        except Exception as exc:
            self.logger(f"reservation recovery failed: {type(exc).__name__}: {exc}")
        self._thread = threading.Thread(target=self._loop, name="res-scheduler", daemon=True)
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        self._wake.set()
        self._executor.shutdown(wait=False)

    def notify_snapshot(self, snapshot):
        with self._lock:
            self._snapshot = snapshot
        self._wake.set()

    def _loop(self):
        while not self._stop.is_set():
            try:
                self.schedule_once()
            except Exception as exc:  # never let the scheduler die
                self.logger(f"reservation scheduler error: {type(exc).__name__}: {exc}")
            self._wake.wait(1.0)
            self._wake.clear()

    # -- helpers ---------------------------------------------------------
    def _connect(self):
        db = sqlite3.connect(str(self.db_path), timeout=15)
        db.execute("PRAGMA busy_timeout=15000")
        return db

    def _settings(self, config):
        return config.get("enforcement", ENFORCEMENT_DEFAULTS), config.get("queue", QUEUE_DEFAULTS)

    def recover_orphans(self):
        with contextlib.closing(self._connect()) as db:
            now = time.time()
            db.execute("UPDATE reservations SET status='queued', assigned_host=NULL, admitted_at=NULL, "
                       "updated_at=? WHERE status='admitted'", (now,))
            rows = db.execute("SELECT id, attempts, max_attempts, retry_on_conflict, retry_on_failure, "
                              "expires_at, current_lease_id FROM reservations WHERE status='running'").fetchall()
            for rid, attempts, max_attempts, retry_conflict, retry_failure, expires_at, lease_id in rows:
                if lease_id:
                    db.execute("UPDATE runs SET ended_at=?, "
                               "runtime_s=MAX(0, ? - COALESCE(started_at, ?)), outcome='service_restarted', "
                               "violation_level='none' WHERE lease_id=? AND outcome='running'",
                               (now, now, now, lease_id))
                retryable = int(attempts) < int(max_attempts) and bool(retry_conflict or retry_failure)
                if retryable and not (expires_at is not None and expires_at <= now):
                    status, reason = "queued", "requeued after service restart"
                elif expires_at is not None and expires_at <= now:
                    status, reason = "failed", "service restarted after expiry"
                else:
                    status, reason = "failed", "service restarted and not retryable"
                db.execute("UPDATE reservations SET status=?, wait_reason=?, assigned_host=NULL, "
                           "updated_at=? WHERE id=?", (status, reason, now, rid))
                if status in TERMINAL_STATUSES:
                    db.execute("UPDATE reservations SET finished_at=?, last_outcome='service_restarted', "
                               "argv_json=NULL, resume_argv_json=NULL WHERE id=?", (now, rid))
            db.commit()

    # -- submission ------------------------------------------------------
    def submit(self, payload, config=None):
        config = config or self.get_config()
        enforcement, queue = self._settings(config)
        project = str(payload.get("project") or "unknown")
        argv = payload.get("argv")
        if not isinstance(argv, list) or not argv or not all(isinstance(a, str) and a for a in argv):
            raise ValueError("argv must be a non-empty list of strings")
        arch = str(payload.get("arch") or "").strip().upper()
        if not arch:
            arch = model_arch(payload.get("model")) or DEFAULT_ARCH
        if arch not in ARCH_MODELS:
            raise ValueError("arch must be A5 or A3")
        model = ARCH_MODELS[arch]
        declared = payload.get("expected_minutes")
        if declared is None:
            raise ValueError("expected_minutes is required")
        try:
            declared = float(declared)
        except (TypeError, ValueError):
            raise ValueError("expected_minutes must be a number")
        if not math.isfinite(declared) or declared <= 0 or declared > float(enforcement.get("max_expected_minutes", 1440)):
            raise ValueError("expected_minutes must be within (0, max_expected_minutes]")
        max_attempts = payload.get("max_attempts")
        if max_attempts is not None:
            try:
                max_attempts = int(max_attempts)
            except (TypeError, ValueError):
                raise ValueError("max_attempts must be >= 1")
            if max_attempts < 1:
                raise ValueError("max_attempts must be >= 1")
        wait = payload.get("max_wait_minutes")
        if wait is not None:
            try:
                wait = float(wait)
            except (TypeError, ValueError):
                raise ValueError("max_wait_minutes must be > 0")
            if not math.isfinite(wait) or wait <= 0:
                raise ValueError("max_wait_minutes must be > 0")
        default_workdir = registry.workdir_for(arch)
        workdir = str(payload.get("workdir") or default_workdir)
        normal_workdir = posixpath.normpath(workdir)
        allowed_workdir = (registry.workdir_for(arch) or default_workdir).rstrip("/")
        if (".." in normal_workdir.split("/") or not allowed_workdir
                or not (normal_workdir == allowed_workdir
                        or normal_workdir.startswith(allowed_workdir + "/"))):
            raise ValueError("workdir must be under the arch workdir")
        task_key = derive_task_key(argv, payload.get("task_key"))
        short = float((config.get("admission") or {}).get("short_task_max_minutes", 10.0))
        with contextlib.closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            now = time.time()
            rid = "res_" + time.strftime("%Y%m%d%H%M%S", time.localtime(now)) + "_" + uuid.uuid4().hex[:8]
            idem = payload.get("idempotency_key")
            if idem:
                existing = db.execute("SELECT id FROM reservations WHERE idempotency_key=?", (idem,)).fetchone()
                if existing:
                    db.rollback()
                    item = self.get(existing[0], db=db)
                    item["existing"] = True
                    return item
            dedupe = hashlib.sha256(
                (project + "|" + task_key + "|" + model + "|" + json.dumps(argv, ensure_ascii=False)).encode("utf-8")).hexdigest()[:32]
            active = db.execute("SELECT id FROM reservations WHERE dedupe_hash=? AND status IN "
                                "('queued','admitted','running')", (dedupe,)).fetchone()
            if active and not payload.get("allow_duplicate"):
                db.rollback()
                raise DuplicateReservation("duplicate reservation is active: " + active[0])
            expires = payload.get("expires_at")
            if expires is None:
                wait_minutes = float(queue.get("default_max_wait_minutes", 1440)) if wait is None else wait
                expires = now + wait_minutes * 60.0
            dur = compute_effective_duration(db, project, task_key, declared, enforcement, short, now)
            db.execute("""
                INSERT INTO reservations (id, idempotency_key, dedupe_hash, status, project, task_key,
                    program, argv_json, resume_argv_json, argv_redacted, workdir, declared_minutes,
                    effective_minutes, hard_cap_minutes, only_host, exclude_hosts_json, preferred_host,
                    model, retry_on_conflict, retry_on_failure, max_attempts, attempts, created_at,
                    updated_at, expires_at, stop_at_epoch, wait_reason, revoked, penalty_multiplier,
                    hist_floor_minutes)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (rid, idem, dedupe, "queued", project, task_key,
                  redact_text(str(payload.get("program") or program_name(argv)))[:200],
                  json.dumps(argv, ensure_ascii=False),
                  json.dumps(payload.get("resume_argv"), ensure_ascii=False) if payload.get("resume_argv") else None,
                  redact_argv(argv)[:240],
                  normal_workdir,
                  declared, dur["effective_minutes"], dur["hard_cap_minutes"],
                  payload.get("only_host"),
                  json.dumps(payload.get("exclude_hosts") or []),
                  payload.get("preferred_host"),
                  model,
                  int(bool(payload.get("retry_on_conflict", True))),
                  int(bool(payload.get("retry_on_failure", False))),
                  int(max_attempts or queue.get("default_max_attempts", 3)),
                  0, now, now, expires, payload.get("stop_at_epoch"),
                  "等待窗口", int(dur["short_tier_revoked"]), dur["penalty_multiplier"],
                  dur["hist_floor_minutes"]))
            if payload.get("retry_on_conflict") is True:
                db.execute("UPDATE reservations SET explicit_retry=1 WHERE id=?", (rid,))
            db.commit()
            item = self.get(rid, db=db)
            item["existing"] = False
            return item

    # -- queries ---------------------------------------------------------
    def get(self, reservation_id, db=None):
        own = db is None
        db = db or self._connect()
        try:
            row = db.execute(f"SELECT {RES_SELECT} FROM reservations WHERE id=?", (reservation_id,)).fetchone()
        finally:
            if own:
                db.close()
        return dict(zip(RES_COLUMNS, row)) if row else None

    def list(self):
        with contextlib.closing(self._connect()) as db:
            return reservations_summary(db, time.time())

    def log_text(self, reservation_id, offset=0, tail=200, max_bytes=200_000):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", str(reservation_id or "")):
            raise ValueError("invalid reservation id")
        path = LOGS / f"{reservation_id}.log"
        if path.resolve().parent != LOGS.resolve():
            raise ValueError("invalid log path")
        if not path.is_file():
            return dict(id=reservation_id, exists=False, text="", size=0)
        size = path.stat().st_size
        start = max(0, int(offset or 0))
        with contextlib.suppress(OSError):
            if start == 0 and tail:
                start = max(0, size - int(max_bytes))
        with open(path, "rb") as handle:
            handle.seek(start)
            data = handle.read(max_bytes)
        return dict(id=reservation_id, exists=True, text=data.decode("utf-8", errors="replace"),
                    size=size, next_offset=start + len(data))

    def cancel_if_queued(self, reservation_id, payload):
        """Conditional cancellation never signals a worker, even after a lost response."""
        fields = {"request_id", "project", "task_key", "attempts", "queue_revision"}
        if not isinstance(payload, dict) or set(payload) != fields:
            raise ValueError("exact conditional cancellation arguments required")
        key = payload["request_id"]
        if not isinstance(key, str) or not re.fullmatch(r"[a-zA-Z0-9._-]{1,128}", key):
            raise ValueError("invalid request id")
        if any(type(payload[f]) is not int or payload[f] < low for f, low in
               (("attempts", 0), ("queue_revision", 1))):
            raise ValueError("invalid attempt or queue generation")
        binding = hashlib.sha256(json.dumps([reservation_id, payload], sort_keys=True).encode()).hexdigest()
        with contextlib.closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            cached = db.execute("SELECT binding,receipt FROM conditional_revocations WHERE request_id=?",
                                (key,)).fetchone()
            if cached:
                if cached[0] != binding:
                    raise ValueError("request id reused with different conditions")
                return json.loads(cached[1])
            row = self.get(reservation_id, db)
            if not row or row["project"] != payload["project"] or row["task_key"] != payload["task_key"]:
                raise ValueError("unknown reservation or ownership mismatch")
            now = time.time()
            changed = db.execute("""UPDATE reservations SET status='cancelled',finished_at=?,
                updated_at=?,wait_reason='withdrawn while queued',argv_json=NULL,resume_argv_json=NULL,
                revoked=1 WHERE id=? AND status='queued' AND attempts=? AND queue_revision=?
                AND assigned_host IS NULL AND project=? AND task_key=?
                AND NOT EXISTS (SELECT 1 FROM runs WHERE reservation_id=? AND ended_at IS NULL)""",
                (now, now, reservation_id, payload["attempts"], payload["queue_revision"],
                 payload["project"], payload["task_key"], reservation_id)).rowcount
            result = dict(request_id=key, id=reservation_id, changed=changed == 1,
                          status="cancelled" if changed else row["status"],
                          attempts=row["attempts"], queue_revision=row["queue_revision"])
            db.execute("INSERT INTO conditional_revocations VALUES (?,?,?,?)",
                       (key, binding, json.dumps(result), now))
            db.commit()
            return result

    def cancel(self, reservation_id):
        with contextlib.closing(self._connect()) as db:
            row = db.execute("SELECT status FROM reservations WHERE id=?", (reservation_id,)).fetchone()
            if not row:
                raise ValueError("unknown reservation")
            status = row[0]
            now = time.time()
            if status in ("queued", "admitted"):
                cur = db.execute("UPDATE reservations SET status='cancelled', finished_at=?, updated_at=?, "
                                 "last_outcome='cancelled', wait_reason='cancelled by user', argv_json=NULL, "
                                 "resume_argv_json=NULL WHERE id=? AND status IN ('queued','admitted')",
                                 (now, now, reservation_id))
                db.commit()
                if cur.rowcount == 1:
                    with self._lock:
                        entry = self._active.get(reservation_id)
                        if entry:
                            entry["cancel"].set()
                        self._active.pop(reservation_id, None)
                        for host, rid in list(self._reserved_hosts.items()):
                            if rid == reservation_id:
                                self._reserved_hosts.pop(host, None)
                    return self.get(reservation_id)
                fresh = db.execute("SELECT status FROM reservations WHERE id=?", (reservation_id,)).fetchone()
                if not fresh or fresh[0] != "running":
                    return self.get(reservation_id)
                status = "running"
            if status == "running":
                with self._lock:
                    entry = self._active.get(reservation_id)
                    if entry:
                        entry["cancel"].set()
                db.execute("UPDATE reservations SET updated_at=?, wait_reason='cancel requested' "
                           "WHERE id=? AND status='running'",
                           (now, reservation_id))
                db.commit()
                return self.get(reservation_id)
            return self.get(reservation_id)

    # -- scheduling ------------------------------------------------------
    def schedule_once(self):
        config = self.get_config()
        enforcement, queue = self._settings(config)
        if not queue.get("enabled", True):
            return False
        snapshot = self._snapshot or self.get_snapshot()
        if not snapshot or not snapshot.get("rows") or not dynamic.fresh(snapshot, time.time()):
            return False
        with contextlib.closing(self._connect()) as db:
            now = time.time()
            self._expire(db, now)
            admitted = self._admit(db, snapshot, config, now)
        if admitted:
            self._wake.set()
        return admitted

    def _expire(self, db, now):
        db.execute("UPDATE reservations SET status='expired', finished_at=?, updated_at=?, "
                   "last_outcome='expired', wait_reason='expired before start', argv_json=NULL, "
                   "resume_argv_json=NULL WHERE status='queued' AND expires_at IS NOT NULL AND expires_at <= ?",
                   (now, now, now))
        stale = [row[0] for row in db.execute(
            "SELECT id FROM reservations WHERE status='admitted' AND admitted_at IS NOT NULL "
            "AND admitted_at <= ?", (now - 45,))]
        released = []
        for rid in stale:
            cur = db.execute("UPDATE reservations SET status='queued', assigned_host=NULL, "
                             "admitted_at=NULL, updated_at=? WHERE id=? AND status='admitted'",
                             (now, rid))
            if cur.rowcount == 1:
                released.append(rid)
        db.commit()
        if released:
            with self._lock:
                for rid in released:
                    entry = self._active.get(rid)
                    if entry:
                        entry["cancel"].set()
                    self._active.pop(rid, None)
                    for host, owner in list(self._reserved_hosts.items()):
                        if owner in released:
                            self._reserved_hosts.pop(host, None)
        db.commit()

    def _admit(self, db, snapshot, config, now):
        enforcement, queue = self._settings(config)
        policy = config
        rows = snapshot.get("rows") or {}
        queued = [dict(zip(RES_COLUMNS + ("revoked",), row)) for row in db.execute(
            f"SELECT {RES_SELECT}, revoked FROM reservations WHERE status='queued' "
            "ORDER BY created_at ASC")]
        if not queued:
            return 0
        active = db.execute("SELECT status, project FROM reservations WHERE status IN ('admitted','running')").fetchall()
        total_active = len(active)
        per_project = {}
        for _, project in active:
            per_project[project] = per_project.get(project, 0) + 1
        admitted_count = 0
        level_admission = {}
        with self._lock:
            reserved = dict(self._reserved_hosts)
        for row in db.execute("SELECT assigned_host FROM reservations "
                              "WHERE status IN ('admitted','running') AND assigned_host IS NOT NULL"):
            reserved.setdefault(row[0], "db")
        avoid_until = {}
        starve = {}
        aging = float(queue.get("starvation_aging_minutes", 30)) * 60
        eta = float(queue.get("starvation_reserve_eta_minutes", 10)) * 60
        for item in queued:
            if per_project.get(item["project"], 0) >= int(queue.get("max_concurrent_per_project", 2)):
                continue
            if item["expires_at"] is not None and item["expires_at"] <= now:
                continue
            admission = self._admission(db, snapshot, policy, item)
            level_admission[item["id"]] = admission
            aging_hit = (now - float(item["created_at"]) >= aging) or (
                item["expires_at"] is not None and item["expires_at"] - now < aging)
            if not aging_hit:
                continue
            thresholds = admission.get("thresholds") or {}
            req_idle = thresholds.get("req_idle_s")
            for host, reasons in (admission.get("deferred") or {}).items():
                if req_idle is None:
                    break
                if not reasons or not all(str(r).startswith("idle=") for r in reasons):
                    continue
                idle = (rows.get(host) or {}).get("external_idle_s", 0) or 0
                if req_idle - idle <= eta:
                    starve.setdefault(host, item["id"])
        earlier = []
        for item in queued:
            if total_active >= int(queue.get("max_concurrent_total", 4)):
                break
            if per_project.get(item["project"], 0) >= int(queue.get("max_concurrent_per_project", 2)):
                continue
            if item["expires_at"] is not None and item["expires_at"] <= now:
                continue
            admission = level_admission[item["id"]]
            hosts = list(admission.get("admitted") or [])
            avoid = json.loads(item.get("avoid_hosts_json") or "{}") if isinstance(item.get("avoid_hosts_json"), str) else {}
            avoid = {h: float(t) for h, t in avoid.items() if float(t) > now}
            if item["only_host"]:
                hosts = [h for h in hosts if h == item["only_host"]]
            exclude = json.loads(item["exclude_hosts_json"] or "[]")
            candidates = [h for h in hosts if h not in exclude and h not in reserved
                          and (h not in starve or starve[h] == item["id"])]
            used_dynamic = False
            if not dynamic.fresh(snapshot, time.time()):
                break
            if not candidates:
                blocked = set(reserved) | {h for h, owner in starve.items() if owner != item["id"]}
                candidates = dynamic.relax(snapshot, config, item, admission, now, blocked, earlier)
                used_dynamic = bool(candidates)
            non_avoid = [h for h in candidates if h not in avoid]
            hosts = non_avoid or candidates
            if not hosts:
                earlier.append(item)
                reason = self._wait_reason(admission, snapshot, item, now)
                db.execute("UPDATE reservations SET updated_at=?, wait_reason=? WHERE id=?",
                           (now, reason, item["id"]))
                continue
            host = hosts[0]
            cur = db.execute("UPDATE reservations SET status='admitted', assigned_host=?, admitted_at=?, "
                             "updated_at=?, dynamic_grant=?, wait_reason=? WHERE id=? AND status='queued' "
                             "AND queue_revision=? AND attempts=?",
                             (host, now, now, int(used_dynamic),
                              "dynamic: retryable, low load" if used_dynamic else "window found",
                              item["id"], item["queue_revision"], item["attempts"]))
            if cur.rowcount:
                reserved[host] = item["id"]
                db.commit()
                with self._lock:
                    self._reserved_hosts[host] = item["id"]
                if used_dynamic:
                    admission = dict(admission, admitted=candidates, action="apply", dynamic_grant=True)
                self._submit_worker(item, admission, host)
                total_active += 1
                per_project[item["project"]] = per_project.get(item["project"], 0) + 1
                admitted_count += 1
        db.commit()
        return admitted_count

    def _admission(self, db, snapshot, policy, item):
        effective = float(item["effective_minutes"])
        details, risk = self.forecast(snapshot, effective) if self.forecast else (None, {})
        view = snapshot
        item_model = item.get("model") or ARCH_MODELS[DEFAULT_ARCH]
        arch = model_arch(item_model) or DEFAULT_ARCH
        if self.rank is not None:
            try:
                ordered = self.rank(snapshot["rows"], model=None,
                                    inventory=snapshot.get("containers") or snapshot["rows"],
                                    risk=(risk or None), blacklist=policy.get("blacklist") or (),
                                    min_seconds=policy.get("min_external_idle_s", 180), arch=arch)
                view = dict(snapshot, eligible=ordered)
            except Exception:
                view = snapshot
        admission = self.evaluate(view, effective, risk=risk, policy=policy,
                                  only=item.get("only_host"),
                                  exclude=json.loads(item.get("exclude_hosts_json") or "[]"), arch=arch)
        return admission

    def preview_retryable(self, snapshot, config, admission, arch, only, exclude, maximum, now):
        """Advisory preview only. The scheduler repeats the decision under its locks."""
        if not dynamic.fresh(snapshot, now) or maximum < 2:
            return []
        item = dict(model=ARCH_MODELS[arch], only_host=only, exclude_hosts_json=json.dumps(exclude),
                    explicit_retry=True, retry_on_conflict=True, max_attempts=maximum,
                    effective_minutes=admission["expected_minutes"])
        with contextlib.closing(self._connect()) as db:
            earlier = [dict(model=m,only_host=h,exclude_hosts_json=x) for m,h,x in db.execute(
                "SELECT model,only_host,exclude_hosts_json FROM reservations WHERE status='queued'")]
        return dynamic.relax(snapshot,config,item,admission,now,self.reserved_hosts(),earlier)

    def reserved_hosts(self):
        with self._lock:
            hosts = set(self._reserved_hosts)
        with contextlib.closing(self._connect()) as db:
            for row in db.execute("SELECT assigned_host FROM reservations WHERE status IN ('admitted','running') "
                                  "AND assigned_host IS NOT NULL"):
                hosts.add(row[0])
        return hosts

    def _wait_reason(self, admission, snapshot, item, now):
        if admission.get("deferred"):
            parts = []
            for host, reasons in list(admission["deferred"].items())[:3]:
                parts.append(host + ": " + "/".join(reasons))
            return "; ".join(parts)[:400]
        if item.get("only_host"):
            return "only host not available"
        return "no eligible host"

    def _submit_worker(self, item, admission, host):
        cancel = threading.Event()
        with self._lock:
            self._active[item["id"]] = dict(cancel=cancel,
                                            thread=None,
                                            host=host,
                                            admission=admission,
                                            started=time.time())
        future = self._executor.submit(self._run_reservation, item["id"], host, admission, cancel)
        with self._lock:
            if item["id"] in self._active:
                self._active[item["id"]]["thread"] = future

    def _record_interruption(self, db, item, host, lease_id, started_at, runtime, outcome, row_data):
        kind = "external_conflict" if outcome == "external_conflict" else "observer_abort"
        cards = row_data.get("cards") or {}
        pids = []
        for card in row_data.get("external_occupied") or []:
            processes = (cards.get(str(card)) or cards.get(card) or {}).get("processes") or []
            pids.extend(p.get("pid") for p in processes if p.get("pid"))
        with contextlib.suppress(sqlite3.Error):
            db.execute("""
                INSERT OR IGNORE INTO interruptions
                (lease_id, ts, host, project, program, argv, kind, started_at, runtime_s,
                 expected_minutes, busyness_at_start, foreign_pids, reason)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (lease_id, time.time(), host, item["project"], item["program"],
                  item["argv_redacted"], kind, started_at, runtime,
                  item["effective_minutes"], row_data.get("busyness"),
                  json.dumps(sorted({p for p in pids if p})) if pids else None,
                  str(row_data.get("reason") or "")[:400]))

    def _run_reservation(self, reservation_id, host, admission, cancel):
        try:
            config = self.get_config()
            short_max = float((config.get("admission") or {}).get("short_task_max_minutes", 10.0))
            snapshot = self._snapshot or self.get_snapshot() or {}
            row_data = (snapshot.get("rows") or {}).get(host) or {}
            with contextlib.closing(self._connect()) as db:
                row = db.execute(f"SELECT {RES_SELECT}, argv_json, resume_argv_json, revoked "
                                 "FROM reservations WHERE id=?", (reservation_id,)).fetchone()
                if not row:
                    return
                item = dict(zip(RES_COLUMNS + ("argv_json", "resume_argv_json", "revoked"), row))
                if item["status"] != "admitted" or item["assigned_host"] != host or cancel.is_set():
                    return
                attempt = int(item["attempts"]) + 1
                token = uuid.uuid4().hex
                lease_id = hashlib.sha256(token.encode()).hexdigest()[:16]
                argv = json.loads(item["argv_json"] or "[]")
                if attempt > 1 and item["resume_argv_json"]:
                    argv = json.loads(item["resume_argv_json"])
                started_at = time.time()
                cur = db.execute("UPDATE reservations SET status='running', started_at=?, attempts=?, "
                                 "current_lease_id=?, updated_at=? WHERE id=? AND status='admitted'",
                                 (started_at, attempt, lease_id, started_at, reservation_id))
                if not cur.rowcount:
                    db.commit()
                    return
                db.commit()
                try:
                    avoid = json.loads(item.get("avoid_hosts_json") or "{}") or {}
                except (TypeError, ValueError):
                    avoid = {}
                prev_host = max(avoid, key=avoid.get) if attempt > 1 and avoid else None
                payload = dict(model=item.get("model") or "Ascend950DT", argv=argv, host=host,
                               project=item["project"], token=token,
                               expected_minutes=float(item["effective_minutes"]),
                               hard_stop_at_epoch=started_at + float(item["hard_cap_minutes"]) * 60,
                               stop_at_epoch=item.get("stop_at_epoch"),
                               reservation_id=reservation_id, attempt=attempt,
                               resume=int(attempt > 1), prev_host=prev_host,
                               prev_exit_code=item.get("last_exit_code"),
                               argv_redacted=item["argv_redacted"], workdir=item["workdir"])
                record = dict(lease_id=lease_id, reservation_id=reservation_id, attempt=attempt,
                              host=host, project=item["project"], task_key=item["task_key"],
                              program=item["program"], argv=item["argv_redacted"],
                              declared_minutes=item["declared_minutes"],
                              effective_minutes=item["effective_minutes"],
                              hard_cap_minutes=item["hard_cap_minutes"],
                              admission_tier=(admission or {}).get("tier", "long"),
                              penalty_multiplier=item.get("penalty_multiplier") or 1.0,
                              hist_floor_minutes=item.get("hist_floor_minutes"),
                              busyness_at_start=row_data.get("busyness"),
                              idle_s_at_start=row_data.get("external_idle_s"),
                              started_at=started_at, outcome="running", exit_code=None)
                record_run(db, dict(record), short_max=short_max)
                db.commit()
            log_path = LOGS / f"{reservation_id}.log"
            LOGS.mkdir(parents=True, exist_ok=True)
            with open(log_path, "a", encoding="utf-8", errors="replace") as log:
                log.write(f"\n===== attempt {attempt} host={host} lease={lease_id} "
                          f"started={time.strftime('%Y-%m-%d %H:%M:%S')} =====\n")
                log.flush()
                try:
                    rc = self._run(host, payload, log, cancel)
                except Exception as exc:
                    log.write(f"runner error: {type(exc).__name__}: {exc}\n")
                    rc = 2
            ended = time.time()
            runtime = round(ended - started_at, 1)
            with contextlib.closing(self._connect()) as db:
                if rc == 75:
                    db.execute("DELETE FROM runs WHERE lease_id=?", (lease_id,))
                    if cancel.is_set():
                        db.execute("UPDATE reservations SET status='cancelled', finished_at=?, updated_at=?, "
                                   "last_outcome='cancelled', wait_reason='cancelled during start', "
                                   "argv_json=NULL, resume_argv_json=NULL WHERE id=?",
                                   (ended, ended, reservation_id))
                    else:
                        db.execute("UPDATE reservations SET status='queued', assigned_host=NULL, "
                                   "admitted_at=NULL, attempts=?, current_lease_id=NULL, "
                                   "wait_reason='lock busy (75)', updated_at=? WHERE id=?",
                                   (max(0, attempt - 1), ended, reservation_id))
                    db.commit()
                    return
                outcome = "done" if rc == 0 else (
                    "external_conflict" if rc == 76 else
                    "observer_abort" if rc == 77 else
                    "duration_exceeded" if rc == 78 else
                    "stopped" if rc in (130, 143) else "failed")
                if cancel.is_set():
                    outcome = "cancelled"
                record_run(db, dict(record, ended_at=ended, runtime_s=runtime, exit_code=rc,
                                    outcome=outcome), short_max=short_max)
                if outcome in ("external_conflict", "observer_abort"):
                    self._record_interruption(db, item, host, lease_id, started_at, runtime,
                                               outcome, row_data)
                db.execute("UPDATE reservations SET current_lease_id=?, last_exit_code=?, last_outcome=?, "
                           "updated_at=? WHERE id=?", (lease_id, rc, outcome, ended, reservation_id))
                retry = False
                if outcome in ("external_conflict", "observer_abort") and item["retry_on_conflict"] \
                        and attempt < int(item["max_attempts"]):
                    retry = True
                elif outcome == "failed" and item["retry_on_failure"] and attempt < int(item["max_attempts"]):
                    retry = True
                expired = item["expires_at"] is not None and item["expires_at"] <= ended
                if retry and not expired:
                    try:
                        avoid = json.loads(item.get("avoid_hosts_json") or "{}") or {}
                    except (TypeError, ValueError):
                        avoid = {}
                    if not isinstance(avoid, dict):
                        avoid = {}
                    avoid[host] = ended + 600
                    db.execute("UPDATE reservations SET status='queued', assigned_host=NULL, "
                               "admitted_at=NULL, avoid_hosts_json=?, wait_reason=?, updated_at=? WHERE id=?",
                               (json.dumps(avoid), f"retry after {outcome}", ended, reservation_id))
                else:
                    if outcome == "cancelled":
                        final = "cancelled"
                    elif rc == 0:
                        final = "done"
                    elif retry and expired:
                        final = "expired"
                    else:
                        final = "failed"
                    db.execute("UPDATE reservations SET status=?, finished_at=?, updated_at=?, "
                               "argv_json=NULL, resume_argv_json=NULL WHERE id=?",
                               (final, ended, ended, reservation_id))
                    with contextlib.suppress(OSError):
                        RESULTS.mkdir(parents=True, exist_ok=True)
                        RESULTS.joinpath(f"{reservation_id}.json").write_text(json.dumps(dict(
                            id=reservation_id, status=final, outcome=outcome, exit_code=rc,
                            host=host, attempts=attempt, started_at=started_at, ended_at=ended,
                            runtime_s=runtime, declared_minutes=item["declared_minutes"],
                            effective_minutes=item["effective_minutes"],
                            hard_cap_minutes=item["hard_cap_minutes"]), ensure_ascii=False),
                            encoding="utf-8")
                db.commit()
        except Exception as exc:
            self.logger(f"worker error {reservation_id}: {type(exc).__name__}: {exc}")
            with contextlib.suppress(Exception):
                with self._lock:
                    entry = self._active.get(reservation_id)
                    owns = entry is not None and entry.get("cancel") is cancel
                if owns and not cancel.is_set():
                    with contextlib.closing(self._connect()) as db:
                        db.execute("UPDATE reservations SET status='failed', finished_at=?, updated_at=?, "
                                   "last_outcome='worker_error', wait_reason=?, argv_json=NULL, "
                                   "resume_argv_json=NULL WHERE id=? AND status IN ('admitted','running') "
                                   "AND assigned_host=?",
                                   (time.time(), time.time(), str(exc)[:200], reservation_id, host))
                        db.commit()
        finally:
            with self._lock:
                entry = self._active.get(reservation_id)
                if entry is not None and entry.get("cancel") is cancel:
                    self._active.pop(reservation_id, None)
                    if self._reserved_hosts.get(host) == reservation_id:
                        self._reserved_hosts.pop(host, None)

    def _run(self, host, payload, log, cancel):
        if self.runner is not None:
            return self.runner(host, payload, log, cancel)
        from . import core as pool
        return pool.remote(host, "run", payload, live=True, log=log, cancel_event=cancel)

    def status(self, reservation_id):
        return self.get(reservation_id)
