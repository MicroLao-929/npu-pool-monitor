#!/usr/bin/env python3
"""Inspect the GLM Ascend pool, rank idle hosts and optionally run one container command."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import contextlib
import hashlib
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import shlex
import socket
import signal
import sqlite3
import uuid
import subprocess
import sys
import tempfile
import time

CONTAINER = ""
MODEL = "Ascend950DT"
ARCH_MODELS = {"A5": "Ascend950DT", "A3": "Ascend910"}
DEFAULT_ARCH = "A5"
PREFERRED = None
WORKDIR = ""
LOCK = "/run/lock/npu-pool.lock"
OWNER = "/run/lock/npu-pool.owner"
RETRY = 75
OBSERVER_GRACE_S = 300
LOCAL_CHECK_INTERVAL_S = 10.0
STARTABLE_CONTAINERS = ("created", "exited")
SOURCE = Path(__file__).resolve()


def default_project():
    """Name shown on the dashboard while this lease is held."""
    name = Path.cwd().name
    ignored = {"npu-pool", "scripts", "aitools", "windows", "system32", "temp"}
    return "unknown" if not name or name.lower() in ignored else name


def load_inventory():
    return {}


def load_host_arch():
    return {}


def model_arch(model):
    if not isinstance(model, str):
        return None
    if model.startswith("Ascend950"):
        return "A5"
    if model.startswith("Ascend910"):
        return "A3"
    return None


def row_arch(row):
    """Actual arch from parsed card models (None if unknown or mixed)."""
    cards = row.get("cards") or {}
    models = {c.get("model") for c in cards.values() if isinstance(c, dict) and c.get("model")}
    if len(models) == 1:
        return model_arch(next(iter(models)))
    return None


# Remote queries are streamed over SSH as a standalone program. Their
# destination container is explicit and no inventory file is needed on Linux.
HOSTS = (PREFERRED,) if __file__.startswith("<") else tuple(load_inventory())

def _blank_card(model, health):
    return dict(model=model, health=health, hbm_mb=0, capacity_mb=0,
                idle_marker=False, processes=[])


def process_table(raw):
    """Parse A5 (8 NPUs, 1 chip each) and A3 (8 NPUs, 2 chips each) npu-smi output.

    A3 rows expose NPU and Chip in separate columns; chips belonging to the same
    NPU are aggregated into one pool card slot (HBM summed, processes merged).
    """
    cards, last, in_processes, chip_column = {}, None, False, False

    def absorb_a3_hbm(card, line):
        pairs = re.findall(r"(\d+)\s*/\s*(\d+)", line)
        if not pairs:
            return
        used, total = map(int, pairs[-1])
        if not total:
            return
        card["hbm_mb"] = (card.get("hbm_mb") or 0) + used
        card["capacity_mb"] = (card.get("capacity_mb") or 0) + total

    for line in raw.splitlines():
        cols = [s.strip() for s in line.strip().strip("|").split("|")]
        if "Process id" in line and "Process name" in line:
            chip_column = bool(cols) and "chip" in cols[0].lower()
            in_processes = True
            continue
        if not in_processes:
            if len(cols) >= 3 and cols[0].isdigit() and cols[1].startswith("Ascend"):
                last = int(cols[0])
                cards[last] = _blank_card(cols[1], cols[2])
                continue
            m = re.match(r"^(\d+)\s+(Ascend\S+)$", cols[0]) if cols else None
            if m and len(cols) >= 2:
                dev, model = int(m[1]), m[2]
                if dev not in cards:
                    cards[dev] = _blank_card(model, cols[1])
                elif cols[1] and cols[1].lower() != "ok" and cards[dev]["health"].lower() == "ok":
                    cards[dev]["health"] = cols[1]
                last = dev
                continue
            if last is not None and last in cards:
                if cols and re.match(r"^\d+\s+\d+$", cols[0]):
                    # A3 chip row: aggregate both chips into this NPU slot.
                    absorb_a3_hbm(cards[last], line)
                    continue
                pairs = re.findall(r"(\d+)\s*/\s*(\d+)", line)
                if pairs and line.rstrip().endswith("|"):
                    used, total = map(int, pairs[-1])
                    if total:
                        cards[last]["hbm_mb"] = used
                        cards[last]["capacity_mb"] = total
                        last = None
            continue
        idle = re.search(r"No running processes found in NPU\s+(\d+)\b", line, re.I)
        if idle and int(idle[1]) in cards:
            cards[int(idle[1])]["idle_marker"] = True
            continue
        if chip_column:
            m = re.match(r"^(\d+)\s+(\d+)$", cols[0]) if cols else None
            if m and len(cols) >= 4 and cols[1].isdigit():
                dev = int(m[1])
                if dev in cards:
                    memory = cols[3]
                    cards[dev]["processes"].append(dict(pid=int(cols[1]), name=cols[2],
                        memory_mb=int(memory) if memory.isdigit() else None))
            continue
        if len(cols) >= 4 and cols[0].isdigit() and cols[1].isdigit():
            dev = int(cols[0])
            if dev in cards:
                memory = cols[3]
                cards[dev]["processes"].append(dict(pid=int(cols[1]), name=cols[2],
                    memory_mb=int(memory) if memory.isdigit() else None))
    valid = (in_processes and set(cards) == set(range(8))
             and all(v["idle_marker"] or v["processes"] for v in cards.values()))
    return cards, bool(valid)

def atomic_json(path, data):
    temporary = Path(str(path) + ".tmp")
    temporary.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    os.chmod(temporary, 0o600)
    os.replace(temporary, path)


def read_owner():
    """Return the lease holder's description, only when it matches the lock token."""
    try:
        token = Path(LOCK).read_text(encoding="utf-8").strip()
        if not re.fullmatch(r"[0-9a-f]{32}", token):
            return None
        data = json.loads(Path(OWNER).read_text(encoding="utf-8"))
        if data.get("token") != token:
            return None
        return {k: data[k] for k in ("project", "argv", "started", "host") if data.get(k)}
    except (OSError, ValueError, TypeError):
        return None


@contextlib.contextmanager
def host_lease(token=None, owner=None):
    import fcntl
    with open(LOCK, "a+") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        try:
            if token is not None:
                os.fchmod(f.fileno(), 0o600)
                f.seek(0)
                f.truncate()
                f.write(token)
                f.flush()
                if owner:
                    atomic_json(OWNER, dict(owner, token=token))
            yield True
        finally:
            if token is not None:
                f.seek(0)
                f.truncate()
                f.flush()
                try:
                    Path(OWNER).unlink()
                except OSError:
                    pass
            fcntl.flock(f, fcntl.LOCK_UN)

def inspect_container():
    try:
        result = subprocess.run(["docker", "inspect", "--type", "container", "--format",
                                 "{{.State.Status}}", CONTAINER], capture_output=True, text=True, timeout=2)
        if result.returncode == 0:
            return result.stdout.strip(), ""
        return "unavailable", result.stderr.strip() or "container unavailable"
    except (OSError, subprocess.TimeoutExpired) as exc:
        return "unavailable", str(exc)


def inspect_node(under_lease=False):
    stamp = time.time()
    # Keep the two node checks within one SSH query even when npu-smi is slow.
    with ThreadPoolExecutor(max_workers=1) as executor:
        container_probe = executor.submit(inspect_container)
        p = subprocess.run(["npu-smi", "info"], capture_output=True, text=True,
                           timeout=8, env=dict(os.environ, LC_ALL="C"))
        container, container_error = container_probe.result()
    raw = p.stdout
    cards, valid = process_table(raw)
    reasons = []
    if p.returncode and p.stderr.strip():
        reasons.append(p.stderr.strip())
    if not valid:
        missing = sorted(set(range(8)).difference(cards))
        if missing:
            missing_ids = "、".join(str(i) for i in missing)
            reasons.append(f"npu-smi 上报 {len(cards)}/8 张卡，缺少 NPU {missing_ids}")
        else:
            reasons.append("npu-smi 进程表不完整")
    if container_error:
        reasons.append(container_error)
    reserved = False
    owner = None
    if not under_lease:
        try:
            with host_lease() as free:
                reserved = not free
        except OSError as exc:
            reserved = True
            reasons.append(str(exc))
        if reserved:
            owner = read_owner()
    occupied = sorted(i for i, v in cards.items() if v["processes"])
    external_occupied = externally_occupied_cards(cards, occupied) if reserved and occupied else occupied
    return dict(time=stamp, node=socket.gethostname(), known=valid and p.returncode == 0,
                reason=" · ".join(reasons), container=container, container_name=CONTAINER,
                cards=cards, occupied=occupied, external_occupied=external_occupied,
                reserved=reserved, owner=owner, raw=raw)

def idle_host(row, model=None):
    cards = row.get("cards", {})
    models = {c.get("model") for c in cards.values() if isinstance(c, dict)}
    if len(models) != 1:
        return False
    actual = next(iter(models))
    if model_arch(actual) is None or (model and actual != model):
        return False
    return bool(row.get("known") and len(cards) == 8
                and not row["reserved"] and not row["occupied"]
                and all(c["health"].lower() in ("ok","normal","healthy") and
                        c["idle_marker"] and not c["processes"] for c in cards.values()))

def fits(row, model=None):
    return row.get("container") == "running" and idle_host(row, model)


def start_container(model=None):
    with host_lease() as acquired:
        if not acquired:
            return dict(status="skipped", reason="host is reserved")
        row = inspect_node(under_lease=True)
        if row["container"] not in STARTABLE_CONTAINERS or not idle_host(row, model):
            return dict(status="skipped", reason=row["reason"] or f"host no longer eligible ({row['container']})")
        result = subprocess.run(["docker", "start", CONTAINER], capture_output=True, text=True, timeout=12)
        if result.returncode:
            return dict(status="failed", reason=result.stderr.strip() or f"docker exit {result.returncode}")
        return dict(status="started", reason="")


def atomic_write(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("wb", dir=path.parent, delete=False) as handle:
        handle.write(data)
        temporary = Path(handle.name)
    try:
        for attempt in range(8):
            try:
                os.replace(temporary, path)
                return
            except PermissionError:
                if attempt == 7:
                    raise
                time.sleep(0.025 * (attempt + 1))
    finally:
        temporary.unlink(missing_ok=True)


def container_pids(timeout=8):
    p=subprocess.run(['docker','top',CONTAINER,'-eo','pid'],capture_output=True,text=True,timeout=timeout)
    if p.returncode: raise RuntimeError('cannot verify container process ownership')
    return {int(x.strip()) for x in p.stdout.splitlines() if x.strip().isdigit()}

def tagged(pid, token, allowed):
    tag=b"NPU_POOL_TOKEN="+token.encode()
    for _ in range(12):
        if pid<=1 or pid not in allowed: return False
        try:
            p=Path("/proc")/str(pid)
            if tag in (p/"environ").read_bytes().split(b"\0"):return True
            pid=int((p/"stat").read_text().rsplit(") ",1)[1].split()[1])
        except (OSError,IndexError,ValueError):return False
    return False

def process_start(pid):
    try:
        fields = (Path("/proc") / str(pid) / "stat").read_text().rsplit(") ", 1)[1].split()
    except (FileNotFoundError, ProcessLookupError):
        return None
    return None if fields[0] in ("Z", "X", "x") else fields[19]


def externally_occupied_cards(cards, occupied):
    try:
        token = Path(LOCK).read_text()
        if not re.fullmatch(r"[0-9a-f]{32}", token):
            return occupied
        allowed = container_pids(timeout=2)
        owned = set()
        for pid in {process["pid"] for card in occupied for process in cards[card]["processes"]}:
            start = process_start(pid)
            if start is not None and tagged(pid, token, allowed) and process_start(pid) == start:
                owned.add(pid)
        if Path(LOCK).read_text() != token:
            return occupied
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired):
        return occupied
    return [card for card in occupied if any(p["pid"] not in owned for p in cards[card]["processes"])]

def foreign_pids(snapshot,token,allowed,owned_starts):
    outsiders=[]
    for c in snapshot["cards"].values():
        for p in c["processes"]:
            pid=p["pid"];start=process_start(pid)
            # A completed probe may still appear in the last service sample.
            # Check live PID lifetimes before classifying an active conflict.
            if start is None or owned_starts.get(pid) == start:
                continue
            if tagged(pid,token,allowed):
                owned_starts[pid]=start
            else:
                outsiders.append(pid)
    return sorted(set(outsiders))

def terminate_tagged(token):
    def members():
        allowed=container_pids()
        return [pid for pid in allowed if tagged(pid,token,allowed)]
    victims=members()
    for sig,seconds in ((signal.SIGTERM,12),(signal.SIGKILL,5)):
        for pid in victims:
            try:
                if tagged(pid,token,container_pids()):os.kill(pid,sig)
            except ProcessLookupError:pass
        deadline=time.monotonic()+seconds
        while time.monotonic()<deadline:
            victims=members()
            if not victims:return
            time.sleep(.5)
    if victims:raise RuntimeError("our tagged process group did not exit")

def observation_stream(read_block):
    """Yield observation events without blocking the caller for long.

    read_block() returns None on timeout, b"" on EOF, or raw bytes.
    Yields: a valid observation dict, None for a transient miss/timeout,
    {"stop": True} for an explicit stop frame, {"eof": True} on EOF.
    """
    pending = b""
    while True:
        block = read_block()
        if block is None:
            yield None
            continue
        if block == b"":
            yield {"eof": True}
            return
        pending += block
        while b"\n" in pending:
            line, pending = pending.split(b"\n", 1)
            observation = json.loads(line)
            if observation.get("stop"):
                yield {"stop": True}
                return
            if observation.get("missing") or (
                    "missing" not in observation and not observation["known"] and not observation["cards"]):
                yield None
                continue
            remaining = min(30, observation.get("fresh_for_s", 0))
            if remaining <= 0:
                yield None
                continue
            yield observation


def cached_observations():
    import select

    def read_block():
        if not select.select([0], [], [], 0.5)[0]:
            return None
        return os.read(0, 65536)

    yield from observation_stream(read_block)


def healthy_observation(row):
    cards = row.get("cards") if row else None
    return bool(row and row.get("known") and row.get("container") == "running" and cards
                and all(c.get("health", "").lower() in ("ok", "normal", "healthy")
                        for c in cards.values()))


class ObservationGuard:
    """Decide whether the running job still has trusted observation evidence.

    Feed polls are non-blocking; while the feed is missing/stale the host
    itself is re-checked every LOCAL_CHECK_INTERVAL_S seconds. step() returns:
      "ok"   - snap is trustworthy; caller checks foreign PIDs
      "stop" - stop frame / EOF from the controller
      "wait" - no evidence yet, still inside the grace window
      "lost" - neither feed nor local checks worked for > grace seconds
    """

    def __init__(self, probe, clock=time.time, grace=OBSERVER_GRACE_S,
                 interval=LOCAL_CHECK_INTERVAL_S):
        self.probe = probe
        self.clock = clock
        self.grace = grace
        self.interval = interval
        self.verified_at = clock()
        self.local_checked_at = None

    def step(self, item):
        now = self.clock()
        if item is not None:
            if item.get("stop") or item.get("eof"):
                return "stop", None
            if item.get("known") and item.get("cards"):
                self.verified_at = now
                return "ok", item
        if now - self.verified_at > self.grace:
            return "lost", None
        if now - self.verified_at > self.interval and (
                self.local_checked_at is None or now - self.local_checked_at >= self.interval):
            self.local_checked_at = now
            try:
                local = self.probe()
            except (OSError, subprocess.TimeoutExpired):
                local = None
            if healthy_observation(local):
                self.verified_at = now
                return "ok", local
        return "wait", None


def program_name(argv):
    """Short program label for interruption records."""
    args = [a for a in (argv or ()) if isinstance(a, str) and a]
    if not args:
        return 'unknown'
    index = 1 if Path(args[0]).name in ('bash', 'sh', 'python', 'python3', 'docker') else 0
    while index < len(args) and args[index].startswith('-'):
        index += 1
    if index >= len(args):
        return Path(args[0]).name
    if Path(args[0]).name in ('bash', 'sh'):
        command = str(args[index]).strip()
        for _ in range(8):
            match = re.match(r"^(?:cd|source|\.)\s+\S+\s*(?:&&\s*)?", command)
            if not match:
                match = re.match(r"^(?:export|set)\s+(?-i:[A-Za-z_][A-Za-z0-9_]*=\S*)\s*(?:&&\s*)?", command)
            if not match:
                match = re.match(r"^[A-Za-z_][A-Za-z0-9_]*=\S*\s*", command)
            if not match:
                break
            command = command[match.end():].lstrip()
        tokens = command.split()
        return _safe_program(tokens[0]) if tokens else 'unknown'
    return _safe_program(args[index])


def _safe_program(token):
    text = str(token or '')
    if SECRET_PATTERN.search(text) or '=' in text or '://' in text:
        return 'unknown'
    return Path(text).name or 'unknown'


SECRET_PATTERN = re.compile(r"(?i)(password|passwd|pwd|secret|token|api[_-]?key|auth|credential)")


def simple_redact(text):
    text = re.sub(r"://[^/\s:@]+:[^/\s@]+@", "://***@", str(text or ""))
    parts = str(text or "").split()
    out = []
    skip = False
    for part in parts:
        if skip:
            out.append("***")
            skip = False
            continue
        if SECRET_PATTERN.search(part):
            if "=" in part:
                out.append(part.split("=", 1)[0] + "=***")
            elif part.startswith("-"):
                out.append(part)
                skip = True
            else:
                out.append("***")
        else:
            out.append(part)
    return " ".join(out)[:240]


def record_run_fallback(service, payload):
    try:
        import ascend_npu_queue as queue
        with contextlib.closing(sqlite3.connect(str(service.DB), timeout=15)) as db:
            queue.initialize(db)
            queue.record_run(db, payload)
        return True
    except (OSError, ValueError, TypeError, sqlite3.Error, ImportError):
        return False


def interruption_kind(rc):
    return {76: 'external_conflict', 77: 'observer_abort'}.get(rc)


def published_exit_code(rc):
    return 76 if rc == 77 else rc


def should_retry(rc, retry_conflict, retry_failure):
    if rc in (76, 77):
        return bool(retry_conflict)
    if rc == 78:
        return False
    return bool(retry_failure) and rc not in (130, 143, 255)


def report_interruption(service, payload):
    """POST to the local service; fall back to a direct SQLite write."""
    import urllib.request
    try:
        request = urllib.request.Request(service.URL + "/api/interruptions",
                                         data=service.pack(payload), method="POST",
                                         headers={"Content-Type": "application/json"})
        with service.LOCAL_HTTP.open(request, timeout=3) as response:
            response.read()
        return True
    except (OSError, ValueError):
        pass
    try:
        service.record_interruption(payload)
        return True
    except (OSError, ValueError, TypeError, sqlite3.Error):
        return False


def api_request(service, route, method="GET", body=None, token_required=False, timeout=30):
    import urllib.error
    import urllib.request
    headers = {}
    data = None
    if body is not None:
        data = service.pack(body)
        headers["Content-Type"] = "application/json"
    if token_required:
        headers["X-NPU-Pool-Token"] = service.api_token()
    request = urllib.request.Request(service.URL + route, data=data, headers=headers, method=method)
    try:
        with service.LOCAL_HTTP.open(request, timeout=timeout) as response:
            raw = response.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise ApiError(f"HTTP {exc.code}: {detail}", status=exc.code) from None
    return json.loads(raw) if raw.strip().startswith(("{", "[")) else raw


class ApiError(RuntimeError):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


def run_reserved(d, use_cache=False):
    deadline = d.get('stop_at_epoch')
    if deadline is not None and time.time() >= deadline:
        return 130
    token = d.get('token') or uuid.uuid4().hex
    owner = dict(project=d.get('project') or 'unknown', host=d.get('host'),
                 started=int(time.time()), pid=os.getpid(),
                 argv=d.get('argv_redacted') or simple_redact(' '.join(d.get('argv') or ()))[:200])
    with host_lease(token, owner) as acquired:
        if not acquired:return RETRY
        try:
            if not fits(inspect_node(True),d.get('model')):return RETRY
            time.sleep(2)
            if not fits(inspect_node(True),d.get('model')):return RETRY
        except (OSError, subprocess.TimeoutExpired):
            return RETRY
        if deadline is not None and time.time() >= deadline:
            return 130
        hard_stop = d.get('hard_stop_at_epoch')
        expected = d.get('expected_minutes')
        run_start = time.time()
        warned = False
        overrun = False
        stopped=[]
        def request_stop(sig,frame):
            stopped.append(sig)
        for sig in (signal.SIGTERM,signal.SIGHUP,signal.SIGINT):signal.signal(sig,request_stop)
        print(f"NPU_POOL_HOST={d['host']} container={CONTAINER}",flush=True)
        env = ['-e', 'NPU_POOL_HOST=' + d['host'], '-e', 'NPU_POOL_TOKEN=' + token]
        # Unavailable image identity disables downstream cache reuse, never admission.
        try:
            ident = subprocess.check_output(["docker","inspect","--type","container",
                "--format","{{.Image}}",CONTAINER],timeout=8,stderr=subprocess.DEVNULL).decode().strip()
            if re.fullmatch(r"sha256:[0-9a-f]{64}",ident):
                env.extend(["-e","NPU_POOL_IMAGE_ID="+ident])
        except (OSError, subprocess.SubprocessError):
            pass
        for key, value in (('NPU_POOL_RESERVATION_ID', d.get('reservation_id')),
                           ('NPU_POOL_ATTEMPT', d.get('attempt')),
                           ('NPU_POOL_RESUME', d.get('resume')),
                           ('NPU_POOL_PREV_HOST', d.get('prev_host')),
                           ('NPU_POOL_PREV_EXIT_CODE', d.get('prev_exit_code'))):
            if value is not None:
                env += ['-e', f'{key}={value}']
        workdir = d.get('workdir') or ''
        if not isinstance(workdir, str) or not workdir.startswith('/'):
            workdir = '/mnt/share'
        child=subprocess.Popen(['docker','exec','-w',workdir,*env,CONTAINER,*d['argv']], stdin=subprocess.DEVNULL)
        conflict=False
        conflict_kind = None
        owned_starts={}
        feed = cached_observations() if use_cache else None
        guard = ObservationGuard(lambda: inspect_node(True))
        try:
            while True:
                now = time.time()
                if expected is not None and not warned and now - run_start >= float(expected) * 60:
                    warned = True
                    print(f"NPU_POOL_OVERRUN_WARN host={d['host']} expected_minutes={expected}",
                          file=sys.stderr, flush=True)
                if hard_stop is not None and now >= float(hard_stop):
                    overrun = True
                    print(f"NPU_POOL_DURATION_EXCEEDED host={d['host']} hard_cap_hit",
                          file=sys.stderr, flush=True)
                    break
                if stopped or (deadline is not None and time.time() >= deadline):break
                rc=child.poll()
                if rc is not None:
                    if rc in (RETRY, 76, 77, 78): return 1
                    return rc if rc>=0 else 128-rc
                if feed is not None:
                    try:
                        item=next(feed)
                    except StopIteration:
                        item={"eof": True}
                else:
                    # No live feed (legacy selector or after the feed ended):
                    # wait briefly, the guard re-checks the host locally.
                    try:
                        child.wait(timeout=0.5)
                        continue
                    except subprocess.TimeoutExpired:
                        item=None
                verdict, snap = guard.step(item)
                if verdict == "stop":
                    break
                if verdict == "lost":
                    conflict=True
                    conflict_kind='observer_abort'
                    print(f"NPU_POOL_CONFLICT kind=observer_abort host={d['host']} foreign_pids=[] "
                          f"known=False reason=no observation for >{OBSERVER_GRACE_S}s",
                          file=sys.stderr,flush=True)
                    break
                if verdict != "ok":
                    continue
                if child.poll() is not None:
                    continue
                try:
                    allowed=container_pids()
                except (OSError, RuntimeError, subprocess.SubprocessError):
                    allowed=set()
                outsiders=foreign_pids(snap,token,allowed,owned_starts)
                if outsiders:
                    conflict=True
                    conflict_kind = 'external_conflict'
                    print(f"NPU_POOL_CONFLICT kind={conflict_kind} host={d['host']} foreign_pids={sorted(set(outsiders))} known={snap['known']} reason={snap.get('reason','')}", file=sys.stderr,flush=True)
                    break
        finally:
            terminate_tagged(token)
            if child.poll() is None:
                try:child.wait(timeout=6)
                except subprocess.TimeoutExpired:child.terminate()
        if conflict_kind == 'external_conflict':
            return 76
        if conflict_kind == 'observer_abort':
            return 77
        if overrun:
            return 78
        return 130

def encode(x):
    return base64.urlsafe_b64encode(json.dumps(x,ensure_ascii=True,separators=(",",":")).encode()).decode()


STREAM_BOOT = """import os, sys
size = int(sys.argv.pop(1))
body = bytearray()
while len(body) < size:
    chunk = os.read(0, min(65536, size - len(body)))
    if not chunk:
        raise SystemExit(2)
    body.extend(chunk)
__file__ = '<npu-pool>'
exec(compile(bytes(body), __file__, 'exec'))
"""


def send_observations(ssh, program, host, flags, deadline=None, log=None, cancel_event=None):
    import ascend_npu_service as service
    stream = dict(stdout=log, stderr=subprocess.STDOUT) if log is not None else {}
    child = subprocess.Popen(ssh, stdin=subprocess.PIPE, creationflags=flags, **stream)
    try:
        child.stdin.write(program)
        child.stdin.flush()
        generation = None
        last_missing = 0.0

        def stop_remote():
            with contextlib.suppress(OSError):
                child.stdin.write(service.pack({"stop": True}) + b"\n")
                child.stdin.flush()
            with contextlib.suppress(OSError):
                child.stdin.close()

        while child.poll() is None:
            if cancel_event is not None and cancel_event.is_set():
                stop_remote()
                return 130
            if deadline is not None and time.time() >= deadline:
                stop_remote()
                return 130
            try:
                snapshot = service.cached()
            except RuntimeError:
                now = time.time()
                if now - last_missing >= 5:
                    last_missing = now
                    with contextlib.suppress(OSError):
                        child.stdin.write(service.pack({
                            "known": False, "missing": True, "reason": "local service unavailable",
                            "generation": -1, "fresh_for_s": 0, "cards": {}}) + b"\n")
                        child.stdin.flush()
                try:
                    return child.wait(timeout=1.5)
                except subprocess.TimeoutExpired:
                    continue
            if generation != snapshot["generation"]:
                row = snapshot["rows"][host]
                good = row["known"] and row["container"] == "running" and all(
                    card["health"].lower() in ("ok", "normal", "healthy") for card in row["cards"].values())
                message = dict(known=good, missing=not row["known"],
                               reason=row.get("reason", ""), generation=snapshot["generation"],
                               fresh_for_s=service.STALE - (time.time() - snapshot["time"]),
                               cards={i: {"processes": [{"pid": p["pid"]} for p in c["processes"]]}
                                      for i, c in row["cards"].items()})
                child.stdin.write(service.pack(message) + b"\n")
                child.stdin.flush()
                generation = snapshot["generation"]
            try:
                return child.wait(timeout=1.5)
            except subprocess.TimeoutExpired:
                pass
        return child.returncode
    except OSError as exc:
        pipe_closed = isinstance(exc, (BrokenPipeError, ConnectionResetError)) or (
            os.name == "nt" and getattr(exc, "winerror", None) in (109, 232, 233))
        if pipe_closed or child.poll() is not None:
            return child.wait(timeout=25)
        raise
    finally:
        with contextlib.suppress(OSError):
            child.stdin.close()
        if child.poll() is None:
            try:
                child.wait(timeout=25)
            except subprocess.TimeoutExpired:
                child.terminate()
                child.wait()


def remote(host, action, payload=None, live=False, container=None, log=None, cancel_event=None):
    parts=["python3","-","--node-action",action]
    program=SOURCE.read_bytes()
    if payload is not None:
        program=("import sys\nsys.argv.extend(['--payload','"+encode(payload)+"'])\n").encode()+program
    if live:
        parts = ["python3", "-u", "-c", STREAM_BOOT, str(len(program)), "--node-action", "run-with-cache"]
    parts += ["--target-container", container if container is not None else load_inventory()[host]]
    ssh=["ssh","-T","-o","BatchMode=yes","-o","ConnectTimeout=3","-o","ServerAliveInterval=20",
         "-o","ServerAliveCountMax=3","-o","UpdateHostKeys=no","-o","StrictHostKeyChecking=accept-new",
         "root@"+host, " ".join(shlex.quote(x) for x in parts)]
    flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    if live:
        return send_observations(ssh, program, host, flags, (payload or {}).get('stop_at_epoch'),
                                 log=log, cancel_event=cancel_event)
    timeout = 26 if action == "start-container" else 9.5
    p=subprocess.run(ssh, input=program, capture_output=True, timeout=timeout, creationflags=flags)
    if p.returncode:
        detail=p.stderr.decode(errors="replace").strip().splitlines()
        raise RuntimeError(detail[-1] if detail else f"ssh exit {p.returncode}")
    return json.loads(p.stdout.decode().strip().splitlines()[-1])

def owner_label(owner):
    """Dashboard/CLI wording for the lease holder."""
    project = owner.get('project') if isinstance(owner, dict) else None
    return f'本机项目 {project} 占用' if project and project != 'unknown' else '本服务占用'


def brief(rep,details,stream):
    print(rep['utc'],file=stream)
    if rep.get('local_error'):
        print(f"⚠ 本机采集代码异常：{rep['local_error']}（不是服务器故障，修脚本并重启服务）", file=stream)
    forecast = rep.get("conflict_forecast")
    if forecast:
        print(f"未来 {forecast['expected_minutes']:g} 分钟冲突估计 · 最多 {forecast['history_days']} 天历史", file=stream)
        if forecast.get("error"):
            print(f"无法读取冲突模型历史，回退到原排序（{forecast['error']}）", file=stream)
    risk_header = "冲突估计 / 样本  " if forecast else ""
    print(f"优先级  地址              容器         空闲卡   2h忙率    24h忙率   24h忙/有效/采样  {risk_header}占用卡或原因",file=stream)
    for h,v in rep['rows'].items():
        u=v['usage'];u2=v.get('usage_2h') or u;known=v['known']
        rank=str(rep['eligible'].index(h)+1) if h in rep['eligible'] else '—'
        why=','.join(map(str,v['occupied'])) if known else v['reason']
        if v.get('reserved'):
            ext = v.get('external_occupied')
            holder = owner_label(v.get('owner'))
            tag = holder if (known and isinstance(ext, list) and not ext) or not v['occupied'] else f'{holder}（含外部冲突）'
            why = (why + ' ' + tag).strip()
        if not why and not v['eligible']:
            minimum = rep.get('min_external_idle_s')
            current = v.get('external_idle_s', 0)
            if minimum is not None and current <= minimum and fits(v):
                why = f'空闲观察 {current} 秒，需超过 {minimum} 秒'
            else:
                why = '型号、健康状态或容器不匹配'
        rate_2h=f"{100*u2['busy_rate']:.1f}%" if u2['busy_rate'] is not None else '未知'
        rate_24h=f"{100*u['busy_rate']:.1f}%" if u['busy_rate'] is not None else '未知'
        risk_text = ""
        if forecast:
            probability = v.get("conflict_probability")
            samples = v.get("conflict_known_outcomes", 0)
            estimate = f"{probability:.1%}" if probability is not None else "样本不足"
            risk_text = f"{estimate} / {samples:<8} " if v['eligible'] and not forecast.get("error") else "—                "
        print(f"{rank:<5} {h:<17} {v['container']:<12} {str(8-len(v['occupied']))+'/8' if known else '?':<8} {rate_2h:<9} {rate_24h:<9} {str(u['busy_samples'])+'/'+str(u['samples'])+'/'+str(u['attempts']):<17} {risk_text}{why or '—'}",file=stream)
        if details and known:
            print('      '+'  '.join(f"{i}: {c['hbm_mb']}/{c['capacity_mb']} MiB ({len(c['processes'])} PID)" for i,c in v['cards'].items()),file=stream)

def main():
    global CONTAINER
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--json', action='store_true')
    parser.add_argument('--details', action='store_true')
    parser.add_argument('--select', action='store_true', help='从本机观测缓存选择八卡空闲节点')
    parser.add_argument('--wait', action='store_true', help='无可用机器时等待服务的下一次采样')
    parser.add_argument('--interval', type=float, default=10, help=argparse.SUPPRESS)
    parser.add_argument('--arch', default=DEFAULT_ARCH, help='目标 NPU 代际：A5（默认）或 A3')
    parser.add_argument('--model', default=None, help='卡片型号（默认跟随 --arch）')
    parser.add_argument('--only', choices=HOSTS, help='限定本次可选主机')
    parser.add_argument('--exclude', action='append', choices=HOSTS, default=[], help='仅本次派发跳过指定主机，可重复')
    parser.add_argument('--preferred', choices=HOSTS, default=PREFERRED, help='历史指标相同后的优先节点')
    parser.add_argument('--project', default=default_project(),
                        help='看板上标识占用方，默认取当前目录名（如 megakernel）')
    parser.add_argument('--count', type=int, help='按优先级返回 N 台同属一个连通池的机器，一行一台')
    parser.add_argument('--pick', metavar='HOST[,HOST...]',
                        help='显式指定多机（逗号分隔）；主机须在当前候选内且同属一个 HCCL 连通池')
    parser.add_argument('--hccl-probe', action='store_true', help='用一轮 all-reduce 刷新机器间 HCCL 连通池')
    parser.add_argument('--hccl-hosts', help='只探测这些主机，逗号分隔')
    parser.add_argument('--recover', action='store_true', help='断开陈旧 PPP 会话，让 VPN 客户端重拨')
    parser.add_argument('--expected-minutes', type=float, help='预计占用分钟数，按这段时间内的历史冲突估计排序')
    parser.add_argument('--task-key', help='任务签名（用于历史实际时长的下限）')
    parser.add_argument('--max-attempts', type=int, help='预约最大尝试次数')
    parser.add_argument('--reserve', action='store_true', help='提交持久化预约（配合 --run）')
    parser.add_argument('--follow', action='store_true', help='提交预约并跟踪日志到结束')
    parser.add_argument('--queue', action='store_true', help='查看预约队列')
    parser.add_argument('--reservation-status', help='查看某预约状态')
    parser.add_argument('--reservation-logs', help='查看某预约日志')
    parser.add_argument('--reservation-cancel', help='取消某预约')
    parser.add_argument('--tail', type=int, default=200, help='日志尾部行数')
    parser.add_argument('--allow-duplicate', action='store_true', help='允许同命令存在多个活跃预约')
    parser.add_argument('--max-wait-minutes', type=float, help='最多为低忙窗口等待的分钟数（配合 --wait）')
    parser.add_argument('--latest-start-epoch', type=int, help='最晚开始时间（Unix 秒），只约束开始前的等待')
    parser.add_argument('--fallback-on-wait-timeout', action='store_true', help='等待低忙窗口超时后仍按普通候选立即派发')
    parser.add_argument('--stop-at-epoch', type=int, help='到指定 Unix 时间停止派发及运行，并清理本次租约')
    parser.add_argument('--serve', action='store_true', help='运行本地 10 秒观测服务')
    parser.add_argument('--ensure-service', action='store_true', help='确保本地服务已启动并显示状态')
    parser.add_argument('--next-sample', action='store_true', help='等待后台服务再完成一次定时采样')
    parser.add_argument('--dashboard', help='另外导出当前看板快照')
    parser.add_argument('--save-json', help='另外导出当前 JSON 快照')
    parser.add_argument('--raw-dir', help='从本机历史库按采样代次导出原始 npu-smi 文本')
    parser.add_argument('--retry-on-conflict', action='store_true', help='遇到外部任务时重新派发可安全重跑的命令')
    parser.add_argument('--retry-on-failure', action='store_true', help='命令确认退出且可安全重跑时重新选机')
    parser.add_argument('--run', nargs=argparse.REMAINDER, help='持锁复核后在容器内执行')
    parser.add_argument('--node-action', choices=['query','start-container','run','run-with-cache'], help=argparse.SUPPRESS)
    parser.add_argument('--target-container', default=CONTAINER, help=argparse.SUPPRESS)
    parser.add_argument('--payload', help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.arch = str(args.arch or DEFAULT_ARCH).strip().upper()
    if args.arch not in ARCH_MODELS:
        parser.error('--arch 只能是 A5 或 A3')
    if args.model is None:
        args.model = ARCH_MODELS[args.arch]
    elif args.model != ARCH_MODELS[args.arch]:
        parser.error('--model 与 --arch 不一致（A5=Ascend950DT，A3=Ascend910）')
    if args.stop_at_epoch is not None and not args.run:
        parser.error('--stop-at-epoch 需要与 --run 一起使用')
    if args.stop_at_epoch is not None and time.time() >= args.stop_at_epoch:
        return 130
    if args.expected_minutes is not None and (not math.isfinite(args.expected_minutes) or args.expected_minutes <= 0):
        parser.error('--expected-minutes 必须是大于零的有限数值')
    if (args.run or args.reserve) and args.expected_minutes is None:
        parser.error('--run/--reserve 必须按实际预估机时传 --expected-minutes')
    if (args.reserve or args.follow) and not args.run:
        parser.error('--reserve/--follow 需要与 --run 一起使用')
    if args.max_wait_minutes is not None and (not math.isfinite(args.max_wait_minutes) or args.max_wait_minutes <= 0):
        parser.error('--max-wait-minutes 必须是大于零的有限数值')
    if args.max_wait_minutes is not None and not (args.wait or args.reserve or args.follow):
        parser.error('--max-wait-minutes 需要与 --wait/--reserve/--follow 一起使用')
    if args.latest_start_epoch is not None and not (args.wait or args.reserve or args.follow):
        parser.error('--latest-start-epoch 需要与 --wait/--reserve/--follow 一起使用')
    if args.count is not None and args.count < 1:
        parser.error('--count 必须大于等于 1')
    if args.pick is not None and not str(args.pick).strip():
        parser.error('--pick 需要逗号分隔的主机列表')
    if args.pick and args.select:
        parser.error('--pick 不能与 --select 同时使用')
    if args.pick and args.run:
        parser.error('--pick 是选机接口，不能与 --run 同时使用；请分别调用')
    if args.node_action:
        CONTAINER = args.target_container
    if args.node_action == 'query':
        print(json.dumps(inspect_node(), ensure_ascii=True))
        return 0
    if args.node_action == 'start-container':
        print(json.dumps(start_container(), ensure_ascii=True))
        return 0
    if args.node_action in ('run','run-with-cache'):
        return run_reserved(json.loads(base64.urlsafe_b64decode(args.payload)),
                            use_cache=args.node_action == 'run-with-cache')
    if args.run == [] or args.interval < 1:
        parser.error('轮询间隔至少一秒，--run 后需提供命令')

    if args.hccl_probe:
        import ascend_npu_hccl as hccl
        hosts = [h for h in (args.hccl_hosts.split(',') if args.hccl_hosts else load_inventory())
                 if h in HOSTS]
        if not hosts:
            parser.error('--hccl-hosts 里没有清单内的主机')
        if args.hccl_hosts:
            clusters = hccl.load_clusters()["clusters"]
            free = hccl.free_devices(hccl.current_snapshot())
            notes = []
            for host in hosts:
                if not free.get(host):
                    notes.append(dict(host=host, cluster='-', members=[], ok=False, skipped=True))
                    continue
                cluster, evidence, reason = hccl.assign(host, clusters)
                if cluster is None:
                    notes.append(dict(host=host, cluster='-', members=[], ok=False,
                                      skipped=False, reason=reason))
                else:
                    notes.append(dict(host=host, cluster=cluster['id'], members=cluster['members'],
                                      ok=True, skipped=False, reason=reason))
        else:
            clusters, notes = hccl.build_clusters(hosts)
        hccl.save_clusters({"clusters": clusters})
        for note in notes:
            state = 'skipped' if note.get('skipped') else ('joined' if note['ok'] else ('busy' if note.get('reason') in ('busy-clusters','unreachable') else 'new'))
            print(f"{note['host']:<17} {state:<7} cluster={note['cluster']} members={','.join(note['members'])}")
        print(f"clusters={len(clusters)} saved -> {hccl.CLUSTERS}")
        return 0

    import ascend_npu_service as service
    if args.recover:
        print(json.dumps(service.recover_vpn(), ensure_ascii=False))
        return 0
    if args.serve:
        return service.serve()
    if args.ensure_service:
        info = service.ensure_service()
        if (not args.json and not args.select and not args.run and not args.count and not args.pick
                and not (args.reserve or args.follow or args.queue or args.reservation_status
                         or args.reservation_logs or args.reservation_cancel)):
            print(f"本机服务 PID {info['pid']}  {info['url']}/  每 10 秒采样", flush=True)
    if args.queue or args.reservation_status or args.reservation_logs or args.reservation_cancel:
        service.ensure_service()
        try:
            if args.queue:
                data = api_request(service, "/api/reservations")
                print(json.dumps(data, ensure_ascii=False))
                return 0
            if args.reservation_status:
                print(json.dumps(api_request(service, f"/api/reservations/{args.reservation_status}"),
                                 ensure_ascii=False))
                return 0
            if args.reservation_logs:
                data = api_request(service, f"/api/reservations/{args.reservation_logs}"
                                            f"/logs?tail={int(args.tail)}")
                if isinstance(data, dict):
                    print(data.get("text", ""), end="")
                else:
                    print(data, end="")
                return 0
            data = api_request(service, f"/api/reservations/{args.reservation_cancel}/cancel",
                               method="POST", body={}, token_required=True)
            print(json.dumps(data, ensure_ascii=False))
            return 0
        except RuntimeError as exc:
            print(str(exc), file=sys.stderr)
            return 2
    if (args.reserve or args.follow or (args.wait and args.run)) and args.run:
        service.ensure_service()
        payload = dict(project=args.project, task_key=args.task_key, argv=args.run,
                       expected_minutes=args.expected_minutes, only_host=args.only,
                       exclude_hosts=args.exclude, preferred_host=args.preferred,
                       model=args.model, arch=args.arch, retry_on_conflict=args.retry_on_conflict,
                       retry_on_failure=args.retry_on_failure, max_attempts=args.max_attempts,
                       stop_at_epoch=args.stop_at_epoch, allow_duplicate=args.allow_duplicate)
        if args.max_wait_minutes is not None:
            payload["max_wait_minutes"] = args.max_wait_minutes
        if args.latest_start_epoch is not None:
            payload["expires_at"] = args.latest_start_epoch
        try:
            created = api_request(service, "/api/reservations", method="POST", body=payload,
                                  token_required=True)
        except RuntimeError as exc:
            print(str(exc), file=sys.stderr)
            return 2
        rid = created["id"]
        print(rid, flush=True)
        if not (args.follow or (args.wait and args.run)):
            return 0
        offset = 0
        errors = 0

        def flush_logs(position):
            try:
                logs = api_request(service, f"/api/reservations/{rid}/logs?offset={position}"
                                            f"&tail={int(args.tail)}")
            except (RuntimeError, OSError, ValueError):
                return position
            if isinstance(logs, dict):
                text = logs.get("text") or ""
                if text:
                    sys.stdout.write(text)
                    sys.stdout.flush()
                return logs.get("next_offset", position)
            if logs:
                sys.stdout.write(logs)
                sys.stdout.flush()
            return position

        try:
            while True:
                try:
                    status = api_request(service, f"/api/reservations/{rid}")
                    errors = 0
                except (RuntimeError, OSError, ValueError) as exc:
                    if isinstance(exc, ApiError) and exc.status == 404:
                        print(f"预约不存在：{rid}", file=sys.stderr)
                        return 1
                    errors += 1
                    if errors >= 30:
                        print(f"服务持续不可用：{exc}", file=sys.stderr)
                        return 2
                    time.sleep(1.0)
                    continue
                offset = flush_logs(offset)
                if status.get("status") in ("done", "failed", "expired", "cancelled"):
                    for _ in range(50):
                        advanced = flush_logs(offset)
                        if advanced == offset:
                            break
                        offset = advanced
                    code = status.get("last_exit_code")
                    if status.get("status") == "done":
                        return 0
                    if isinstance(code, int) and code > 0:
                        code = 76 if code == 77 else code
                        return code
                    return 1
                time.sleep(1.0)
        except KeyboardInterrupt:
            print(f"\n已停止跟踪；预约仍在服务端：{rid}（取消：-ReservationCancel {rid}）", file=sys.stderr)
            return 130
    snapshot = service.cached()
    if args.next_sample:
        snapshot = service.cached(after=snapshot['generation'])
    avoid = set()
    wait_deadline = None
    if args.max_wait_minutes is not None:
        wait_deadline = time.time() + args.max_wait_minutes * 60
    if args.latest_start_epoch is not None:
        wait_deadline = (args.latest_start_epoch if wait_deadline is None
                         else min(wait_deadline, args.latest_start_epoch))
    policy = service.load_config()
    enforcement = policy.get("enforcement") or {}
    prepared = None
    if args.run and args.expected_minutes is not None:
        try:
            prepared = api_request(service, "/api/dispatch/prepare", method="POST", body=dict(
                project=args.project, task_key=args.task_key, argv=args.run, arch=args.arch,
                expected_minutes=args.expected_minutes, only=args.only, exclude=args.exclude))
        except RuntimeError as exc:
            print(str(exc), file=sys.stderr)
            return 2
    run_minutes = prepared["effective_minutes"] if prepared else args.expected_minutes
    declared_minutes = args.expected_minutes if args.expected_minutes is not None else run_minutes
    if args.fallback_on_wait_timeout and run_minutes is not None:
        short_max = float((policy.get("admission") or {}).get("short_task_max_minutes", 10))
        effective_for_gate = run_minutes
        if effective_for_gate > short_max and not enforcement.get("allow_fallback_bypass", False):
            print("长任务不允许通过 --fallback-on-wait-timeout 绕过低忙准入", file=sys.stderr)
            return 1
    while True:
        if args.stop_at_epoch is not None and time.time() >= args.stop_at_epoch:
            return 130
        rows = snapshot['rows']
        forecast, risk = service.forecast_conflicts(snapshot, run_minutes)
        policy = service.load_config()
        blocked = set(policy["blacklist"])
        ranking = service.ranked(rows, args.model, args.preferred, risk=risk, blacklist=blocked,
                                 min_seconds=policy["min_external_idle_s"], arch=args.arch)
        snapshot['model'] = args.model
        snapshot['arch'] = args.arch
        snapshot['eligible'] = ranking
        snapshot['rows'] = {h: dict(rows[h], eligible=h in ranking)
                            for h in ranking + [host for host in rows if host not in ranking]}
        if forecast is not None:
            snapshot['conflict_forecast'] = forecast
            for host in ranking:
                estimate = risk.get(host, {})
                snapshot['rows'][host].update(conflict_probability=estimate.get('probability'),
                                              conflict_known_outcomes=estimate.get('known_outcomes', 0))
        admission = None
        if run_minutes is not None:
            admission = service.evaluate_admission(snapshot, run_minutes, risk=risk,
                                                   policy=policy, only=args.only, exclude=args.exclude,
                                                   arch=args.arch)
            snapshot['admission'] = admission
            snapshot['admitted'] = admission['admitted']
        if args.raw_dir:
            service.export_raw(snapshot, args.raw_dir)
        if args.save_json and Path(args.save_json).resolve() != service.LATEST:
            atomic_write(args.save_json, service.pack(snapshot))
        if args.dashboard and Path(args.dashboard).resolve() != service.PAGE:
            from ascend_npu_dashboard import render
            atomic_write(args.dashboard, render(snapshot).encode('utf-8'))
        if args.json:
            print(json.dumps(snapshot, ensure_ascii=False), flush=True)
        elif not args.select and not args.count and not args.pick:
            brief(snapshot, args.details, sys.stdout)
        if admission is not None:
            choices = list(admission['admitted'])
        else:
            choices = [h for h in snapshot['eligible'] if h not in args.exclude and (not args.only or h == args.only)]
        if not choices and args.wait and wait_deadline is not None and time.time() >= wait_deadline:
            if args.fallback_on_wait_timeout:
                fallback = [h for h in snapshot['eligible']
                            if h not in args.exclude and (not args.only or h == args.only)]
                if fallback:
                    print("等待低忙窗口超时，回退到普通候选：" + ", ".join(fallback), file=sys.stderr, flush=True)
                    choices = fallback
                else:
                    print("等待低忙窗口超时且没有普通候选", file=sys.stderr, flush=True)
                    return 1
            else:
                if admission is not None and admission.get('deferred'):
                    print("等待低忙窗口超时，未派发：" + "; ".join(
                        f"{h}: {'/'.join(reasons)}" for h, reasons in admission['deferred'].items()),
                        file=sys.stderr, flush=True)
                else:
                    print("等待低忙窗口超时，没有候选", file=sys.stderr, flush=True)
                return 1
        if args.pick:
            import ascend_npu_hccl as hccl
            requested = [h.strip() for h in str(args.pick).split(',') if h.strip()]
            if not requested:
                print("--pick 需要至少一个主机（逗号分隔）", file=sys.stderr)
                return 2
            if args.count is not None and len(set(requested)) != args.count:
                print(f"--pick 指定 {len(set(requested))} 台，与 --count {args.count} 不一致", file=sys.stderr)
                return 2
            picked, rejected = hccl.pick_explicit(requested, choices, hccl.load_clusters()["clusters"])
            if rejected:
                seen = set()
                for host in requested:
                    if host in seen:
                        continue
                    seen.add(host)
                    reason = rejected.get(host)
                    if not reason:
                        continue
                    row = (snapshot.get('rows') or {}).get(host) or {}
                    if reason == 'not-eligible':
                        if host not in (snapshot.get('rows') or {}):
                            detail = '不在主机清单/快照中'
                        elif host in args.exclude:
                            detail = '已被 --exclude 排除'
                        elif args.only and host != args.only:
                            detail = f'--only 限定为 {args.only}'
                        elif row.get('blacklisted'):
                            detail = '已拉黑'
                        elif not row.get('known'):
                            detail = '观测不可用' + (': ' + row.get('reason') if row.get('reason') else '')
                        elif admission and host in (admission.get('deferred') or {}):
                            detail = '/'.join(admission['deferred'][host])
                        else:
                            detail = '不在当前候选（eligible/admitted）中'
                    elif reason == 'no-cluster':
                        detail = '不在任何 HCCL 连通池中（先跑 -HcclProbe）'
                    elif reason == 'mixed-cluster':
                        detail = '所选主机不在同一个 HCCL 连通池'
                    elif reason == 'duplicate':
                        detail = '重复指定'
                    else:
                        detail = str(reason)
                    print(f"--pick 无效: {host}: {detail}", file=sys.stderr)
                print("提示：可用 -Json 或 /api/latest 查看 eligible 与 clusters 后再指定 -Pick", file=sys.stderr)
                return 1
            for host in picked:
                print(host, flush=True)
            return 0
        if args.count:
            import ascend_npu_hccl as hccl
            picked = hccl.pick(choices, hccl.load_clusters()["clusters"], args.count)
            if not picked:
                print(f"没有成员数≥{args.count} 且当前可调度的连通池；"
                      f"可调度 {len(choices)} 台，先跑 -HcclProbe 更新连通池", file=sys.stderr)
                if admission is not None:
                    print(f"（基础合格 {len(snapshot['eligible'])} 台，满足预计 "
                          f"{run_minutes:g} 分钟低忙准入 {len(admission['admitted'])} 台）",
                          file=sys.stderr)
                return 1
            for host in picked:
                print(host, flush=True)
            return 0
        if not args.run:
            if args.select and choices:
                print(choices[0], flush=True)
            if choices or not args.wait:
                return int(args.select and not choices)
        else:
            # A failed worker may still look free in the last snapshot. Prefer
            # another node in its priority tier before trying a last-resort host.
            choices.sort(key=lambda h: (h in service.LAST_RESORT_HOSTS, h in avoid))
            for host in choices:
                if time.time() - snapshot['time'] > service.STALE:
                    break
                if args.stop_at_epoch is not None and time.time() >= args.stop_at_epoch:
                    return 130
                dispatch_token = uuid.uuid4().hex
                lease_id = hashlib.sha256(dispatch_token.encode()).hexdigest()[:16]
                started_at = time.time()
                run_payload = {'model':args.model,'argv':args.run,'host':host,
                               'stop_at_epoch':args.stop_at_epoch,
                               'project':args.project,
                               'token':dispatch_token,
                               'argv_redacted':(prepared or {}).get('argv_redacted')
                               or simple_redact(' '.join(args.run or ()))}
                if run_minutes is not None:
                    run_payload['expected_minutes'] = run_minutes
                if prepared and prepared.get('hard_cap_minutes'):
                    run_payload['hard_stop_at_epoch'] = started_at + float(prepared['hard_cap_minutes']) * 60
                if prepared:
                    run_payload['task_key'] = prepared.get('task_key') or args.task_key
                rc = remote(host, 'run', run_payload, live=True)
                if rc != RETRY:
                    outcome = ('done' if rc == 0 else
                               'external_conflict' if rc == 76 else
                               'observer_abort' if rc == 77 else
                               'duration_exceeded' if rc == 78 else
                               'stopped' if rc in (130, 143) else 'failed')
                    runtime = round(time.time() - started_at, 1)
                    run_record = dict(
                            lease_id=lease_id, attempt=1, host=host, project=args.project,
                            task_key=(prepared or {}).get('task_key') or args.task_key or 'generic',
                            program=program_name(args.run),
                            argv=(prepared or {}).get('argv_redacted') or simple_redact(' '.join(args.run or ())),
                            declared_minutes=declared_minutes, effective_minutes=run_minutes,
                            hard_cap_minutes=(prepared or {}).get('hard_cap_minutes') or 0,
                            admission_tier=(admission or {}).get('tier', 'short'),
                            penalty_multiplier=(prepared or {}).get('penalty_multiplier', 1.0),
                            hist_floor_minutes=(prepared or {}).get('hist_floor_minutes'),
                            busyness_at_start=(snapshot['rows'].get(host) or {}).get('busyness'),
                            idle_s_at_start=(snapshot['rows'].get(host) or {}).get('external_idle_s'),
                            started_at=started_at, ended_at=time.time(), runtime_s=runtime,
                            exit_code=rc, outcome=outcome)
                    try:
                        api_request(service, "/api/runs", method="POST", body=run_record)
                    except (RuntimeError, OSError, ValueError):
                        if not record_run_fallback(service, run_record):
                            print("运行审计写入失败（接口与本地库均失败）", file=sys.stderr)
                if rc in (76, 77):
                    detail = {'reason': '', 'foreign_pids': None}
                    try:
                        recent = service.cached()
                        row = (recent.get('rows') or {}).get(host) or {}
                        detail['reason'] = row.get('reason') or ''
                        cards = row.get('cards') or {}
                        pids = []
                        for card in row.get('external_occupied') or []:
                            processes = (cards.get(str(card)) or cards.get(card) or {}).get('processes') or []
                            pids.extend(p.get('pid') for p in processes if p.get('pid'))
                        detail['foreign_pids'] = sorted({p for p in pids if p}) or None
                    except (OSError, ValueError, TypeError, RuntimeError):
                        pass
                    ok = report_interruption(service, dict(
                        lease_id=lease_id, ts=time.time(), host=host,
                        project=args.project, program=program_name(args.run),
                        argv=(prepared or {}).get('argv_redacted') or simple_redact(' '.join(args.run or ())),
                        kind=interruption_kind(rc),
                        started_at=started_at,
                        runtime_s=round(time.time() - started_at, 1),
                        expected_minutes=run_minutes,
                        busyness_at_start=snapshot['rows'].get(host, {}).get('busyness'),
                        foreign_pids=detail['foreign_pids'], reason=detail['reason']))
                    if not ok:
                        print("打断记录写入失败（接口与本地库均失败）", file=sys.stderr)
                if rc == 0:
                    return 0
                if rc == RETRY:
                    continue
                retry = should_retry(rc, args.retry_on_conflict, args.retry_on_failure)
                avoid.add(host)
                if not retry:
                    if rc not in (130, 143):
                        recent = service.cached()
                        _, recent_risk = service.forecast_conflicts(recent, run_minutes)
                        alternatives = [h for h in service.ranked(recent['rows'], args.model, args.preferred, risk=recent_risk, blacklist=blocked, min_seconds=policy['min_external_idle_s'], arch=args.arch)
                                        if h != host and h not in args.exclude and (not args.only or h == args.only)]
                        print("本机最新缓存中的其他空闲候选 " + (", ".join(alternatives) or "无"), file=sys.stderr)
                    return published_exit_code(rc)
                if set(choices).issubset(avoid) and len(avoid) > 1:
                    avoid = {host}
                break
            else:
                if not args.wait:
                    return 1
        snapshot = service.cached(after=int(time.time() // service.PERIOD))


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(2)
