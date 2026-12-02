"""Start/stop helpers: local python workers (pid files + psutil) and docker containers."""
from __future__ import annotations

import json
import os
import subprocess
import sys

import psutil

from . import common as C

WORKERS = {
    "generator": "cern.generator",
    "cassandra_to_kafka": "cern.cassandra_to_kafka",
    "reconstructor": "cern.reconstructor",
    "cassandra_sink": "cern.cassandra_sink",
    "clickhouse_sink": "cern.clickhouse_sink",
    "open_sink": "cern.open_sink",
    "open_migrator": "cern.open_migrator",
}


# ---------------- local python workers ----------------
def _pidfile(name):
    return C.RUNTIME / "pids" / f"{name}.json"


def worker_proc(name):
    try:
        d = json.loads(_pidfile(name).read_text())
        p = psutil.Process(d["pid"])
        if abs(p.create_time() - d["created"]) > 2 or p.status() == psutil.STATUS_ZOMBIE:
            return None
        return p
    except Exception:
        return None


def stop_requested(name) -> bool:
    return C.stop_file(name).exists()


def start_worker(name, *extra):
    if worker_proc(name):
        return f"{name} already running"
    C.stop_file(name).unlink(missing_ok=True)
    logf = open(C.RUNTIME / "logs" / f"{name}.log", "ab")
    kw = {}
    if os.name == "nt":
        kw["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW
    else:
        kw["start_new_session"] = True
    p = subprocess.Popen(
        [sys.executable, "-u", "-m", WORKERS[name], *map(str, extra)],
        cwd=C.ROOT, stdout=logf, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, **kw,
    )
    _pidfile(name).write_text(json.dumps({"pid": p.pid, "created": psutil.Process(p.pid).create_time()}))
    return f"{name} started (pid {p.pid})"


def stop_worker(name, timeout=60):
    p = worker_proc(name)
    if not p:
        return f"{name} not running"
    C.stop_file(name).write_text("stop")  # graceful: worker finishes its current unit of work
    try:
        p.wait(timeout)
        msg = f"{name} stopped gracefully"
    except psutil.TimeoutExpired:
        p.terminate()
        try:
            p.wait(5)
        except psutil.TimeoutExpired:
            p.kill()
        msg = f"{name} did not stop in {timeout}s - terminated"
    C.stop_file(name).unlink(missing_ok=True)
    return msg


# ---------------- docker ----------------
def docker(*args, timeout=120):
    try:
        r = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout, cwd=C.ROOT)
        return r.returncode, ((r.stdout or "") + (r.stderr or "")).strip()
    except FileNotFoundError:
        return 127, "docker CLI not found"
    except subprocess.TimeoutExpired:
        return 124, "docker command timed out"


def container_states() -> dict[str, str]:
    rc, out = docker("ps", "-a", "--format", "{{.Names}}|{{.Status}}", timeout=15)
    states = {}
    if rc == 0:
        for line in out.splitlines():
            if "|" in line:
                n, s = line.split("|", 1)
                states[n.strip()] = s.strip()
    return states


def compose_up():
    rc, out = docker("compose", "-f", str(C.ROOT / "docker-compose.yml"), "up", "-d", timeout=1800)
    return out[-300:] if out else ("done" if rc == 0 else f"failed (rc={rc})")


def container_start(name):
    return docker("start", name)[1]


def container_stop(name):
    return docker("stop", "-t", "60", name, timeout=120)[1]


def container_logs(name, n=40):
    return docker("logs", "--tail", str(n), name, timeout=20)[1]