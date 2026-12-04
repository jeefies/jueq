"""Shared CLI helpers."""
from __future__ import annotations

import os
import subprocess
import sys
import time

from ..config import load_config
from ..store import Store
from ..util import lock_is_held, safe_name


def _ctx():
    cfg = load_config()
    return cfg, Store(cfg["root"])


def worker_running(store) -> bool:
    try:
        return lock_is_held(store.p("worker.lock"))
    except RuntimeError:
        return False


def _task(store, ref):
    t = store.find_task(ref)
    if t is None:
        sys.exit(f"jueq: no task {ref!r}")
    return t


def _send(store, verb, target=None, wait=10.0, **args):
    path = store.put_intent(verb, target, **args)
    if not worker_running(store):
        print("worker is not running; the request is queued (start it with `jueq worker start`)")
        return False
    end = time.time() + wait
    while time.time() < end and os.path.exists(path):
        time.sleep(0.2)
    if os.path.exists(path):
        print("worker has not picked up the request yet; it stays queued")
        return False
    return True


def _git(cwd):
    try:
        c = subprocess.run(["git", "-C", cwd, "rev-parse", "--short", "HEAD"], capture_output=True,
                           text=True, timeout=5)
        if c.returncode:
            return None
        d = subprocess.run(["git", "-C", cwd, "status", "--porcelain", "--untracked-files=no"],
                           capture_output=True, text=True, timeout=5)
        return {"commit": c.stdout.strip(), "dirty": bool(d.stdout.strip())}
    except (OSError, subprocess.SubprocessError):
        return None


def default_name(argv) -> str:
    """'python train.py --lr 1' -> 'train'; 'sh -c "..."' -> 'sh'; './run.sh' -> 'run'."""
    for x in argv[1:]:
        if x.startswith("-"):
            if x in ("-c", "-m"):
                break
            continue
        if "/" in x or os.path.splitext(x)[1] in (".py", ".sh", ".bash", ".R", ".jl", ".lua", ".pl"):
            return safe_name(os.path.splitext(os.path.basename(x))[0])[:24] or "task"
        break
    return safe_name(os.path.splitext(os.path.basename(argv[0]))[0])[:24] or "task"


def _csv(values):
    return [x for v in values or [] for x in v.split(",") if x]
