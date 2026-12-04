"""Local execution backend: launch / probe / stop Runs, find our processes (design §6.2, §6.9)."""
from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import time

from .util import lock_is_held, read_json, write_json

RUNNER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "runner.py")
STARTING_GRACE_S = 30


def proc_start(pid: int):
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            data = f.read().decode()
        return int(data[data.rindex(")") + 2:].split()[19])
    except (OSError, ValueError, IndexError):
        return None


class LocalBackend:
    def __init__(self, root: str, starting_grace_s: float = STARTING_GRACE_S):
        self.runs = os.path.join(root, "runs")
        self.grace = starting_grace_s
        self.children: list = []

    def _d(self, run_id, *f):
        return os.path.join(self.runs, run_id, *f)

    def launch(self, run_id: str, spec: dict) -> None:
        """Idempotent: a run that exists is left alone; a run that never got going is redone."""
        if os.path.exists(self._d(run_id, "spec.json")):
            st = self.probe(run_id)
            if not (st["state"] == "lost" and not st["started"]):
                return
            shutil.rmtree(self._d(run_id), ignore_errors=True)   # crashed between spec and runner
        os.makedirs(self._d(run_id), exist_ok=True)
        write_json(self._d(run_id, "spec.json"), spec)
        env = dict(os.environ)
        env.pop("JUEQ_RUN_ID", None)
        err = open(self._d(run_id, "runner.err"), "ab")
        self.children.append(subprocess.Popen(
            [sys.executable, "-I", RUNNER, self._d(run_id)], start_new_session=True,
            stdin=subprocess.DEVNULL, stdout=err, stderr=err, close_fds=True, env=env))
        err.close()

    def reap(self) -> None:
        self.children = [c for c in self.children if c.poll() is None]

    def probe(self, run_id: str) -> dict:
        spec_path = self._d(run_id, "spec.json")
        if not os.path.exists(spec_path):
            return {"state": "absent"}
        has_proc = os.path.exists(self._d(run_id, "proc.json"))
        held = lock_is_held(self._d(run_id, "lock"))
        ex = read_json(self._d(run_id, "exit.json"))
        if ex is not None:
            if held:
                ex = dict(ex, residual=True)
            return {"state": "exited", "exit": ex, "started": has_proc or ex.get("reason") != "spawn_error"}
        if held:
            return {"state": "running", "started": has_proc}
        if has_proc:
            return {"state": "lost", "started": True}
        if time.time() - os.path.getmtime(spec_path) < self.grace:
            return {"state": "starting", "started": False}
        return {"state": "lost", "started": False}

    def stop(self, run_id: str, grace_s: float) -> None:
        """Idempotent stop request. Never signals anything whose identity we cannot confirm."""
        if not lock_is_held(self._d(run_id, "lock")):
            return
        pj = read_json(self._d(run_id, "proc.json"))
        if not pj:
            return  # runner is still spawning; next tick will retry
        rp = pj["runner_pid"]
        if proc_start(rp) == pj["runner_start"]:
            try:
                os.kill(rp, signal.SIGTERM)  # runner does TERM -> grace -> KILL on the group
                return
            except ProcessLookupError:
                pass
        # runner is gone but the group still holds the lock: signal the group ourselves
        if proc_start(pj["child_pgid"]) not in (pj["child_start"], None):
            return  # group leader pid was reused by an unrelated process
        sj = self._d(run_id, "stop.json")
        first = (read_json(sj) or {}).get("first")
        if first is None:
            write_json(sj, {"first": time.time()})
            sig = signal.SIGTERM
        else:
            sig = signal.SIGKILL if time.time() - first > grace_s else signal.SIGTERM
        try:
            os.killpg(pj["child_pgid"], sig)
        except (ProcessLookupError, PermissionError):
            pass

    def ours_pids(self, run_ids) -> set[int]:
        """Processes belonging to live runs: by process group or by JUEQ_RUN_ID in environ."""
        run_ids = set(run_ids)
        pgids = set()
        for rid in run_ids:
            pj = read_json(self._d(rid, "proc.json"))
            if pj:
                pgids.add(pj["child_pgid"])
        ours = set()
        needles = [f"JUEQ_RUN_ID={r}".encode() for r in run_ids]
        for name in os.listdir("/proc"):
            if not name.isdigit():
                continue
            pid = int(name)
            try:
                if os.getpgid(pid) in pgids:
                    ours.add(pid)
                    continue
                with open(f"/proc/{pid}/environ", "rb") as f:
                    env = f.read()
            except (OSError, ProcessLookupError):
                continue
            env = b"\0" + env + b"\0"
            if any(b"\0" + n + b"\0" in env for n in needles):
                ours.add(pid)
        return ours
