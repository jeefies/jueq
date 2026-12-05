"""Everything that touches the QROOT directory layout."""
from __future__ import annotations

import json
import os
import secrets
import shutil
import time

from .util import FileLock, append_jsonl, iso, read_json, write_json


class Store:
    def __init__(self, root: str):
        self.root = root
        if not os.path.isdir(root):
            # task files hold the submitter's full environment (tokens, keys): owner-only
            os.makedirs(root, mode=0o700, exist_ok=True)
            os.chmod(root, 0o700)
        for d in ("tasks", "control", "runs", "logs", "state"):
            os.makedirs(os.path.join(root, d), exist_ok=True)

    def p(self, *parts) -> str:
        return os.path.join(self.root, *parts)

    # ---- tasks ---------------------------------------------------------
    def task_path(self, task_id: str) -> str:
        return self.p("tasks", task_id + ".json")

    def load_tasks(self, shared: bool = False) -> tuple[dict, list[str]]:
        """Return ({id: task}, [broken file names]).

        shared=True (the worker): unchanged files (same mtime_ns and size) come from a parse cache
        and the returned dicts ARE the cached objects - callers must treat them as read-only.
        """
        tasks, broken, seen = {}, [], set()
        cache = self.__dict__.setdefault("_cache", {})
        for fn in sorted(os.listdir(self.p("tasks"))):
            if not fn.endswith(".json") or fn.startswith("."):
                continue
            path = self.p("tasks", fn)
            try:
                if shared:
                    st = os.stat(path)
                    key = (st.st_ino, st.st_mtime_ns, st.st_size)   # saves are os.replace: new inode
                    hit = cache.get(fn)
                    if hit and hit[0] == key:
                        t = hit[1]
                    else:
                        t = read_json(path)
                        cache[fn] = (key, t)
                    seen.add(fn)
                else:
                    t = read_json(path)
                tasks[t["id"]] = t
            except FileNotFoundError:
                continue
            except (ValueError, KeyError, TypeError):
                broken.append(fn)
        if shared:
            for fn in set(cache) - seen:
                del cache[fn]
        return tasks, broken

    def save_task(self, task: dict) -> None:
        write_json(self.task_path(task["id"]), task)

    def archive_task(self, task: dict) -> None:
        """Move a finished task record to archive/ and drop its run control dirs (logs stay)."""
        os.makedirs(self.p("archive", "tasks"), exist_ok=True)
        os.replace(self.task_path(task["id"]), self.p("archive", "tasks", task["id"] + ".json"))
        run_ids = [r["run_id"] for r in task.get("runs", [])]
        run_ids += [rid for rid, _ in (task.get("hooks") or {}).get("runs", [])]
        for rid in run_ids:
            shutil.rmtree(self.run_dir(rid), ignore_errors=True)

    def find_archived(self, ref: str) -> dict | None:
        d = self.p("archive", "tasks")
        if not os.path.isdir(d):
            return None
        for fn in sorted(os.listdir(d), reverse=True):
            tid = fn[:-5]
            if tid == ref or tid.split("_", 1)[0].lstrip("0") == ref.lstrip("0") \
                    or tid.split("_", 1)[-1] == ref:
                return read_json(os.path.join(d, fn))
        return None

    def find_task(self, ref: str, tasks: dict | None = None) -> dict | None:
        """Resolve an id, a sequence number or a name (latest task with that name)."""
        tasks = tasks if tasks is not None else self.load_tasks()[0]
        if ref in tasks:
            return tasks[ref]
        if ref.isdigit():
            for t in tasks.values():
                if t["seq"] == int(ref):
                    return t
        named = [t for t in tasks.values() if t["name"] == ref]
        return max(named, key=lambda t: t["seq"]) if named else None

    def alloc_seq(self) -> int:
        with FileLock(self.p("seq.lock")):
            n = int((read_json(self.p("seq"), 0) or 0)) + 1
            write_json(self.p("seq"), n)
        return n

    # ---- intents (CLI -> worker) ----------------------------------------
    def put_intent(self, verb: str, target: str | None = None, **args) -> str:
        name = f"{time.time_ns()}_{secrets.token_hex(3)}.json"
        rec = {"verb": verb, "target": target, "args": args, "time": iso(),
               "by": f"{os.environ.get('USER', os.environ.get('USERNAME', '?'))}@{os.getpid()}"}
        write_json(self.p("control", name), rec)
        return self.p("control", name)

    def list_intents(self) -> list[tuple[str, dict]]:
        out = []
        for fn in sorted(os.listdir(self.p("control"))):
            if fn.endswith(".json") and not fn.startswith("."):
                path = self.p("control", fn)
                try:
                    out.append((path, read_json(path)))
                except ValueError:
                    out.append((path, {"verb": "_broken"}))
        return out

    def consume_intent(self, path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass

    def control_mtime(self) -> float:
        return os.stat(self.p("control")).st_mtime

    # ---- worker-owned state -----------------------------------------------
    def load_instances(self) -> dict:
        return read_json(self.p("state", "instances.json"), {}) or {}

    def save_instances(self, inst: dict) -> None:
        write_json(self.p("state", "instances.json"), inst)

    def load_queues_state(self) -> dict:
        return read_json(self.p("state", "queues.json"), {}) or {}

    def save_queues_state(self, qs: dict) -> None:
        write_json(self.p("state", "queues.json"), qs)

    EVENTS_MAX_BYTES = 8 << 20          # then events.jsonl -> events.1.jsonl (one old generation kept)

    def event(self, kind: str, **payload) -> None:
        path = self.p("events.jsonl")
        append_jsonl(path, {"t": iso(), "kind": kind, **payload})
        try:
            if os.path.getsize(path) <= self.EVENTS_MAX_BYTES:
                return
            with FileLock(self.p("events.lock")):          # several writers may cross the limit at once
                if os.path.getsize(path) > self.EVENTS_MAX_BYTES:
                    os.replace(path, self.p("events.1.jsonl"))
        except FileNotFoundError:
            pass

    def read_events(self, n: int = 50) -> list[dict]:
        """Last n events, reading only the tail of the log (and of the previous generation if needed)."""
        lines = _tail_lines(self.p("events.jsonl"), n)
        if len(lines) < n:
            lines = _tail_lines(self.p("events.1.jsonl"), n - len(lines)) + lines
        out = []
        for x in lines:
            try:
                out.append(json.loads(x))
            except ValueError:                             # a line being written right now
                pass
        return out


    def log_path(self, run_id: str) -> str:
        return self.p("logs", run_id + ".log")

    def run_dir(self, run_id: str) -> str:
        return self.p("runs", run_id)


def _tail_lines(path: str, n: int, block: int = 64 << 10) -> list[str]:
    if n <= 0:
        return []
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            pos, data = f.tell(), b""
            while pos > 0 and data.count(b"\n") <= n:
                step = min(block, pos)
                pos -= step
                f.seek(pos)
                data = f.read(step) + data
    except FileNotFoundError:
        return []
    lines = [x.rstrip("\r") for x in data.decode("utf-8", "replace").split("\n") if x.strip()]
    if pos > 0:
        lines = lines[1:]                                  # first one may be cut in the middle
    return lines[-n:]
