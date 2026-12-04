"""Everything that touches the QROOT directory layout."""
from __future__ import annotations

import json
import os
import secrets
import time

from .util import FileLock, append_jsonl, iso, read_json, write_json


class Store:
    def __init__(self, root: str):
        self.root = root
        for d in ("tasks", "control", "runs", "logs", "state"):
            os.makedirs(os.path.join(root, d), exist_ok=True)

    def p(self, *parts) -> str:
        return os.path.join(self.root, *parts)

    # ---- tasks ---------------------------------------------------------
    def task_path(self, task_id: str) -> str:
        return self.p("tasks", task_id + ".json")

    def load_tasks(self) -> tuple[dict, list[str]]:
        """Return ({id: task}, [broken file names])."""
        tasks, broken = {}, []
        for fn in sorted(os.listdir(self.p("tasks"))):
            if not fn.endswith(".json") or fn.startswith("."):
                continue
            try:
                t = read_json(self.p("tasks", fn))
                tasks[t["id"]] = t
            except (ValueError, KeyError, TypeError):
                broken.append(fn)
        return tasks, broken

    def save_task(self, task: dict) -> None:
        write_json(self.task_path(task["id"]), task)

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

    def event(self, kind: str, **payload) -> None:
        append_jsonl(self.p("events.jsonl"), {"t": iso(), "kind": kind, **payload})

    def read_events(self, n: int = 50) -> list[dict]:
        try:
            with open(self.p("events.jsonl"), encoding="utf-8") as f:
                lines = f.readlines()[-n:]
        except FileNotFoundError:
            return []
        return [json.loads(x) for x in lines if x.strip()]

    def log_path(self, run_id: str) -> str:
        return self.p("logs", run_id + ".log")

    def run_dir(self, run_id: str) -> str:
        return self.p("runs", run_id)
