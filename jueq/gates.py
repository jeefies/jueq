"""Gates: task preconditions. probe() runs in observe (may do I/O); check() is pure."""
from __future__ import annotations

import os
import shutil
import subprocess
from datetime import datetime, timedelta

from . import config


class Gate:
    name = ""

    def __init__(self, arg: str):
        self.arg = arg

    def probe(self, task):
        return None

    def check(self, task, obs, view) -> tuple[bool, str]:
        raise NotImplementedError


class DiskFree(Gate):
    name = "disk_free"

    def __init__(self, arg):
        super().__init__(arg)
        gb, _, path = arg.partition(":")
        self.gb, self.path = float(gb), path or None

    def probe(self, task):
        path = self.path or task["cwd"] or "/"
        try:
            return {"path": path, "free_gb": shutil.disk_usage(path).free / 1e9}
        except OSError as e:
            return {"path": path, "error": str(e)}

    def check(self, task, obs, view):
        if not obs or "error" in obs:
            return False, f"disk_free: {obs.get('error') if obs else 'not probed'}"
        if obs["free_gb"] >= self.gb:
            return True, ""
        return False, f"disk_free: {obs['free_gb']:.1f}/{self.gb:g} GB at {obs['path']}"


class FileExists(Gate):
    name = "file"

    def probe(self, task):
        return os.path.exists(os.path.join(task["cwd"] or "", self.arg))

    def check(self, task, obs, view):
        return (True, "") if obs else (False, f"file: {self.arg} missing")


class NotBefore(Gate):
    name = "time"

    def __init__(self, arg):
        super().__init__(arg)
        hh, mm = arg.split(":")
        self.hm = (int(hh), int(mm))

    def check(self, task, obs, view):
        sub = datetime.fromisoformat(task["submitted"]["time"]) if task["submitted"].get("time") \
            else datetime.fromtimestamp(view.now).astimezone()
        target = sub.replace(hour=self.hm[0], minute=self.hm[1], second=0, microsecond=0)
        if target < sub:
            target += timedelta(days=1)
        if view.now >= target.timestamp():
            return True, ""
        return False, f"time: until {target.strftime('%m-%d %H:%M')}"


class Command(Gate):
    name = "cmd"
    _cache: dict = {}

    def probe(self, task):
        key = (self.arg, task["cwd"])
        if key not in Command._cache:          # one run per command per tick (cache reset by worker)
            try:
                rc = subprocess.run(["sh", "-c", self.arg], cwd=task["cwd"] or None, timeout=15,
                                    capture_output=True).returncode
            except subprocess.TimeoutExpired:
                rc = "timeout"
            except OSError as e:
                rc = str(e)
            Command._cache[key] = rc
        return Command._cache[key]

    def check(self, task, obs, view):
        return (True, "") if obs == 0 else (False, f"cmd: {obs}")


for _g in (DiskFree, FileExists, NotBefore, Command):
    config.BUILTIN_GATES[_g.name] = _g


def parse(spec: str, classes: dict | None = None) -> Gate:
    classes = classes or config.BUILTIN_GATES
    name, _, arg = spec.partition(":")
    cls = classes.get(name)
    if cls is None:
        raise ValueError(f"unknown gate {name!r}")
    if isinstance(cls, str):
        cls = config.load_obj(cls)
    try:
        return cls(arg)
    except (ValueError, IndexError) as e:
        raise ValueError(f"bad gate {spec!r}: {e}") from e
