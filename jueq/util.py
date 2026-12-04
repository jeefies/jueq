"""Small stdlib helpers: atomic JSON files, file locks, durations, time."""
from __future__ import annotations

import json
import os
import re
import tempfile
import time
from datetime import datetime, timezone

try:  # Linux / macOS
    import fcntl
except ImportError:  # pragma: no cover - Windows (development only)
    fcntl = None
    import msvcrt


def now() -> float:
    return time.time()


def iso(ts: float | None = None) -> str:
    ts = now() if ts is None else ts
    return datetime.fromtimestamp(ts, timezone.utc).astimezone().isoformat(timespec="seconds")


def read_json(path: str, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return default


def write_json(path: str, data) -> None:
    """Atomically replace `path` with `data` (temp file in the same dir + os.replace)."""
    d = os.path.dirname(path) or "."
    os.makedirs(d, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=d, prefix=".tmp.", suffix=".json")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=1)
            f.write("\n")
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def append_jsonl(path: str, record: dict) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


class FileLock:
    """Exclusive advisory lock on a file. `blocking=False` raises BlockingIOError if held."""

    def __init__(self, path: str, blocking: bool = True):
        self.path, self.blocking, self.fd = path, blocking, None

    def acquire(self) -> "FileLock":
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            if fcntl:
                fcntl.flock(self.fd, fcntl.LOCK_EX | (0 if self.blocking else fcntl.LOCK_NB))
            else:  # pragma: no cover
                mode = msvcrt.LK_LOCK if self.blocking else msvcrt.LK_NBLCK
                try:
                    msvcrt.locking(self.fd, mode, 1)
                except OSError as e:
                    raise BlockingIOError(str(e)) from e
        except BaseException:
            os.close(self.fd)
            self.fd = None
            raise
        return self

    def release(self) -> None:
        if self.fd is not None:
            if not fcntl:  # pragma: no cover
                try:
                    os.lseek(self.fd, 0, 0)
                    msvcrt.locking(self.fd, msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            os.close(self.fd)  # closing releases flock
            self.fd = None

    __enter__ = acquire

    def __exit__(self, *exc):
        self.release()


def lock_is_held(path: str) -> bool:
    """True if some process holds a flock on `path`. Probes with a shared non-blocking lock."""
    if not fcntl:  # pragma: no cover
        raise RuntimeError("lock probing requires Linux")
    try:
        fd = os.open(path, os.O_RDONLY)
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    finally:
        os.close(fd)  # releases our probe lock if we got it
    return False


_DUR = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([smhd]?)\s*$")
_UNIT = {"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400}


def parse_duration(text) -> float:
    """'90' -> 90s, '10m' -> 600, '6h' -> 21600, '1.5d'. Numbers pass through."""
    if isinstance(text, (int, float)):
        return float(text)
    m = _DUR.match(str(text))
    if not m:
        raise ValueError(f"bad duration: {text!r}")
    return float(m.group(1)) * _UNIT[m.group(2)]


def fmt_duration(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    s = int(seconds)
    h, rem = divmod(s, 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}"


def safe_name(text: str) -> str:
    """Make a string usable as a file-name component."""
    return re.sub(r"[^A-Za-z0-9._@:=+-]", "_", text).replace(":", "-")
