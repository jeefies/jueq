"""Per-Run supervisor (design §6.2). Standalone: stdlib only, run as `python runner.py <run_dir>`.

Holds runs/<id>/lock for its whole life (the child inherits the fd), writes proc.json once the
child is spawned and exit.json when it ends. It is the only thing that signals the child's
process group: on timeout, and on SIGTERM from the worker (TERM -> grace -> KILL).
"""
import fcntl
import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone


def _iso():
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def _write(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def proc_start(pid):
    """Process start time in clock ticks (field 22 of /proc/<pid>/stat); None if gone."""
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            data = f.read().decode()
        return int(data[data.rindex(")") + 2:].split()[19])
    except (OSError, ValueError, IndexError):
        return None


def main(run_dir):
    spec = json.load(open(os.path.join(run_dir, "spec.json"), encoding="utf-8"))
    lock_fd = os.open(os.path.join(run_dir, "lock"), os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return 3  # another runner already owns this run
    os.set_inheritable(lock_fd, True)

    stop = {"at": None}
    signal.signal(signal.SIGTERM, lambda *_: stop.__setitem__("at", stop["at"] or time.monotonic()))
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGHUP, signal.SIG_IGN)

    env = dict(os.environ) if spec.get("inherit_env") else {}
    env.update(spec.get("env") or {})
    env["JUEQ_RUN_ID"] = os.path.basename(run_dir.rstrip("/"))
    os.makedirs(os.path.dirname(spec["log"]), exist_ok=True)
    log = open(spec["log"], "ab")
    started = time.monotonic()
    try:
        child = subprocess.Popen(spec["argv"], cwd=spec.get("cwd") or None, env=env,
                                 stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                 start_new_session=True, pass_fds=(lock_fd,),
                                 preexec_fn=_child_signals)
    except OSError as e:
        _write(os.path.join(run_dir, "exit.json"),
               {"exit_code": None, "signal": None, "reason": "spawn_error", "error": str(e),
                "end": _iso(), "duration_s": 0})
        return 0
    _write(os.path.join(run_dir, "proc.json"),
           {"runner_pid": os.getpid(), "runner_start": proc_start(os.getpid()),
            "child_pid": child.pid, "child_pgid": child.pid, "child_start": proc_start(child.pid),
            "start": _iso()})

    timeout, grace = spec.get("timeout_s"), float(spec.get("grace_s") or 60)
    reason, termed_at, killed = "exited", None, False
    while True:
        try:
            rc = child.wait(timeout=0.5)
            break
        except subprocess.TimeoutExpired:
            pass
        t = time.monotonic()
        if termed_at is None:
            if stop["at"] is not None:
                reason, termed_at = "stopped", t
            elif timeout and t - started > float(timeout):
                reason, termed_at = "timeout", t
            if termed_at is not None:
                _killpg(child.pid, signal.SIGTERM)
        elif not killed and t - termed_at > grace:
            _killpg(child.pid, signal.SIGKILL)
            killed = True
    if reason == "exited" and stop["at"] is not None:
        reason = "stopped"
    _write(os.path.join(run_dir, "exit.json"),
           {"exit_code": rc if rc >= 0 else None, "signal": -rc if rc < 0 else None,
            "reason": reason, "end": _iso(), "duration_s": round(time.monotonic() - started, 1)})
    return 0


def _child_signals():
    # ignored dispositions survive exec; give the task normal INT/HUP/TERM behaviour
    for s in (signal.SIGINT, signal.SIGHUP, signal.SIGTERM):
        signal.signal(s, signal.SIG_DFL)


def _killpg(pgid, sig):
    try:
        os.killpg(pgid, sig)
    except ProcessLookupError:
        pass


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
