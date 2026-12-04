"""Intents, worker lifecycle, config."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time

from ..config import load_config
from ..util import read_json
from .common import _ctx, _send, _task, worker_running


def cmd_intent(a):
    _, store = _ctx()
    if a.verb in ("pause", "resume"):
        if _send(store, a.verb, a.queue, now=getattr(a, "now", False)):
            print("ok")
        return
    t = _task(store, a.task)
    args = {}
    if a.verb == "mv":
        args["pos"] = a.pos
    if a.verb == "prio":
        args["priority"] = a.priority
    wait = 10.0
    if a.verb == "kill" and t["state"] == "running":
        _send(store, a.verb, t["id"], **args)
        if a.no_wait:
            return
        wait = load_config()["grace_s"] + 15
        end = time.time() + wait
        while time.time() < end and store.find_task(t["id"])["state"] == "running":
            time.sleep(0.5)
    else:
        _send(store, a.verb, t["id"], wait=wait, **args)
    print(f"{t['id']}: {store.find_task(t['id'])['state']}")


# ---------------------------------------------------------------------- worker / config
def cmd_worker(a):
    cfg, store = _ctx()
    running = worker_running(store)
    if a.action == "run":
        from ..worker import Worker
        sys.exit(Worker(cfg, store=store).loop())
    if a.action == "status":
        info = read_json(store.p("worker.json"), {})
        print(f"running pid={info.get('pid')} since {info.get('start')}" if running else "not running")
        sys.exit(0 if running else 3)
    if a.action in ("stop", "restart"):
        if running:
            _stop_worker(store)
        elif a.action == "stop":
            print("not running")
    if a.action in ("start", "ensure", "restart"):
        if running and a.action != "restart":
            if a.action == "start":
                print("already running")
            return
        _start_worker(store)


def _start_worker(store):
    env = dict(os.environ)       # make the package importable even when not pip-installed
    import jueq
    pkg_parent = os.path.dirname(os.path.dirname(os.path.abspath(jueq.__file__)))
    env["PYTHONPATH"] = os.pathsep.join(p for p in (pkg_parent, env.get("PYTHONPATH")) if p)
    env["JUEQ_ROOT"] = store.root
    with open(store.p("worker.log"), "ab") as log:
        subprocess.Popen([sys.executable, "-m", "jueq", "worker", "run"], start_new_session=True,
                         stdin=subprocess.DEVNULL, stdout=log, stderr=log, close_fds=True, env=env)
    for _ in range(100):
        time.sleep(0.1)
        if worker_running(store):
            print(f"worker started (log: {store.p('worker.log')})")
            return
    sys.exit("worker did not start; see " + store.p("worker.log"))


def _stop_worker(store):
    store.put_intent("worker_stop")
    for _ in range(150):
        time.sleep(0.2)
        if not worker_running(store):
            print("worker stopped (running tasks keep running)")
            live = store.load_instances()
            if live:
                print(f"note: {len(live)} service instance(s) still running: {', '.join(live)}; "
                      "they are reclaimed when a worker runs again (or `jueq svc stop` first)")
            return
    sys.exit("worker did not stop in time")


def cmd_config(a):
    cfg, _ = _ctx()
    print(json.dumps(cfg, ensure_ascii=False, indent=1, default=str))
    from ..worker import Worker
    w = Worker(cfg)
    for name in w.hub.sensors:
        print(f"sensor {name}: units={w.hub.units(name)} error={w.hub.errors.get(name)}")
