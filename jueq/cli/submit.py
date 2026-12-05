"""add / retry / wait."""
from __future__ import annotations

import os
import socket
import sys
import time

from .. import gates as gates_mod
from ..config import load_plugins
from ..model import ACTIVE, TERMINAL, new_task, sort_key
from ..services import Catalog
from ..util import iso, parse_duration, safe_name
from .common import _csv, _ctx, _git, _task, default_name, worker_running

# `blocked` cannot progress by itself (a dependency failed), so `wait` must not hang on it
SETTLED = TERMINAL + ("blocked",)


def cmd_add(a):
    cfg, store = _ctx()
    if not a.argv:
        sys.exit("jueq add: missing command after --")
    qname = a.queue or cfg["default_queue"]
    q = cfg["queues"].get(qname)
    if q is None:
        sys.exit(f"jueq add: unknown queue {qname!r} (have: {', '.join(cfg['queues'])})")
    d = q.get("defaults", {})
    resources = dict(d.get("resources", {}))
    for kv in a.res or []:
        k, _, v = kv.partition("=")
        resources[k] = int(v or 1)
    resources = {k: v for k, v in resources.items() if v}
    for k, v in resources.items():
        r = cfg["resources"].get(k)
        if r is None:
            sys.exit(f"jueq add: unknown resource {k!r}")
        if r["kind"] == "counted" and v > r["capacity"]:
            sys.exit(f"jueq add: {k}={v} exceeds capacity {r['capacity']}")
        if r["kind"] == "indexed" and isinstance(r["units"], list) and v > len(r["units"]):
            sys.exit(f"jueq add: {k}={v} exceeds {len(r['units'])} units")
    needs = list(d.get("needs", [])) + _csv(a.needs)
    if needs:
        cat = Catalog(cfg)
        for ref in needs:
            try:
                cat.spec(ref)
            except KeyError:
                sys.exit(f"jueq add: unknown service {ref!r} (have: {', '.join(cat.refs()) or 'none'})")
            except Exception as e:
                sys.exit(f"jueq add: service {ref!r}: {e}")
    gates = list(d.get("gates", [])) + (a.gate or [])
    _, gate_classes = load_plugins(cfg)
    for g in gates:
        try:
            gates_mod.parse(g, gate_classes)
        except ValueError as e:
            sys.exit(f"jueq add: {e}")
    tasks = store.load_tasks()[0]
    deps = {}
    for key in ("after", "after_any"):
        deps[key] = []
        for ref in _csv(getattr(a, key)):
            t = store.find_task(ref, tasks)
            if t is None:
                sys.exit(f"jueq add: dependency {ref!r} not found")
            deps[key].append(t["id"])
    if a.name and any(t["name"] == a.name and t["state"] not in TERMINAL for t in tasks.values()):
        sys.exit(f"jueq add: an unfinished task is already named {a.name!r}")
    cwd = os.path.abspath(a.cwd or os.getcwd())
    env = {} if a.clean_env else dict(os.environ)
    env.pop("JUEQ_RUN_ID", None)
    for kv in a.env or []:
        k, _, v = kv.partition("=")
        env[k] = v
    seq = store.alloc_seq()
    name = a.name or default_name(a.argv)
    t = new_task(
        id=f"{seq:04d}_{safe_name(name)[:40]}", seq=seq, name=name, argv=list(a.argv), cwd=cwd, env=env,
        queue=qname, resources=resources, needs=needs, gates=gates, priority=a.priority,
        timeout_s=parse_duration(a.timeout) if a.timeout else None, retries=a.retries,
        on_end=a.on_end or [], note=a.note or "", retry_of=getattr(a, "retry_of", None), **deps,
        submitted={"time": iso(), "by": f"{os.environ.get('USER', '?')}@{socket.gethostname()}",
                   "host": socket.gethostname(), "git": _git(cwd)})
    t["state"] = "held" if a.hold else "pending"
    t["history"].append({"time": iso(), "from": None, "to": t["state"], "why": "add"})
    store.save_task(t)
    store.put_intent("wake")
    ahead = sum(1 for x in tasks.values() if x["queue"] == qname and x["state"] in ("pending",) + ACTIVE
                and sort_key(x, cfg["queues"]) < sort_key(t, cfg["queues"]))
    out = sys.stderr if (a.wait or a.follow) else sys.stdout
    print(f"{t['id']}  queue={qname}  ahead={ahead}", file=out)
    if not worker_running(store):
        print("note: worker is not running (`jueq worker start`)", file=out)
    if a.wait or a.follow:
        sys.exit(_wait(store, [t["id"]], interval=1.0, follow=a.follow, to_stderr=True))


def cmd_retry(a):
    cfg, store = _ctx()
    old = _task(store, a.task)
    if old["state"] not in TERMINAL:
        sys.exit(f"jueq retry: {old['id']} is {old['state']}")
    seq = store.alloc_seq()
    keep = {k: old[k] for k in ("argv", "cwd", "env", "queue", "resources", "needs", "gates",
                                "after", "after_any", "priority", "timeout_s", "retries", "on_end", "note")}
    t = new_task(id=f"{seq:04d}_{safe_name(old['name'])[:40]}", seq=seq, name=old["name"],
                 retry_of=old["id"], submitted=dict(old["submitted"], time=iso()), **keep)
    t["history"].append({"time": iso(), "from": None, "to": "pending", "why": f"retry of {old['id']}"})
    store.save_task(t)
    store.put_intent("wake")
    print(t["id"])


def cmd_wait(a):
    """Block until all given tasks are terminal. Exit 0 if all done, 1 if any is not, 2 on timeout."""
    _, store = _ctx()
    ids = [_task(store, r)["id"] for r in a.tasks]
    sys.exit(_wait(store, ids, a.timeout, a.interval))


def _wait(store, ids, timeout=None, interval=1.0, follow=False, to_stderr=False) -> int:
    to_stderr = to_stderr or follow
    end = time.time() + parse_duration(timeout) if timeout else None
    streams = {}                      # run_id -> file offset (follow mode)
    last_reason = None
    while True:
        tasks = store.load_tasks()[0]
        states = {i: tasks[i]["state"] for i in ids}
        if follow:
            t = tasks[ids[0]]
            if t["state"] in ("pending", "preparing") and t["wait_reason"] != last_reason:
                last_reason = t["wait_reason"]
                print(f"[jueq] {t['id']} {t['state']}: {last_reason or ''}", file=sys.stderr, flush=True)
            for run in t["runs"]:
                streams[run["run_id"]] = _stream(run["log"], streams.get(run["run_id"], 0))
        if all(s in SETTLED for s in states.values()):
            break
        if end and time.time() > end:
            for i, s in states.items():
                print(f"{i}: {s}", file=sys.stderr if to_stderr else sys.stdout)
            return 2
        time.sleep(interval)
    out = sys.stderr if to_stderr else sys.stdout
    for i, s in states.items():
        print(("[jueq] " if to_stderr else "") + f"{i}: {s}"
              + ("" if s == "done" else f" ({tasks[i].get('fail_reason') or tasks[i].get('wait_reason') or ''})"),
              file=out)
    return 0 if all(s == "done" for s in states.values()) else 1


def _stream(path, offset) -> int:
    try:
        with open(path, "rb") as f:
            f.seek(offset)
            chunk = f.read()
    except FileNotFoundError:
        return offset
    if chunk:
        sys.stdout.write(chunk.decode("utf-8", "replace"))
        sys.stdout.flush()
    return offset + len(chunk)
