"""Read-only views: ls, show, log, res, svc, events, prune."""
from __future__ import annotations

import contextlib
import io
import json
import os
import sys
import time

from ..model import ACTIVE, TERMINAL, sort_key
from ..util import fmt_duration, parse_duration
from .common import _ctx, _send, _task, worker_running


def _info(t):
    if t["state"] in ("pending", "held", "blocked", "preparing"):
        return t["wait_reason"] or ("held" if t["state"] == "held" else "")
    if t["state"] == "running":
        s = " ".join(f"{k}={','.join(v) if isinstance(v, list) else v}" for k, v in t["alloc"].items())
        return s + (f" (stopping: {t['stop_request']})" if t["stop_request"] else "")
    last = t["runs"][-1] if t["runs"] else {}
    if t["state"] == "done":
        return "exit 0"
    return t.get("fail_reason") or (f"exit {last.get('exit')}" if last else t["state"])


def _elapsed(t):
    if not t["runs"]:
        return None
    from datetime import datetime
    r = t["runs"][-1]
    start = datetime.fromisoformat(r["start"]).timestamp()
    end = datetime.fromisoformat(r["end"]).timestamp() if r.get("end") else time.time()
    return end - start


def cmd_ls(a):
    cfg, store = _ctx()
    tasks, broken = store.load_tasks()
    pending = {}
    for _, it in store.list_intents():
        if it.get("target"):
            pending.setdefault(it["target"], []).append(it["verb"])
    rows = []
    cutoff = time.time() - 86400
    for t in sorted(tasks.values(), key=lambda t: (t["state"] in TERMINAL, sort_key(t, cfg))):
        if a.queue and t["queue"] != a.queue:
            continue
        if t["state"] in TERMINAL and not a.all:
            from datetime import datetime
            last = t["history"][-1]["time"]
            if datetime.fromisoformat(last).timestamp() < cutoff:
                continue
        rows.append(t)
    if a.json:
        print(json.dumps(rows, ensure_ascii=False, indent=1))
        return
    qs = store.load_queues_state()
    paused = [q for q, s in qs.items() if s.get("paused")]
    pos, seen = {}, {}
    for t in rows:                        # rows are already in scheduling order
        if t["state"] in ("pending", "held", "blocked"):
            seen[t["queue"]] = seen.get(t["queue"], 0) + 1
            pos[t["id"]] = seen[t["queue"]]
    lines = [f"worker: {'running' if worker_running(store) else 'NOT running'}"
             + (f"   paused: {', '.join(paused)}" if paused else ""),
             f"{'ID':<28} {'QUEUE':<8} {'STATE':<10} {'ELAPSED':>9}  INFO"]
    for t in rows:
        info = (f"#{pos[t['id']]} " if t["id"] in pos else "") + _info(t)
        info += f"  (queued: {','.join(pending[t['id']])})" if t["id"] in pending else ""
        lines.append(f"{t['id'][:28]:<28} {t['queue'][:8]:<8} {t['state']:<10} "
                     f"{fmt_duration(_elapsed(t)):>9}  {info}")
    lines += [f"{b:<28} {'?':<8} {'BROKEN':<10}" for b in broken]
    print("\n".join(lines))


def cmd_ls_entry(a):
    if not a.watch:
        return cmd_ls(a)
    try:
        while True:
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                cmd_ls(a)
            sys.stdout.write("\033[H\033[2J" + time.strftime("%H:%M:%S  (Ctrl-C to quit)\n") + buf.getvalue())
            sys.stdout.flush()
            time.sleep(a.interval)
    except KeyboardInterrupt:
        pass


def cmd_prune(a):
    """Archive finished tasks older than --older-than (records move to archive/, logs stay)."""
    _, store = _ctx()
    from datetime import datetime
    tasks = store.load_tasks()[0]
    cutoff = time.time() - parse_duration(a.older_than)
    needed = {d for t in tasks.values() if t["state"] not in TERMINAL for d in t["after"] + t["after_any"]}
    victims = [t for t in tasks.values() if t["state"] in TERMINAL and t["id"] not in needed
               and (t.get("hooks") or {}).get("state") != "pending"
               and datetime.fromisoformat(t["history"][-1]["time"]).timestamp() < cutoff]
    for t in sorted(victims, key=lambda t: t["seq"]):
        print(("would archive " if a.dry_run else "archived ") + f"{t['id']} ({t['state']})")
        if not a.dry_run:
            store.archive_task(t)
    print(f"{len(victims)} task(s){' (dry run)' if a.dry_run else ''}")


def cmd_show(a):
    _, store = _ctx()
    t = store.find_task(a.task) or store.find_archived(a.task)
    if t is None:
        sys.exit(f"jueq: no task {a.task!r}")
    t = dict(t)
    if not a.env:
        t["env"] = f"<{len(t['env'])} variables; --env to show>"
    print(json.dumps(t, ensure_ascii=False, indent=1))


def cmd_log(a):
    _, store = _ctx()
    t = _task(store, a.task)
    if not t["runs"]:
        sys.exit(f"jueq log: {t['id']} has not run yet")
    run = t["runs"][(a.run - 1) if a.run else -1]
    path = run["log"]
    if not os.path.exists(path):
        sys.exit(f"jueq log: {path} does not exist yet")
    with open(path, "rb") as f:
        lines = f.readlines()
        sys.stdout.write(b"".join(lines[-a.lines:]).decode("utf-8", "replace"))
        sys.stdout.flush()
        while a.follow:
            chunk = f.read()
            if chunk:
                sys.stdout.write(chunk.decode("utf-8", "replace"))
                sys.stdout.flush()
            else:
                cur = store.find_task(t["id"])
                if cur["state"] != "running" or cur["run_id"] != run["run_id"]:
                    break
                time.sleep(0.5)


def cmd_res(a):
    cfg, store = _ctx()
    tasks = store.load_tasks()[0]
    inst = store.load_instances()
    for name, r in cfg["resources"].items():
        holders = []
        for t in tasks.values():
            if t["state"] in ACTIVE and name in t["alloc"]:
                holders.append(f"{t['id']}={t['alloc'][name]}")
        for k, i in inst.items():
            for src in (i.get("units") or {}, i.get("alloc") or {}):
                if name in src:
                    holders.append(f"{k}={src[name]}")
        if r["kind"] == "counted":
            cap = f"capacity {r['capacity']}"
        else:
            cap = "units " + (",".join(r["units"]) if isinstance(r["units"], list) else r["units"])
        idle = r.get("idle")
        rule = f"; needs {fmt_duration(idle['for_s'])} free of other users ({idle['sensor']})" if idle else ""
        if r.get("first"):
            rule += "; admitted first"
        if r.get("carve"):
            rule += "; each unit keeps " + ", ".join(f"{k}={v}" for k, v in r["carve"].items())
        print(f"{name}: {r['kind']}, {cap}{rule}\n    held by: {', '.join(holders) or '-'}")


def cmd_svc(a):
    _, store = _ctx()
    if a.action == "stop":
        if _send(store, "svc_stop", a.key, wait=10):
            ev = [e for e in store.read_events(20) if e.get("verb") == "svc_stop"]
            print(ev[-1]["result"] if ev else "ok")
        return
    tasks = store.load_tasks()[0]
    from ..model import instance_users
    users = instance_users(tasks.values())
    inst = store.load_instances()
    if not inst:
        print("no service instances")
    for k, i in inst.items():
        idle = f"idle {fmt_duration(time.time() - i['idle_since'])}" if i.get("idle_since") else ""
        print(f"{k:<32} {i['state']:<9} port={i.get('port')} run={i.get('run_id')} "
              f"users={','.join(users.get(k, [])) or '-'} {idle}")


def cmd_events(a):
    _, store = _ctx()
    for e in store.read_events(a.lines):
        t = e.pop("t")
        kind = e.pop("kind")
        print(t, kind, json.dumps(e, ensure_ascii=False))
