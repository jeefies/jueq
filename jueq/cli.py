"""Command line. Only writes new task files and intents; never signals or spawns tasks (I2)."""
from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import socket
import subprocess
import sys
import time

from . import gates as gates_mod
from .config import load_config, load_plugins
from .model import ACTIVE, TERMINAL, new_task, sort_key
from .services import Catalog
from .store import Store
from .util import fmt_duration, iso, lock_is_held, parse_duration, read_json, safe_name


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


# ---------------------------------------------------------------------- add / retry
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
        if all(s in TERMINAL for s in states.values()):
            break
        if end and time.time() > end:
            for i, s in states.items():
                print(f"{i}: {s}", file=sys.stderr if to_stderr else sys.stdout)
            return 2
        time.sleep(interval)
    out = sys.stderr if to_stderr else sys.stdout
    for i, s in states.items():
        print(("[jueq] " if to_stderr else "") + f"{i}: {s}"
              + ("" if s == "done" else f" ({tasks[i].get('fail_reason') or ''})"), file=out)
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


# ---------------------------------------------------------------------- views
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
    for t in sorted(tasks.values(), key=lambda t: (t["state"] in TERMINAL, sort_key(t, cfg["queues"]))):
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
        print(f"{name}: {r['kind']}, {cap}{rule}\n    held by: {', '.join(holders) or '-'}")


def cmd_svc(a):
    _, store = _ctx()
    if a.action == "stop":
        if _send(store, "svc_stop", a.key, wait=10):
            ev = [e for e in store.read_events(20) if e.get("verb") == "svc_stop"]
            print(ev[-1]["result"] if ev else "ok")
        return
    tasks = store.load_tasks()[0]
    from .model import instance_users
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


# ---------------------------------------------------------------------- intents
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
        from .worker import Worker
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
    pkg_parent = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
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
    from .worker import Worker
    w = Worker(cfg)
    for name in w.hub.sensors:
        print(f"sensor {name}: units={w.hub.units(name)} error={w.hub.errors.get(name)}")


# ---------------------------------------------------------------------- parser
def build_parser():
    p = argparse.ArgumentParser(prog="jueq", description="single-machine task queue")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("add", help="submit a command")
    s.add_argument("-q", "--queue")
    s.add_argument("--res", action="append", metavar="NAME=N")
    s.add_argument("--needs", action="append", metavar="REF[,REF]")
    s.add_argument("--gate", action="append")
    s.add_argument("--after", action="append")
    s.add_argument("--after-any", dest="after_any", action="append")
    s.add_argument("--priority", type=int, default=0)
    s.add_argument("--timeout")
    s.add_argument("--retries", type=int, default=0)
    s.add_argument("--on-end", dest="on_end", action="append", metavar="SHELL")
    s.add_argument("--env", action="append", metavar="K=V")
    s.add_argument("--clean-env", action="store_true")
    s.add_argument("--cwd")
    s.add_argument("--name")
    s.add_argument("--note")
    s.add_argument("--hold", action="store_true")
    s.add_argument("--wait", action="store_true", help="block until finished; exit 0 only if done")
    s.add_argument("--follow", "-f", action="store_true", help="like --wait, streaming the log")
    s.add_argument("argv", nargs=argparse.REMAINDER)
    s.set_defaults(fn=cmd_add)

    s = sub.add_parser("ls", help="list tasks")
    s.add_argument("--all", action="store_true")
    s.add_argument("-q", "--queue")
    s.add_argument("--json", action="store_true")
    s.add_argument("-w", "--watch", action="store_true", help="refresh every --interval seconds")
    s.add_argument("--interval", type=float, default=2.0)
    s.set_defaults(fn=cmd_ls_entry)

    s = sub.add_parser("show")
    s.add_argument("task")
    s.add_argument("--env", action="store_true")
    s.set_defaults(fn=cmd_show)

    s = sub.add_parser("log")
    s.add_argument("task")
    s.add_argument("-f", "--follow", action="store_true")
    s.add_argument("-n", "--lines", type=int, default=50)
    s.add_argument("--run", type=int, help="1-based run index (default: latest)")
    s.set_defaults(fn=cmd_log)

    for verb in ("hold", "release", "rm", "kill"):
        s = sub.add_parser(verb)
        s.add_argument("task")
        if verb == "kill":
            s.add_argument("--no-wait", action="store_true")
        s.set_defaults(fn=cmd_intent, verb=verb, no_wait=False)
    s = sub.add_parser("mv")
    s.add_argument("task")
    s.add_argument("pos", type=int)
    s.set_defaults(fn=cmd_intent, verb="mv", no_wait=False)
    s = sub.add_parser("prio")
    s.add_argument("task")
    s.add_argument("priority", type=int)
    s.set_defaults(fn=cmd_intent, verb="prio", no_wait=False)
    for verb in ("pause", "resume"):
        s = sub.add_parser(verb)
        s.add_argument("queue", nargs="?")
        if verb == "pause":
            s.add_argument("--now", action="store_true")
        s.set_defaults(fn=cmd_intent, verb=verb)

    s = sub.add_parser("wait", help="block until tasks finish; exit 0 only if all are done")
    s.add_argument("tasks", nargs="+")
    s.add_argument("--timeout")
    s.add_argument("--interval", type=float, default=1.0)
    s.set_defaults(fn=cmd_wait)

    s = sub.add_parser("prune", help="archive finished tasks (records -> archive/, logs kept)")
    s.add_argument("--older-than", default="30d")
    s.add_argument("--dry-run", action="store_true")
    s.set_defaults(fn=cmd_prune)

    s = sub.add_parser("retry")
    s.add_argument("task")
    s.set_defaults(fn=cmd_retry)
    sub.add_parser("res").set_defaults(fn=cmd_res)
    s = sub.add_parser("svc", help="list service instances; `svc stop [KEY]` stops idle ones")
    s.add_argument("action", nargs="?", choices=["ls", "stop"], default="ls")
    s.add_argument("key", nargs="?")
    s.set_defaults(fn=cmd_svc)
    s = sub.add_parser("events")
    s.add_argument("-n", "--lines", type=int, default=30)
    s.set_defaults(fn=cmd_events)
    s = sub.add_parser("worker")
    s.add_argument("action", choices=["start", "stop", "restart", "status", "ensure", "run"])
    s.set_defaults(fn=cmd_worker)
    sub.add_parser("config").set_defaults(fn=cmd_config)
    return p


def main(argv=None):
    a = build_parser().parse_args(argv)
    if getattr(a, "argv", None) and a.argv[0] == "--":
        a.argv = a.argv[1:]
    a.fn(a)
