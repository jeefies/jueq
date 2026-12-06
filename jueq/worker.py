"""The worker: single instance; observe -> decide -> act every tick (design §5.2)."""
from __future__ import annotations

import os
import sys
import time
import traceback

from . import gates as gates_mod
from .backend import LocalBackend
from .config import ConfigError, load_config, load_plugins, make_sensor, referenced_sensors
from .model import ACTIVE
from .plan import Snapshot
from .sched import decide
from .sensors import SensorCtx, SensorHub
from .services import Catalog, find_free_ports, port_in_use, probe_ready
from .store import Store
from .util import FileLock, append_jsonl, iso, write_json


class Worker:
    def __init__(self, cfg, store=None, backend=None, hub=None, clock=time.time):
        self.cfg, self.clock = cfg, clock
        self.store = store or Store(cfg["root"])
        self.backend = backend or LocalBackend(cfg["root"], cfg["launch_grace_s"])
        sensor_classes, self.gate_classes = load_plugins(cfg)
        if hub is None:
            hub = SensorHub({n: make_sensor(n, cfg, sensor_classes) for n in referenced_sensors(cfg)})
        self.hub = hub
        self.catalog = Catalog(cfg)
        self.prev_units: set = set()
        self.released: dict = {}         # unit -> time released (for release_grace_s)
        self.last_sample = 0.0
        self.foreign_seen: dict = {}     # run_id -> last foreign description
        self.broken_seen: set = set()
        self.transitional = False

    # ------------------------------------------------------------------ observe
    def observe(self) -> Snapshot:
        now = self.clock()
        st = self.store
        tasks, broken = st.load_tasks(shared=True)    # read-only: decide() works on copies
        for b in set(broken) - self.broken_seen:
            st.event("broken_task_file", file=b)
        self.broken_seen = set(broken)
        instances = st.load_instances()
        run_ids = [t["run_id"] for t in tasks.values() if t["state"] == "running" and t["run_id"]]
        run_ids += [i["run_id"] for i in instances.values() if i.get("run_id")]
        run_ids += [rid for t in tasks.values() if (t.get("hooks") or {}).get("state") == "pending"
                    for rid, _ in t["hooks"]["runs"]]
        runs = {r: self.backend.probe(r) for r in run_ids}
        self.backend.reap()

        res = self.cfg["resources"]
        units = {}
        for name, r in res.items():
            if r["kind"] == "indexed":
                u = r["units"]
                units[name] = self.hub.units(u[5:]) if isinstance(u, str) else list(u)

        our_units = set()
        for t in tasks.values():
            if t["state"] in ACTIVE:
                our_units |= _indexed_units(t["alloc"], res)
        for i in instances.values():
            our_units |= _indexed_units(i.get("units") or {}, res) | _indexed_units(i.get("alloc") or {}, res)
        for u in self.prev_units - our_units:
            self.released[u] = now
        self.prev_units = our_units
        self.released = {u: t for u, t in self.released.items() if now - t < self.cfg["release_grace_s"]}
        live = [r for r, s in runs.items() if s["state"] in ("running", "starting")]
        ctx = SensorCtx(ours_pids=self.backend.ours_pids(live) if live else set(),
                        our_units=our_units, recent_units=set(self.released),
                        allow_pids=set(self.cfg.get("allow_pids", [])))
        if self.hub.sensors:
            self.hub.sample(ctx)

        gates_mod.Command._cache = {}
        gate_obs, specs, need_auto, fixed = {}, {}, 0, set()
        for t in tasks.values():
            if t["state"] != "pending":
                continue
            for g in t["gates"]:
                try:
                    gate_obs[(t["id"], g)] = gates_mod.parse(g, self.gate_classes).probe(t)
                except Exception as e:
                    gate_obs[(t["id"], g)] = {"error": str(e)}
            for ref in t["needs"]:
                if ref not in specs:
                    try:
                        specs[ref] = self.catalog.spec(ref)
                    except Exception:
                        continue
                if specs[ref]["port"] == "auto":
                    need_auto += 1
                elif specs[ref]["port"]:
                    fixed.add(specs[ref]["port"])
        ours_ports = {i["port"] for i in instances.values() if i.get("port")}
        ready = {k: probe_ready(i["spec"], i["port"], st.log_path(i["run_id"]))
                 for k, i in instances.items() if i["state"] == "starting" and i.get("run_id")}
        lo, hi = self.cfg["port_range"]
        return Snapshot(
            now=now, cfg=self.cfg, tasks=tasks, instances=instances,
            queues_state=st.load_queues_state(), intents=st.list_intents(), runs=runs, units=units,
            readings=self.hub.readings, idle_for=self.hub.idle_for(), gate_obs=gate_obs,
            gate_classes=self.gate_classes, specs=specs, ready=ready,
            free_ports=find_free_ports(lo, hi, need_auto + 2, ours_ports) if need_auto else [],
            external_ports={p for p in fixed - ours_ports if port_in_use(p)})

    # ------------------------------------------------------------------ act
    def act(self, plan) -> None:
        st = self.store
        # P1: all state before any side effect. Instances go first: a task may only refer to
        # instances that are already on disk (an orphan planned instance is dropped harmlessly,
        # a task pointing at a missing instance would be failed).
        if plan.instances_changed:
            st.save_instances(plan.instances)
        if plan.queues_changed:
            st.save_queues_state(plan.queues_state)
        for t in plan.tasks.values():
            st.save_task(t)
        for path, _ in plan.consumed:
            st.consume_intent(path)
        for e in plan.effects:                             # ... then side effects
            try:
                if e[0] == "launch":
                    self.backend.launch(e[1], e[2])
                elif e[0] == "stop":
                    self.backend.stop(e[1], self.cfg["grace_s"])
            except Exception as ex:
                st.event("effect_error", effect=e[0], run_id=e[1], error=str(ex))
        for kind, payload in plan.events:
            st.event(kind, **payload)

    # ------------------------------------------------------------------ sampling
    def sample_usage(self, snap) -> None:
        now = self.clock()
        due = now - self.last_sample >= self.cfg["sample_s"]
        res = self.cfg["resources"]
        for t in snap.tasks.values():
            if t["state"] != "running":
                continue
            for rname, units in t["alloc"].items():
                idle = res.get(rname, {}).get("idle")
                if not idle or not isinstance(units, list):
                    continue
                rd = {u: snap.readings.get(idle["sensor"], {}).get(u) for u in units}
                if due:
                    append_jsonl(self.store.p("logs", t["run_id"] + ".usage.log"),
                                 {"t": iso(now), "resource": rname, "readings": rd})
                foreign = "; ".join(f"{u}: {r['why']}" for u, r in rd.items() if r and r["foreign_busy"])
                if foreign != self.foreign_seen.get(t["run_id"], ""):
                    if foreign:
                        self.store.event("foreign", task=t["id"], run_id=t["run_id"], why=foreign)
                    self.foreign_seen[t["run_id"]] = foreign
        if due:
            self.last_sample = now

    # ------------------------------------------------------------------ loop
    def tick(self):
        snap = self.observe()
        plan = decide(snap)
        self.act(plan)
        self.sample_usage(snap)
        tasks = {**snap.tasks, **plan.tasks}
        self.transitional = any(t["state"] == "preparing" or t.get("stop_request") for t in tasks.values()) \
            or any(i["state"] != "ready" for i in plan.instances.values()) or bool(plan.effects)
        return plan

    def loop(self) -> int:
        lock = FileLock(self.store.p("worker.lock"), blocking=False)
        try:
            lock.acquire()
        except BlockingIOError:
            print("another worker is running", file=sys.stderr)
            return 1
        write_json(self.store.p("worker.json"), {"pid": os.getpid(), "start": iso()})
        self.store.event("worker", action="start", pid=os.getpid())
        print(f"{iso()} worker {os.getpid()} started, root={self.cfg['root']}", flush=True)
        try:
            while True:
                try:
                    plan = self.tick()
                    if plan.stop_worker:
                        break
                except Exception:
                    print(f"{iso()} tick failed:\n{traceback.format_exc()}", flush=True)
                self.sleep()
        except KeyboardInterrupt:
            pass
        finally:
            self.store.event("worker", action="stop", pid=os.getpid())
            lock.release()
        return 0

    def sleep(self) -> None:
        period = self.cfg["fast_tick_s"] if self.transitional else self.cfg["tick_s"]
        end = time.monotonic() + period
        mark = self.store.control_mtime()
        while time.monotonic() < end:
            time.sleep(min(1.0, max(0.0, end - time.monotonic())))
            if self.store.control_mtime() != mark or os.listdir(self.store.p("control")):
                return


def _indexed_units(alloc: dict, res: dict) -> set:
    return {u for r, v in alloc.items() if res.get(r, {}).get("kind") == "indexed" for u in v}


def main() -> int:
    try:
        cfg = load_config()
    except ConfigError as e:
        sys.exit(f"jueq worker: invalid config:\n{e}")
    return Worker(cfg).loop()
