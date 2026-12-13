"""In-memory world for driving sched.decide() without processes, sensors or a clock."""
import copy

from jueq.config import normalize
from jueq.model import new_task
from jueq.plan import Snapshot
from jueq.sched import decide
from jueq.services import normalize_spec


class Sim:
    def __init__(self, resources, queues, services=None, units=None, **cfg_over):
        cfg = {"resources": copy.deepcopy(resources), "queues": copy.deepcopy(queues),
               "default_queue": next(iter(queues)), "services": services or {},
               "tick_s": 30, "fast_tick_s": 2, "grace_s": 60, "sample_s": 60, "release_grace_s": 60,
               "keep_warm_s": 600, "startup_timeout_s": 600, "launch_grace_s": 30,
               "port_range": [20000, 20100],
               "lost_policy": "mark", "hooks": {"on_end": []}, "root": "/tmp/jueq-sim"}
        cfg.update(cfg_over)
        self.cfg = normalize(cfg)
        self.units = units or {}
        self.specs = {name: normalize_spec(name, raw, self.cfg) for name, raw in (services or {}).items()}
        self.tasks, self.instances, self.queues_state, self.runs = {}, {}, {}, {}
        self.intents, self.readings, self.idle_for, self.ready = [], {}, {}, {}
        self.gate_obs, self.external_ports = {}, set()
        self.now, self.seq = 1000.0, 0
        self.launched, self.stopped, self.events = [], [], []
        self.slow_stop = set()             # run ids that ignore stop until exit() is called

    def add(self, **kw):
        self.seq += 1
        t = new_task(id=f"{self.seq:04d}_t", seq=self.seq, name=f"t{self.seq}",
                     argv=["true"], cwd="/tmp", submitted={"time": "2026-12-05T10:00:00+08:00"},
                     queue=kw.pop("queue", self.cfg["default_queue"]), **kw)
        t["history"].append({"time": "", "from": None, "to": "pending", "why": "add"})
        self.tasks[t["id"]] = t
        return t["id"]

    def intent(self, verb, target=None, **args):
        self.intents.append((f"intent{len(self.intents)}", {"verb": verb, "target": target, "args": args}))

    def tick(self, dt=2.0):
        self.now += dt
        snap = Snapshot(now=self.now, cfg=self.cfg, tasks=copy.deepcopy(self.tasks),
                        instances=copy.deepcopy(self.instances), queues_state=copy.deepcopy(self.queues_state),
                        intents=list(self.intents), runs=copy.deepcopy(self.runs), units=self.units,
                        readings=self.readings, idle_for=self.idle_for, gate_obs=self.gate_obs,
                        specs=self.specs, ready=self.ready,
                        free_ports=[p for p in range(20000, 20010)
                                    if p not in {i.get("port") for i in self.instances.values()}],
                        external_ports=self.external_ports)
        self.intents = []
        plan = decide(snap)
        self.tasks.update(plan.tasks)
        self.instances = plan.instances
        self.queues_state = plan.queues_state
        for e in plan.effects:
            if e[0] == "launch":
                self.launched.append(e[1])
                self.runs.setdefault(e[1], {"state": "running", "started": True})
            elif e[0] == "stop":
                self.stopped.append(e[1])
                if self.runs.get(e[1], {}).get("state") == "running" and e[1] not in self.slow_stop:
                    self.runs[e[1]] = {"state": "exited", "started": True,
                                       "exit": {"exit_code": None, "signal": 15, "reason": "stopped"}}
        self.events += plan.events
        return plan

    def finish(self, run_id, code=0, reason="exited"):
        self.runs[run_id] = {"state": "exited", "started": True,
                             "exit": {"exit_code": code, "signal": None, "reason": reason}}

    def state(self, tid):
        return self.tasks[tid]["state"]

    def t(self, tid):
        return self.tasks[tid]

    def idle(self, sensor, units, seconds=1e9):
        self.readings[sensor] = {u: {"foreign_busy": False, "why": "", "data": {}} for u in units}
        for u in units:
            self.idle_for[(sensor, u)] = seconds

    def busy(self, sensor, unit, why="pid 1234"):
        self.readings.setdefault(sensor, {})[unit] = {"foreign_busy": True, "why": why, "data": {}}
        self.idle_for.pop((sensor, unit), None)
