"""decide(Snapshot) -> Plan. Pure: no I/O, no clock, no processes (design §6.1)."""
from __future__ import annotations

import copy
import os
from types import SimpleNamespace

from . import gates as gates_mod
from .alloc import EVICT, FREE, REUSE, compute_free
from .model import ACTIVE, TERMINAL, WAITING, instance_users, is_first, sort_key, transition
from .plan import Plan, task_launch
from .services import PortBook, plan_services
from .util import iso
from .sched_hooks import HooksMixin
from .sched_instances import InstancesMixin
from .sched_intents import IntentsMixin


def decide(s) -> Plan:
    return _Decider(s).run()


# never modified by decide(); sharing them avoids deep-copying every task's environment each tick
_SHARED = frozenset(("env", "argv", "submitted"))


def _copy_task(t: dict) -> dict:
    return {k: (v if k in _SHARED else copy.deepcopy(v)) for k, v in t.items()}


class _Decider(IntentsMixin, InstancesMixin, HooksMixin):
    def __init__(self, s):
        self.s, self.cfg, self.nowiso = s, s.cfg, iso(s.now)
        self.tasks = {k: _copy_task(t) for k, t in s.tasks.items()}
        self.p = Plan(tasks={}, instances=copy.deepcopy(s.instances),
                      queues_state=copy.deepcopy(s.queues_state))
        self.inst = self.p.instances

    # ---------------------------------------------------------------- helpers
    def run(self) -> Plan:
        # 1 intents (sched_intents) 2 running tasks 3 instances (sched_instances) 4 dependencies
        # 5 admission 6 gc (sched_instances) 7 hooks (sched_hooks)
        self.intents()
        self.close_tasks()
        self.step_instances()
        self.propagate_blocked()
        self.admit()
        self.gc()
        self.fire_hooks()
        return self.p

    def touch(self, t):
        self.p.tasks[t["id"]] = t

    def go(self, t, to, why):
        frm = t["state"]
        transition(t, to, why, self.nowiso)
        self.touch(t)
        self.p.events.append(("transition", {"task": t["id"], "from": frm, "to": to, "why": why}))
        if to in TERMINAL:
            self.hooks(t)

    def reason(self, t, r):
        if t["wait_reason"] != r:
            t["wait_reason"] = r
            self.touch(t)

    def log(self, run_id):
        return os.path.join(self.cfg["root"], "logs", run_id + ".log")

    def effect(self, *e):
        self.p.effects.append(e)

    def inst_changed(self):
        self.p.instances_changed = True

    def front(self, t):
        orders = [x["order"] for x in self.tasks.values()
                  if x["queue"] == t["queue"] and x["state"] in WAITING and x is not t]
        t["order"] = min(orders + [t["order"]]) - 1



    # ---------------------------------------------------------------- 2. running tasks
    def close_tasks(self):
        for t in list(self.tasks.values()):
            if t["state"] != "running":
                continue
            rs = self.s.runs.get(t["run_id"], {"state": "absent"})
            st, sr = rs["state"], t["stop_request"]
            if st == "absent":
                if sr:
                    self.stopped(t, sr)
                else:   # state written but launch never happened (crash): do it now
                    self.effect("launch", t["run_id"], task_launch(t, self.inst, self.cfg, self.log(t["run_id"])))
            elif st in ("starting", "running"):
                if sr:
                    self.effect("stop", t["run_id"])
            elif st == "exited":
                self.finish(t, rs.get("exit") or {})
            elif st == "lost":
                self.end_run(t, {"reason": "lost"})
                if not rs.get("started"):
                    self.go(t, "pending", "launch lost before start")
                elif sr:
                    self.stopped(t, sr)
                elif self.cfg["lost_policy"] == "requeue":
                    self.go(t, "pending", "lost; requeued")
                else:
                    t["fail_reason"] = "lost"
                    self.go(t, "lost", "run vanished without exit record")

    def end_run(self, t, ex):
        run = t["runs"][-1]
        run.update({"end": ex.get("end", self.nowiso), "exit": ex.get("exit_code"),
                    "signal": ex.get("signal"), "reason": ex.get("reason")})
        if ex.get("residual"):
            self.p.events.append(("residual", {"task": t["id"], "run_id": t["run_id"]}))

    def stopped(self, t, sr):
        if sr == "pause":
            self.front(t)
            self.go(t, "pending", "paused")
        else:
            self.go(t, "killed", "kill")

    def finish(self, t, ex):
        self.end_run(t, ex)
        sr, reason, code = t["stop_request"], ex.get("reason"), ex.get("exit_code")
        if sr:
            return self.stopped(t, sr)
        if reason == "exited" and code == 0:
            return self.go(t, "done", "exit 0")
        why = {"timeout": "timeout", "spawn_error": f"spawn error: {ex.get('error', '')}"}.get(
            reason, f"signal {ex['signal']}" if ex.get("signal") else f"exit {code}")
        t["fail_reason"] = why
        if t["attempt"] < t["retries"]:
            t["attempt"] += 1
            return self.go(t, "pending", f"{why}; retry {t['attempt']}/{t['retries']}")
        self.go(t, "timeout" if reason == "timeout" else "failed", why)

    # ---------------------------------------------------------------- (3. instances: sched_instances.py)
    def start_task(self, t):
        t["launches"] += 1
        t["run_id"] = rid = f"{t['id']}.{t['launches']}"
        svc = [{"key": k, "port": self.inst[k]["port"], "run_id": self.inst[k]["run_id"],
                "info": self.inst[k]["spec"].get("info", {})} for k in t["services"]]
        t["runs"].append({"run_id": rid, "start": self.nowiso, "end": None, "exit": None,
                          "signal": None, "reason": None, "alloc": t["alloc"], "services": svc,
                          "log": self.log(rid)})
        self.go(t, "running", "started")
        self.effect("launch", rid, task_launch(t, self.inst, self.cfg, self.log(rid)))

    # ---------------------------------------------------------------- 4. dependencies
    def propagate_blocked(self):
        for t in self.tasks.values():
            if t["state"] != "pending":
                continue
            for d in t["after"]:
                dep = self.tasks.get(d)
                if dep is None or (dep["state"] in TERMINAL and dep["state"] != "done"):
                    self.go(t, "blocked", f"dependency {d} {'missing' if dep is None else dep['state']}")
                    break

    # ---------------------------------------------------------------- 5. admission
    def unit_ok(self, res, u):
        idle = self.cfg["resources"][res].get("idle")
        if not idle:
            return True, ""
        rd = self.s.readings.get(idle["sensor"], {}).get(u)
        if rd is None:
            return False, f"unknown ({idle['sensor']} sensor)"
        if rd["foreign_busy"]:
            return False, f"busy: {rd['why']}"
        sec = self.s.idle_for.get((idle["sensor"], u), 0.0)
        if sec < idle["for_s"]:
            return False, f"idle {sec / 60:.1f}/{idle['for_s'] / 60:g} min"
        return True, ""

    def admit(self):
        users = instance_users(self.tasks.values())
        free = compute_free(self.cfg["resources"], self.s.units, self.tasks, self.inst, users)
        ports = PortBook(self.inst, self.s.free_ports)
        queues, qstate = self.cfg["queues"], self.p.queues_state
        active = {}
        for t in self.tasks.values():
            if t["state"] in ACTIVE:
                active[t["queue"]] = active.get(t["queue"], 0) + 1
        barrier = {}
        view = SimpleNamespace(now=self.s.now, tasks=self.tasks)
        pending = sorted((t for t in self.tasks.values() if t["state"] == "pending"),
                         key=lambda t: sort_key(t, self.cfg))
        for t in pending:
            q = queues.get(t["queue"], {})
            try:
                r, contended = self.try_admit(t, q, qstate, active, barrier, view, free, ports, users)
            except Exception as e:      # one malformed task must not stall the whole queue
                r, contended = f"error: {type(e).__name__}: {e}", False
                self.p.events.append(("task_error", {"task": t["id"], "error": r}))
            if r is None:
                active[t["queue"]] = active.get(t["queue"], 0) + 1
                users = instance_users(self.tasks.values())
                continue
            self.reason(t, r)
            if q.get("barrier"):
                barrier.setdefault(t["queue"], t["id"])
            if contended and q.get("reserve"):
                free.reserve(t["resources"], self.unit_ok)
            elif contended and is_first(t, self.cfg["resources"]):  # short only of counted: keep them
                units = free.units_possible(t["resources"], self.unit_ok, self.ranker(t))
                if units is not None:
                    free.hold_back(free.counted_need(t["resources"], units), units)

    def try_admit(self, t, q, qstate, active, barrier, view, free, ports, users):
        """Returns (None, _) if admitted, else (wait reason, whether it lost on resources)."""
        r, contended = self.check(t, q, qstate, active, barrier, view)
        if r is not None:
            return r, contended
        unknown = [k for k in t["resources"] if k not in self.cfg["resources"]]
        if unknown:
            return f"unknown resource {', '.join(unknown)}", False
        alloc, evict, why = free.choose(t["resources"], self.unit_ok, self.ranker(t))
        if alloc is None:
            return why, True
        ok, why, keys, new, ev2 = plan_services(t, alloc, self.s, self.inst, users, free.after(alloc, t["id"]),
                                                 ports, self.unit_ok)
        if not ok:
            return why, True
        self.admitted(t, alloc, keys, new,
                      sorted(set(evict) | set(ev2) | self.extra_evict(t, alloc, free)), free, ports)
        return None, False

    def check(self, t, q, qstate, active, barrier, view):
        for d in t["after"]:
            if self.tasks.get(d, {}).get("state") != "done":
                return f"after {d}", False
        for d in t["after_any"]:
            if self.tasks.get(d, {}).get("state") not in TERMINAL:
                return f"after-any {d}", False
        if qstate.get(t["queue"], {}).get("paused"):
            return f"queue {t['queue']} paused", False
        if t["queue"] in barrier:
            return f"behind {barrier[t['queue']]} (barrier)", False
        if q.get("max_running") is not None and active.get(t["queue"], 0) >= q["max_running"]:
            return f"queue {t['queue']} at max_running {q['max_running']}", False
        for g in t["gates"]:
            gate = gates_mod.parse(g, self.s.gate_classes or None)
            ok, why = gate.check(t, self.s.gate_obs.get((t["id"], g)), view)
            if not ok:
                return why, False
        return None, False

    def ranker(self, t):
        def rank(res, u, keys):
            if not keys:
                return FREE
            if any(self.inst[k]["ref"] in t["needs"] for k in keys if k in self.inst):
                return REUSE
            return EVICT
        return rank

    def extra_evict(self, t, alloc, free):
        """Idle instances on the picked units that this task does not need."""
        out = set()
        for res, units in alloc.items():
            if isinstance(units, list):
                for u in units:
                    for k in free.evictable.get((res, u), []):
                        if k in self.inst and self.inst[k]["ref"] not in t["needs"]:
                            out.add(k)
        return out

    def admitted(self, t, alloc, keys, new, evict, free, ports):
        for k in evict:
            i = self.inst[k]
            i.update(state="stopping", stop_request="evict")
            self.inst_changed()
            self.effect("stop", i["run_id"])
            self.p.events.append(("instance", {"key": k, "action": "evict", "for": t["id"]}))
        for k in keys:
            own = (self.inst.get(k) or {}).get("alloc") or {}
            if k not in new and own:     # reused idle `own` instance: no longer evictable this tick
                free.hold({r: v for r, v in own.items() if r in free.indexed}, k)
        for k, i in new.items():
            i["wait_for"] = sorted(set(i["wait_for"]) | set(evict))
            self.inst[k] = i
            ports.claim(i["port"], k)
            if i["alloc"]:
                free.take(i["alloc"], k)
            self.inst_changed()
            self.p.events.append(("instance", {"key": k, "action": "plan", "port": i["port"]}))
        free.take(alloc, t["id"])
        self.go(t, "preparing", "admitted")
        t["alloc"], t["services"] = alloc, keys
        t["wait_for"] = list(evict)       # instances evicted for t: it must not start before they are gone
        if not evict and all(self.inst[k]["state"] == "ready" for k in keys):   # no services, or all reused
            self.start_task(t)

