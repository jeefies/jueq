"""Service instance lifecycle: starting -> ready -> stopping, and gc (design §8). Mixed into sched._Decider."""
from __future__ import annotations

from .model import instance_users
from .plan import instance_launch
from .util import safe_name


class InstancesMixin:
    def step_instances(self):
        users = instance_users(self.tasks.values())
        failed = set()
        for key, i in list(self.inst.items()):
            rs = self.s.runs.get(i["run_id"], {"state": "absent"}) if i["run_id"] else {"state": "absent"}
            st = i["state"]
            never_started = rs["state"] == "absent" or (rs["state"] == "lost" and not rs.get("started"))
            dead = rs["state"] == "exited" or (rs["state"] == "lost" and rs.get("started"))
            if st == "planned":
                if not users.get(key):
                    self.drop(key, "no users")
                elif all(k not in self.inst for k in i["wait_for"]):
                    i["launches"] += 1
                    # unique across instances of the same key: a re-planned key must never reuse
                    # an old run dir (launch is idempotent and would just see the old exit.json)
                    i["run_id"] = f"svc.{safe_name(key)}.{int(i['created'] * 1000)}.{i['launches']}"
                    i.update(state="starting", started=self.s.now, wait_for=[])
                    self.launch_instance(i)
            elif st == "starting":
                if dead:
                    failed.add(key)
                    self.drop(key, f"failed to start ({rs.get('exit', {}).get('reason', rs['state'])})")
                elif self.s.ready.get(key):
                    i.update(state="ready", ready_at=self.s.now, idle_since=None)
                    self.inst_changed()
                    self.p.events.append(("instance", {"key": key, "action": "ready"}))
                elif self.s.now - i["started"] > i["spec"]["startup_timeout_s"]:
                    failed.add(key)
                    i.update(state="stopping", stop_request="timeout", outcome="failed")
                    self.inst_changed()
                    self.effect("stop", i["run_id"])
                elif never_started:            # crash between saving state and starting the runner
                    self.launch_instance(i)
            elif st == "ready":
                if dead or never_started:
                    self.drop(key, "exited unexpectedly")
                elif users.get(key):
                    if i["idle_since"] is not None:
                        i["idle_since"] = None
                        self.inst_changed()
                elif i["idle_since"] is None:
                    i["idle_since"] = self.s.now
                    self.inst_changed()
            elif st == "stopping":
                if dead or never_started:
                    self.drop(key, f"stopped ({i['stop_request']})")
                else:
                    self.effect("stop", i["run_id"])
        for t in list(self.tasks.values()):
            if t["state"] != "preparing":
                continue
            # evicted for t and not gone yet; pruned as they go, so a later instance reusing the key
            # never holds t back
            evicting = [k for k in t.get("wait_for", []) if k in self.inst]
            if evicting != t.get("wait_for", []):
                t["wait_for"] = evicting
                self.touch(t)
            bad = [k for k in t["services"] if k in failed or k not in self.inst
                   or self.inst[k].get("outcome") == "failed"]
            if bad:
                t["fail_reason"] = f"service_error: {', '.join(bad)}"
                self.go(t, "failed", t["fail_reason"])
            elif not evicting and all(self.inst[k]["state"] == "ready" for k in t["services"]):
                self.start_task(t)
            else:
                waiting = [f"{k} {self.inst[k]['state']}" for k in t["services"]
                           if self.inst[k]["state"] != "ready"]
                waiting += [f"evicted {k} to exit" for k in evicting]
                self.reason(t, "waiting for " + ", ".join(waiting))

    def drop(self, key, why):
        del self.inst[key]
        self.inst_changed()
        self.p.events.append(("instance", {"key": key, "action": "gone", "why": why}))

    def launch_instance(self, i):
        self.inst_changed()
        self.p.events.append(("instance", {"key": i["key"], "action": "start", "run_id": i["run_id"]}))
        self.effect("launch", i["run_id"], instance_launch(i, self.cfg, self.log(i["run_id"]), i["run_id"]))

    def gc(self):
        users = instance_users(self.tasks.values())
        for key, i in self.inst.items():
            if i["state"] == "ready" and not users.get(key) and i["idle_since"] is not None \
                    and self.s.now - i["idle_since"] >= i["spec"]["keep_warm_s"]:
                i.update(state="stopping", stop_request="gc")
                self.inst_changed()
                self.effect("stop", i["run_id"])
                self.p.events.append(("instance", {"key": key, "action": "gc"}))
