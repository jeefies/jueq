"""Applying intents from control/ (design §7). Mixed into sched._Decider."""
from __future__ import annotations

from .model import WAITING, instance_users, sort_key


class IntentsMixin:
    def intents(self):
        for path, it in self.s.intents:
            verb, ref, args = it.get("verb"), it.get("target"), it.get("args", {})
            try:
                result = self.apply_intent(verb, ref, args)
            except Exception as e:  # never let one bad intent stop the worker
                result = f"error: {e}"
            self.p.consumed.append((path, result))
            if verb != "wake":
                self.p.events.append(("intent", {"verb": verb, "target": ref, "result": result}))

    def apply_intent(self, verb, ref, args):
        if verb == "wake":
            return "ok"
        if verb == "worker_stop":
            self.p.stop_worker = True
            return "ok"
        if verb in ("pause", "resume"):
            names = [ref] if ref else list(self.cfg["queues"])
            for q in names:
                if q not in self.cfg["queues"]:
                    return f"error: no queue {q}"
                self.p.queues_state.setdefault(q, {})["paused"] = verb == "pause"
            self.p.queues_changed = True
            if verb == "pause" and args.get("now"):
                for t in self.tasks.values():
                    if t["queue"] in names and t["state"] == "running" and not t["stop_request"]:
                        t["stop_request"] = "pause"
                        self.touch(t)
                    elif t["queue"] in names and t["state"] == "preparing":
                        self.front(t)
                        self.go(t, "pending", "pause --now")
            return "ok"
        if verb == "svc_stop":
            users = instance_users(self.tasks.values())
            keys = [ref] if ref else [k for k, i in self.inst.items() if i["state"] == "ready"]
            stopped = []
            for k in keys:
                i = self.inst.get(k)
                if i is None:
                    return f"error: no instance {k}"
                if users.get(k):
                    if ref:
                        return f"error: {k} is in use by {', '.join(users[k])}"
                    continue
                if i["state"] in ("ready", "starting"):
                    i.update(state="stopping", stop_request="manual")
                    self.inst_changed()
                    self.effect("stop", i["run_id"])
                    stopped.append(k)
            return f"stopping {', '.join(stopped) or 'nothing'}"
        t = self.tasks.get(ref)
        if t is None:
            return f"error: no task {ref}"
        st = t["state"]
        if verb in ("kill", "rm"):
            if st in WAITING:
                self.go(t, "removed", verb)
            elif verb == "rm":
                return f"error: task is {st}; use kill"
            elif st == "preparing":
                self.go(t, "killed", "kill")
            elif st == "running":
                t["stop_request"] = "kill"
                self.touch(t)
            else:
                return f"already {st}"
        elif verb == "hold":
            if st != "pending":
                return f"error: task is {st}"
            self.go(t, "held", "hold")
        elif verb == "release":
            if st not in ("held", "blocked"):
                return f"error: task is {st}"
            self.go(t, "pending", "release")
        elif verb == "prio":
            t["priority"] = int(args["priority"])
            self.touch(t)
        elif verb == "mv":
            peers = sorted((x for x in self.tasks.values() if x["queue"] == t["queue"]
                            and x["state"] in WAITING and x is not t),
                           key=lambda x: sort_key(x, self.cfg["queues"]))
            pos = max(1, int(args["pos"]))
            if not peers:
                return "ok"
            if pos == 1:
                t["order"] = peers[0]["order"] - 1
            elif pos > len(peers):
                t["order"] = peers[-1]["order"] + 1
            else:
                t["order"] = (peers[pos - 2]["order"] + peers[pos - 1]["order"]) / 2
            self.touch(t)
        else:
            return f"error: unknown verb {verb}"
        return "ok"
