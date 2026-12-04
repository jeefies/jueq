"""Level-triggered end-of-task hooks (design §6.2). Mixed into sched._Decider."""
from __future__ import annotations

from .plan import hook_launch


class HooksMixin:
    def hooks(self, t):
        """Record the hooks owed for this terminal state; fire_hooks() launches them (level-triggered)."""
        cmds = list(t.get("on_end") or []) + list(self.cfg.get("hooks", {}).get("on_end", []))
        if cmds:
            t["hooks"] = {"state": "pending", "time": self.s.now,
                          "runs": [[f"hook.{t['id']}.{t['launches']}.{i}", c] for i, c in enumerate(cmds)]}

    def fire_hooks(self):
        """Launch every owed hook whose Run does not exist yet; mark done once all exist.
        Survives a crash between saving the terminal state and launching (I1)."""
        for t in self.tasks.values():
            h = t.get("hooks")
            if not h or h["state"] != "pending":
                continue
            missing, unconfirmed = [], 0
            for rid, c in h["runs"]:
                rs = self.s.runs.get(rid, {"state": "absent"})
                if rs["state"] == "absent" or (rs["state"] == "lost" and not rs.get("started")):
                    missing.append((rid, c))
                elif rs["state"] == "starting":     # spec written, runner not proven alive yet
                    unconfirmed += 1
            if not missing and not unconfirmed:
                h["state"] = "done"
                self.touch(t)
            for rid, cmd in missing:
                self.effect("launch", rid, hook_launch(t, cmd, self.log(rid), h["time"]))
