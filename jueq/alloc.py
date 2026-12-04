"""Resource availability and allocation (pure; design §6.3)."""
from __future__ import annotations

from .model import ACTIVE

REUSE, FREE, EVICT = 0, 1, 2


class Free:
    """What can still be handed out during this tick."""

    def __init__(self, resources: dict, units: dict):
        self.resources = resources
        self.counted = {n: r["capacity"] for n, r in resources.items() if r["kind"] == "counted"}
        self.indexed = {n: list(units.get(n, [])) for n, r in resources.items() if r["kind"] == "indexed"}
        self.holder: dict = {}        # (res, unit) -> who holds it (for messages)
        self.evictable: dict = {}     # (res, unit) -> [instance keys]

    # -- bookkeeping ----------------------------------------------------
    def hold(self, alloc: dict, who: str) -> None:
        for res, v in alloc.items():
            if res in self.counted:
                self.counted[res] -= int(v)
            elif res in self.indexed:
                for u in v:
                    if u in self.indexed[res]:
                        self.indexed[res].remove(u)
                    self.evictable.pop((res, u), None)
                    self.holder[(res, u)] = who

    def mark_evictable(self, alloc: dict, key: str) -> None:
        for res, v in alloc.items():
            if res in self.indexed:
                for u in v:
                    if u in self.indexed[res]:
                        self.indexed[res].remove(u)
                        self.evictable.setdefault((res, u), []).append(key)
                    elif (res, u) in self.evictable:
                        self.evictable[(res, u)].append(key)

    take = hold

    # -- choosing ---------------------------------------------------------
    def choose(self, req: dict, unit_ok, rank) -> tuple[dict | None, list[str], str]:
        """Pick an allocation for `req` ({res: n}).

        unit_ok(res, unit) -> (bool, why); rank(res, unit, evictable_keys) -> REUSE/FREE/EVICT.
        Returns (alloc, instance keys to evict, reason-if-failed).
        """
        alloc, evict, problems = {}, [], []
        for res, n in sorted(req.items()):
            n = int(n)
            if n <= 0:
                continue
            if res in self.counted:
                if self.counted[res] < n:
                    problems.append(f"{res}: {self.counted[res]} free, need {n}")
                else:
                    alloc[res] = n
                continue
            cands, why_not = [], []
            pool = [(u, []) for u in self.indexed[res]] + [
                (u, keys) for (r, u), keys in self.evictable.items() if r == res]
            for u, keys in pool:
                ok, why = unit_ok(res, u)
                if ok:
                    cands.append((rank(res, u, keys), _unit_sort(u), u, keys))
                else:
                    why_not.append(f"{u} {why}")
            for (r, u), who in sorted(self.holder.items()):
                if r == res and u not in self.indexed[res] and (r, u) not in self.evictable:
                    why_not.append(f"{u} used by {who}")
            if len(cands) < n:
                detail = "; ".join(why_not) or "no units"
                problems.append(f"{res}: need {n}, {len(cands)} usable ({detail})")
                continue
            cands.sort()
            picked = cands[:n]
            alloc[res] = sorted((u for _, _, u, _ in picked), key=_unit_sort)
            for rk, _, _, keys in picked:
                if rk == EVICT:
                    evict.extend(keys)
        if problems:
            return None, [], "; ".join(problems)
        return alloc, sorted(set(evict)), ""

    def reserve(self, req: dict, unit_ok) -> None:
        """Withhold what `req` could use from everyone later in this tick (queue.reserve)."""
        for res, n in req.items():
            n = int(n)
            if res in self.counted:
                self.counted[res] -= min(n, max(self.counted[res], 0))
            elif res in self.indexed:
                usable = [u for u in self.indexed[res] if unit_ok(res, u)[0]][:n]
                for u in usable:
                    self.indexed[res].remove(u)
                    self.holder[(res, u)] = "reserved"


def _unit_sort(u: str):
    return (0, int(u), "") if u.isdigit() else (1, 0, u)


def compute_free(resources: dict, units: dict, tasks: dict, instances: dict, users: dict) -> Free:
    free = Free(resources, units)
    for t in tasks.values():
        if t["state"] in ACTIVE:
            free.hold(t["alloc"], t["id"])
    for key, inst in instances.items():
        idle = inst["state"] == "ready" and not users.get(key)
        own = inst.get("alloc") or {}
        if own:
            if idle:
                free.hold({r: v for r, v in own.items() if r in free.counted}, key)
                free.mark_evictable({r: v for r, v in own.items() if r in free.indexed}, key)
            else:
                free.hold(own, key)
        units_ = inst.get("units") or {}
        if units_:
            if idle:
                free.mark_evictable(units_, key)
            elif not users.get(key):          # planned/starting/stopping without users: hard
                free.hold(units_, key)
    return free
