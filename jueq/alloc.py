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
        # indexed res -> {counted res: n}: every unit not hard-held keeps n set aside for its next user
        self.carve = {n: r["carve"] for n, r in resources.items() if r.get("carve")}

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

    def after(self, alloc: dict, who: str) -> "Free":
        """A scratch copy with `alloc` already taken (to plan what else the same admission needs)."""
        f = Free.__new__(Free)
        f.resources, f.carve = self.resources, self.carve
        f.counted, f.holder = dict(self.counted), dict(self.holder)
        f.indexed = {k: list(v) for k, v in self.indexed.items()}
        f.evictable = {k: list(v) for k, v in self.evictable.items()}
        f.take(alloc, who)
        return f

    # -- carve (design §6.3) ----------------------------------------------
    def set_aside(self, res: str) -> int:
        """Amount of counted `res` kept for the next users of not-yet-held carving units."""
        n = 0
        for ires, c in self.carve.items():
            if res in c:
                units = len(self.indexed[ires]) + sum(1 for (r, _) in self.evictable if r == ires)
                n += c[res] * units
        return n

    def _carved(self, res: str, units: dict) -> int:
        """What picking `units` ({indexed res: [units]}) brings of counted `res` from carve."""
        return sum(c.get(res, 0) * len(units.get(ires, [])) for ires, c in self.carve.items())

    def counted_need(self, req: dict, units: dict) -> dict:
        """Counted request, raised to at least what the picked carving units carve."""
        need = {r: int(n) for r, n in req.items() if r in self.counted and int(n) > 0}
        for r in self.counted:
            c = self._carved(r, units)
            if c > need.get(r, 0):
                need[r] = c
        return need

    # -- choosing ---------------------------------------------------------
    def choose(self, req: dict, unit_ok, rank) -> tuple[dict | None, list[str], str]:
        """Pick an allocation for `req` ({res: n}).

        unit_ok(res, unit) -> (bool, why); rank(res, unit, evictable_keys) -> REUSE/FREE/EVICT.
        Returns (alloc, instance keys to evict, reason-if-failed).
        """
        alloc, evict, unit_problems = self._pick_units(req, unit_ok, rank)
        problems = []
        for res, n in sorted(self.counted_need(req, alloc).items()):
            # a task may use the carve of the units it picks, never that of other units
            kept = self.set_aside(res) - self._carved(res, alloc)
            avail = self.counted[res] - kept
            if avail < n:
                extra = f" (+{kept} kept for {', '.join(sorted(self.carve))})" if kept > 0 else ""
                problems.append(f"{res}: {max(avail, 0)} free{extra}, need {n}")
            else:
                alloc[res] = n
        problems = sorted(problems + unit_problems)
        if problems:
            return None, [], "; ".join(problems)
        return alloc, sorted(set(evict)), ""

    def units_possible(self, req: dict, unit_ok, rank) -> dict | None:
        """The units `req` would get now, ignoring counted resources; None if not possible."""
        alloc, _, problems = self._pick_units(req, unit_ok, rank)
        return None if problems else alloc

    def _pick_units(self, req: dict, unit_ok, rank) -> tuple[dict, list[str], list[str]]:
        alloc, evict, problems = {}, [], []
        for res, n in sorted(req.items()):
            n = int(n)
            if n <= 0 or res not in self.indexed:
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
        return alloc, evict, problems

    def reserve(self, req: dict, unit_ok) -> None:
        """Withhold what `req` could use from everyone later in this tick (queue.reserve)."""
        for res, n in req.items():
            n = int(n)
            if res in self.counted:
                self.hold_back({res: n})
            elif res in self.indexed:
                usable = [u for u in self.indexed[res] if unit_ok(res, u)[0]][:n]
                for u in usable:
                    self.indexed[res].remove(u)
                    self.holder[(res, u)] = "reserved"

    def hold_back(self, need: dict, units: dict | None = None) -> None:
        """Withhold counted amounts (what is left of them) from everyone later in this tick.

        The carve of `units` is already set aside, so only the rest is withheld."""
        for res, n in need.items():
            if res in self.counted:
                n = int(n) - self._carved(res, units or {})
                self.counted[res] -= min(max(n, 0), max(self.counted[res], 0))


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
