"""Task / instance records and the task state machine.

Records are plain dicts (they are the JSON files); this module owns their shape
and the only legal way to change a task's state: `transition()`.
"""
from __future__ import annotations

ACTIVE = ("preparing", "running")          # states that hold resources
WAITING = ("pending", "held", "blocked")
TERMINAL = ("done", "failed", "timeout", "killed", "lost", "removed")
STATES = WAITING + ACTIVE + TERMINAL

TRANSITIONS = {
    ("pending", "held"), ("held", "pending"),
    ("pending", "blocked"), ("blocked", "pending"),
    ("pending", "preparing"),
    ("preparing", "running"), ("preparing", "pending"),
    ("preparing", "killed"), ("preparing", "failed"),
    ("running", "done"), ("running", "failed"), ("running", "timeout"),
    ("running", "pending"), ("running", "killed"), ("running", "lost"),
    ("pending", "removed"), ("held", "removed"), ("blocked", "removed"),
}

# instance states (see design §4.3); "gone" instances are deleted from the table
INSTANCE_STATES = ("planned", "starting", "ready", "stopping")


class IllegalTransition(Exception):
    pass


def new_task(**fields) -> dict:
    t = {
        "id": None, "seq": None, "name": None,
        "argv": [], "cwd": None, "env": {},
        "queue": "default", "resources": {}, "needs": [], "gates": [],
        "after": [], "after_any": [], "priority": 0, "order": None,
        "timeout_s": None, "retries": 0, "on_end": [], "note": "", "retry_of": None,
        "submitted": {},
        "state": "pending", "alloc": {}, "services": [], "wait_for": [],
        "wait_reason": None, "fail_reason": None, "stop_request": None,
        "attempt": 0, "launches": 0, "run_id": None,
        "runs": [], "history": [],
    }
    t.update(fields)
    if t["order"] is None and t["seq"] is not None:
        t["order"] = float(t["seq"])
    return t


def transition(task: dict, to: str, why: str, now: str) -> None:
    frm = task["state"]
    if (frm, to) not in TRANSITIONS:
        raise IllegalTransition(f"{task['id']}: {frm} -> {to} ({why})")
    task["state"] = to
    task["history"].append({"time": now, "from": frm, "to": to, "why": why})
    if to not in WAITING:
        task["wait_reason"] = None
    if to not in ACTIVE:
        task["alloc"], task["services"], task["wait_for"] = {}, [], []
    if to != "running":
        task["stop_request"] = None


def is_terminal(task: dict) -> bool:
    return task["state"] in TERMINAL


def is_first(task: dict, resources: dict) -> bool:
    """Requests a resource marked `first`: admitted ahead of every task that does not (§6.4)."""
    return any(n and resources.get(r, {}).get("first") for r, n in task["resources"].items())


def sort_key(task: dict, cfg: dict) -> tuple:
    q = cfg["queues"].get(task["queue"], {})
    return (not is_first(task, cfg["resources"]), -q.get("priority", 0), -task.get("priority", 0),
            task["order"], task["seq"])


def instance_users(tasks) -> dict:
    """instance key -> [task ids]; derived every tick, never persisted."""
    users: dict = {}
    for t in tasks:
        if t["state"] in ACTIVE:
            for k in t["services"]:
                users.setdefault(k, []).append(t["id"])
    return users
