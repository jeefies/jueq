"""Snapshot (decide's input), Plan (decide's output) and pure launch-spec builders."""
from __future__ import annotations

import re
from dataclasses import dataclass, field

from .util import iso


@dataclass
class Snapshot:
    now: float
    cfg: dict
    tasks: dict
    instances: dict
    queues_state: dict = field(default_factory=dict)
    intents: list = field(default_factory=list)          # [(path, intent)]
    runs: dict = field(default_factory=dict)             # run_id -> {"state", "exit", "started"}
    units: dict = field(default_factory=dict)            # resource -> [unit]
    readings: dict = field(default_factory=dict)         # sensor -> {unit: {"foreign_busy", "why"}}
    idle_for: dict = field(default_factory=dict)         # (sensor, unit) -> seconds externally idle
    gate_obs: dict = field(default_factory=dict)         # (task_id, gate) -> obs
    gate_classes: dict = field(default_factory=dict)
    specs: dict = field(default_factory=dict)            # service ref -> spec
    ready: dict = field(default_factory=dict)            # instance key -> bool
    free_ports: list = field(default_factory=list)
    external_ports: set = field(default_factory=set)


@dataclass
class Plan:
    tasks: dict                                          # changed tasks: id -> task
    instances: dict                                      # full new instance table
    queues_state: dict
    instances_changed: bool = False
    queues_changed: bool = False
    consumed: list = field(default_factory=list)         # [(path, result)]
    effects: list = field(default_factory=list)          # ("launch", run_id, spec) | ("stop", run_id)
    events: list = field(default_factory=list)           # [(kind, payload)]
    stop_worker: bool = False


def _env_name(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9]", "_", text).upper()


def device_env(alloc: dict, resources: dict) -> dict:
    env = {}
    for res, v in alloc.items():
        r = resources.get(res, {})
        if r.get("kind") == "indexed":
            joined = ",".join(v)
            env[f"JUEQ_ALLOC_{_env_name(res)}"] = joined
            if r.get("env"):
                env[r["env"]] = joined
            env.update(r.get("env_extra", {}))
        else:
            env[f"JUEQ_ALLOC_{_env_name(res)}"] = str(v)
    return env


def task_launch(task: dict, instances: dict, cfg: dict, log: str) -> dict:
    env = dict(task["env"])
    env.update(device_env(task["alloc"], cfg["resources"]))
    env["JUEQ_TASK_ID"] = task["id"]
    for key in task["services"]:
        inst = instances.get(key)
        if inst and inst.get("port"):
            name = _env_name(inst["ref"])
            env[f"JUEQ_SVC_{name}_PORT"] = str(inst["port"])
            env[f"JUEQ_SVC_{name}_URL"] = f"http://127.0.0.1:{inst['port']}"
    return {"argv": task["argv"], "cwd": task["cwd"], "env": env, "inherit_env": False,
            "log": log, "timeout_s": task["timeout_s"], "grace_s": cfg["grace_s"]}


def instance_launch(inst: dict, cfg: dict, log: str, run_id: str) -> dict:
    spec = inst["spec"]
    sub = {"{port}": str(inst.get("port") or ""), "{log}": log, "{run_id}": run_id}

    def fill(a: str) -> str:
        for k, v in sub.items():
            a = a.replace(k, v)
        return a

    env = {k: fill(v) for k, v in spec["env"].items()}
    env.update(device_env(inst.get("units") or {}, cfg["resources"]))
    env.update(device_env(inst.get("alloc") or {}, cfg["resources"]))
    if inst.get("port"):
        env["PORT"] = str(inst["port"])
    return {"argv": [fill(a) for a in spec["argv"]], "cwd": spec["cwd"], "env": env,
            "inherit_env": True, "log": log, "timeout_s": None, "grace_s": cfg["grace_s"]}


def hook_launch(task: dict, cmd: str, log: str, now: float) -> dict:
    last = task["runs"][-1] if task["runs"] else {}
    env = dict(task["env"])
    env.update({
        "JUEQ_EVENT": "end", "JUEQ_TASK_ID": task["id"], "JUEQ_TASK_NAME": task["name"],
        "JUEQ_STATE": task["state"], "JUEQ_EXIT": "" if last.get("exit") is None else str(last["exit"]),
        "JUEQ_LOG": last.get("log", ""), "JUEQ_FINISHED": iso(now),
    })
    return {"argv": ["sh", "-c", cmd], "cwd": task["cwd"], "env": env, "inherit_env": False,
            "log": log, "timeout_s": 60, "grace_s": 5}
