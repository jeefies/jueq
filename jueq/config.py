"""Configuration: defaults, loading, plugin registry, zero-config."""
from __future__ import annotations

import copy
import importlib
import os

from .util import parse_duration, read_json

DEFAULTS = {
    "resources": None,            # None -> zero-config
    "queues": None,
    "default_queue": "default",
    "services": {},
    "sensors": {},
    "plugins": [],
    "allow_pids": [],
    "tick_s": 30, "fast_tick_s": 2, "grace_s": 60, "sample_s": 60, "release_grace_s": 60,
    "keep_warm_s": 600, "startup_timeout_s": 600, "launch_grace_s": 30, "port_range": [20000, 29999],
    "lost_policy": "mark", "hooks": {"on_end": []},
}

BUILTIN_SENSORS = {"nvidia": "jueq.plugins.nvidia:NvidiaSensor"}
BUILTIN_GATES = {}  # filled by gates.py on import (avoids a cycle)


def root_dir() -> str:
    return os.path.abspath(os.path.expanduser(os.environ.get("JUEQ_ROOT", "~/.jueq")))


def load_obj(spec: str):
    mod, _, name = spec.partition(":")
    obj = importlib.import_module(mod)
    for part in name.split("."):
        obj = getattr(obj, part)
    return obj


def load_plugins(cfg: dict) -> tuple[dict, dict]:
    """Return (sensor classes, gate classes) including plugin-provided ones.

    A plugin module may define JUEQ_SENSORS / JUEQ_GATES dicts of name -> class.
    """
    sensors = {k: v for k, v in BUILTIN_SENSORS.items()}
    gates = dict(BUILTIN_GATES)
    for modname in cfg.get("plugins", []):
        mod = importlib.import_module(modname)
        sensors.update(getattr(mod, "JUEQ_SENSORS", {}))
        gates.update(getattr(mod, "JUEQ_GATES", {}))
    return sensors, gates


def make_sensor(name: str, cfg: dict, classes: dict):
    cls = classes.get(name)
    if cls is None:
        raise ValueError(f"unknown sensor {name!r}")
    if isinstance(cls, str):
        cls = load_obj(cls)
    return cls(**cfg.get("sensors", {}).get(name, {}))


def referenced_sensors(cfg: dict) -> list[str]:
    names = []
    for r in cfg["resources"].values():
        units = r.get("units")
        if isinstance(units, str) and units.startswith("auto:"):
            names.append(units[5:])
        if r.get("idle"):
            names.append(r["idle"]["sensor"])
    return sorted(set(names))


def _zero_config(cfg: dict, sensor_classes: dict) -> None:
    res = {"cpu": {"kind": "counted", "capacity": os.cpu_count() or 1}}
    queues = {"default": {"defaults": {"resources": {"cpu": 1}}}}
    for name in sorted(sensor_classes):
        try:
            frag = make_sensor(name, cfg, sensor_classes).autoconf()
        except Exception:
            frag = None
        if frag:
            res.update(frag.get("resources", {}))
            queues.update(frag.get("queues", {}))
    if cfg["resources"] is None:
        cfg["resources"] = res
    if cfg["queues"] is None:
        cfg["queues"] = queues


def normalize(cfg: dict) -> dict:
    """Fill defaults and validate the declarative parts. Raises ValueError."""
    for name, r in cfg["resources"].items():
        kind = r.get("kind")
        if kind == "counted":
            r["capacity"] = int(r["capacity"])
        elif kind == "indexed":
            if isinstance(r.get("units"), list):
                r["units"] = [str(u) for u in r["units"]]
            elif not (isinstance(r.get("units"), str) and r["units"].startswith("auto:")):
                raise ValueError(f"resource {name}: units must be a list or 'auto:<sensor>'")
            if r.get("idle"):
                r["idle"] = {"sensor": r["idle"]["sensor"], "for_s": parse_duration(r["idle"].get("for", 0))}
        else:
            raise ValueError(f"resource {name}: kind must be counted or indexed")
    for name, r in cfg["resources"].items():
        r["first"] = bool(r.get("first", False))
        carve = r.get("carve") or {}
        if carve and r["kind"] != "indexed":
            raise ValueError(f"resource {name}: carve is only for indexed resources")
        for k, v in carve.items():
            if cfg["resources"].get(k, {}).get("kind") != "counted":
                raise ValueError(f"resource {name}: carve {k!r} is not a counted resource")
        r["carve"] = {k: int(v) for k, v in carve.items() if int(v) > 0}
    for name, q in cfg["queues"].items():
        q.setdefault("priority", 0)
        q.setdefault("barrier", False)
        q.setdefault("reserve", False)
        q.setdefault("max_running", None)
        d = q.setdefault("defaults", {})
        for k in d.get("resources", {}):
            if k not in cfg["resources"]:
                raise ValueError(f"queue {name}: unknown resource {k!r}")
    if cfg["default_queue"] not in cfg["queues"]:
        cfg["default_queue"] = sorted(cfg["queues"])[0]
    for k in ("tick_s", "fast_tick_s", "grace_s", "sample_s", "release_grace_s",
              "keep_warm_s", "startup_timeout_s", "launch_grace_s"):
        cfg[k] = parse_duration(cfg[k])
    return cfg


def load_config(root: str | None = None, override: dict | None = None) -> dict:
    root = root or root_dir()
    cfg = copy.deepcopy(DEFAULTS)
    cfg.update(read_json(os.path.join(root, "config.json"), {}) or {})
    if override:
        cfg.update(copy.deepcopy(override))
    cfg["root"] = root
    sensor_classes, _ = load_plugins(cfg)
    if cfg["resources"] is None or cfg["queues"] is None:
        _zero_config(cfg, sensor_classes)
    return normalize(cfg)
