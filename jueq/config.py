"""Configuration: defaults, loading, plugin registry, zero-config.

Layers (design §12.2): core defaults -> inferred (zero-config `cpu`/`default`, each sensor's
autoconf()) -> config.json -> override, each applied as an RFC 7386 JSON Merge Patch.
"""
from __future__ import annotations

import copy
import importlib
import os

from .util import parse_duration, read_json

DEFAULTS = {
    "resources": {},              # plus what is inferred, unless "autoconf": false
    "queues": {},
    "autoconf": True,             # true | false | [sensor names]
    "default_queue": "default",
    "services": {},
    "sensors": {},
    "plugins": [],
    "allow_pids": [],
    "tick_s": 30, "fast_tick_s": 2, "grace_s": 60, "sample_s": 60, "release_grace_s": 60,
    "keep_warm_s": 600, "startup_timeout_s": 600, "launch_grace_s": 30, "port_range": [20000, 29999],
    "lost_policy": "mark", "hooks": {"on_end": []},
}

class ConfigError(ValueError):
    """The configuration is invalid; the message names the entry and how to fix it."""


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


def merge_patch(target, patch):
    """RFC 7386 JSON Merge Patch: objects merge recursively, null deletes, anything else replaces."""
    if not isinstance(patch, dict):
        return copy.deepcopy(patch)
    out = dict(target) if isinstance(target, dict) else {}
    for k, v in patch.items():
        if v is None:
            out.pop(k, None)
        else:
            out[k] = merge_patch(out.get(k), v)
    return out


def inferred_layers(cfg: dict, sensor_classes: dict) -> list[tuple[str, dict]]:
    """Zero-config layers as (origin, {"resources", "queues"}); `cfg` supplies autoconf/sensors."""
    which = cfg.get("autoconf", True)
    if which is False:
        return []
    layers = [("zero-config", {"resources": {"cpu": {"kind": "counted", "capacity": os.cpu_count() or 1}},
                               "queues": {"default": {"defaults": {"resources": {"cpu": 1}}}}})]
    for name in sorted(sensor_classes):
        if which is not True and name not in which:
            continue
        try:
            frag = make_sensor(name, cfg, sensor_classes).autoconf()
        except Exception:
            frag = None
        if frag:
            layers.append((f"autoconf:{name}", {k: frag.get(k, {}) for k in ("resources", "queues")}))
    return layers


def origins(layers: list[tuple[str, dict]]) -> dict:
    """"resources.gpu" -> "autoconf:nvidia + config.json": which layers shaped each entry."""
    out: dict = {}
    for name, layer in layers:
        for sec in ("resources", "queues"):
            if (layer or {}).get(sec, {}) is None:      # whole section deleted
                out = {k: v for k, v in out.items() if not k.startswith(sec + ".")}
                continue
            for k, v in ((layer or {}).get(sec) or {}).items():
                key = f"{sec}.{k}"
                if v is None:
                    out.pop(key, None)
                else:
                    out[key] = f"{out[key]} + {name}" if key in out else name
    return out


def _bad(cfg: dict, key: str, msg: str, hint: str = "") -> ConfigError:
    """A config error naming the entry, the layers it came from, and how to fix it (P6)."""
    src = cfg.get("origin", {}).get(key)
    return ConfigError(f"{key}{f' ({src})' if src else ''}: {msg}" + (f"\n  -> {hint}" if hint else ""))


def _inferred(cfg: dict, key: str) -> bool:
    src = cfg.get("origin", {}).get(key, "")
    return bool(src) and "config.json" not in src and "override" not in src


def normalize(cfg: dict) -> dict:
    """Fill defaults and validate the declarative parts. Raises ConfigError."""
    for sec in ("resources", "queues"):
        if not isinstance(cfg.get(sec), dict):
            cfg[sec] = {}
    if not (isinstance(cfg.get("autoconf", True), bool) or isinstance(cfg["autoconf"], list)):
        raise ConfigError("autoconf: must be true, false or a list of sensor names")
    for name, r in cfg["resources"].items():
        key, kind = f"resources.{name}", r.get("kind")
        if kind == "counted":
            r["capacity"] = int(r["capacity"])
        elif kind == "indexed":
            if isinstance(r.get("units"), list):
                r["units"] = [str(u) for u in r["units"]]
            elif not (isinstance(r.get("units"), str) and r["units"].startswith("auto:")):
                raise _bad(cfg, key, "units must be a list or 'auto:<sensor>'")
            if r.get("idle"):
                r["idle"] = {"sensor": r["idle"]["sensor"], "for_s": parse_duration(r["idle"].get("for", 0))}
        elif kind is None and cfg.get("origin", {}).get(key) == "config.json":
            raise _bad(cfg, key, "missing 'kind'",
                       f"nothing named {name!r} is inferred on this machine, so give its full definition")
        else:
            raise _bad(cfg, key, "kind must be counted or indexed")
    for name, r in cfg["resources"].items():
        key = f"resources.{name}"
        r["first"] = bool(r.get("first", False))
        carve = r.get("carve") or {}
        if carve and r["kind"] != "indexed":
            raise _bad(cfg, key, "carve is only for indexed resources")
        for k, v in carve.items():
            if cfg["resources"].get(k, {}).get("kind") != "counted":
                raise _bad(cfg, key, f"carve {k!r} is not a counted resource",
                           f"keep resources.{k}, or set {key}.carve to null")
        r["carve"] = {k: int(v) for k, v in carve.items() if int(v) > 0}
    if not cfg["queues"]:
        raise ConfigError("queues: none defined" + ("\n  -> autoconf is off, so define at least one queue"
                                                   if cfg.get("autoconf") is False else ""))
    for name, q in cfg["queues"].items():
        key = f"queues.{name}"
        q.setdefault("priority", 0)
        q.setdefault("barrier", False)
        q.setdefault("reserve", False)
        q.setdefault("max_running", None)
        d = q.setdefault("defaults", {})
        for k in d.get("resources", {}):
            if k not in cfg["resources"]:
                hint = (f"this queue is inferred: keep resources.{k}, or set {key} to null"
                        if _inferred(cfg, key) else
                        f"define resources.{k}, or set {key}.defaults.resources.{k} to null")
                raise _bad(cfg, key, f"requests unknown resource {k!r}", hint)
    if cfg["default_queue"] not in cfg["queues"]:
        cfg["default_queue"] = sorted(cfg["queues"])[0]
    for k in ("tick_s", "fast_tick_s", "grace_s", "sample_s", "release_grace_s",
              "keep_warm_s", "startup_timeout_s", "launch_grace_s"):
        cfg[k] = parse_duration(cfg[k])
    return cfg


def load_config(root: str | None = None, override: dict | None = None) -> dict:
    """Inferred layers, then config.json, then `override`, each as a JSON Merge Patch."""
    root = root or root_dir()
    patches = [("config.json", read_json(os.path.join(root, "config.json"), {}) or {})]
    if override:
        patches.append(("override", override))
    pre = copy.deepcopy(DEFAULTS)            # what decides the inference: autoconf, plugins, sensors
    for _, p in patches:
        pre = merge_patch(pre, p)
    sensor_classes, _ = load_plugins(pre)
    layers = inferred_layers(pre, sensor_classes) + patches
    cfg = copy.deepcopy(DEFAULTS)
    for _, layer in layers:
        cfg = merge_patch(cfg, layer)
    for k, v in DEFAULTS.items():            # a top-level null means "back to the default"
        cfg.setdefault(k, copy.deepcopy(v))
    cfg["root"], cfg["origin"] = root, origins(layers)
    return normalize(cfg)
