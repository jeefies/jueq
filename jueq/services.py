"""Services: catalog, specs, instance keys, admission-time planning (pure), ready probes (I/O)."""
from __future__ import annotations

import re
import socket
import subprocess
import urllib.request

from .config import load_obj
from .util import parse_duration


def normalize_spec(ref: str, raw: dict, cfg: dict) -> dict:
    s = {
        "ref": ref, "argv": list(raw["argv"]), "cwd": raw.get("cwd"), "env": dict(raw.get("env", {})),
        "port": raw.get("port", "auto"), "ready": raw.get("ready", {"tcp": True}),
        "placement": raw.get("placement", "with_consumer"), "resources": dict(raw.get("resources", {})),
        "startup_timeout_s": parse_duration(raw.get("startup_timeout_s", cfg["startup_timeout_s"])),
        "keep_warm_s": parse_duration(raw.get("keep_warm_s", cfg["keep_warm_s"])),
        "info": dict(raw.get("info", {})),
    }
    if s["placement"] not in ("with_consumer", "own"):
        raise ValueError(f"service {ref}: placement must be with_consumer or own")
    if s["port"] != "auto" and s["port"] is not None:
        s["port"] = int(s["port"])
    return s


class Catalog:
    """Static services plus provider plugins. A ref is 'name' or 'name/key' (provider)."""

    def __init__(self, cfg: dict):
        self.cfg, self.static, self.providers = cfg, {}, {}
        for name, raw in cfg.get("services", {}).items():
            if "provider" in raw:
                self.providers[name] = load_obj(raw["provider"])(**raw.get("args", {}))
            else:
                self.static[name] = raw

    def refs(self) -> list[str]:
        out = list(self.static)
        for name, prov in self.providers.items():
            out += [f"{name}/{k}" for k in prov.refs()]
        return sorted(out)

    def spec(self, ref: str) -> dict:
        name, _, key = ref.partition("/")
        if name in self.static and not key:
            return normalize_spec(ref, self.static[name], self.cfg)
        if name in self.providers and key:
            return normalize_spec(ref, self.providers[name].spec(key), self.cfg)
        raise KeyError(f"unknown service {ref!r}")


def instance_key(spec: dict, task_alloc: dict, resources: dict) -> str:
    if spec["placement"] == "own":
        return spec["ref"]
    parts = [f"{r}:{'+'.join(u)}" for r, u in sorted(task_alloc.items())
             if resources.get(r, {}).get("kind") == "indexed" and u]
    return spec["ref"] + ("@" + ",".join(parts) if parts else "")


def plan_services(task, alloc, s, instances, users, free, ports, unit_ok):
    """Locate or plan an instance for every service the task needs.

    `ports` is a mutable PortBook; `free` is a scratch copy with the task's own allocation already
    taken (own-placement instances are taken from it too, so they never overlap).
    Returns (ok, reason, keys, new_instances, evict_keys). Nothing else is mutated unless ok.
    """
    keys, new, evict, taken_ports = [], {}, set(), []
    resources = s.cfg["resources"]
    for ref in task["needs"]:
        spec = s.specs.get(ref)
        if spec is None:
            return False, f"service {ref}: unknown", [], {}, []
        key = instance_key(spec, alloc, resources)
        keys.append(key)
        inst = instances.get(key) or new.get(key)
        if inst:
            if inst["state"] == "stopping":
                return False, f"service {key} is stopping", [], {}, []
            continue
        wait_for = []
        port = spec["port"]
        if port == "auto":
            port = ports.pick(exclude=taken_ports)
            if port is None:
                return False, "no free port in port_range", [], {}, []
        elif port is not None:
            owner = ports.owner.get(port)
            if owner and owner in instances:
                o = instances[owner]
                if o["state"] == "ready" and not users.get(owner):
                    evict.add(owner)
                    wait_for.append(owner)
                else:
                    return False, f"port {port} used by {owner}", [], {}, []
            elif port in s.external_ports:
                return False, f"port {port} occupied by an external process", [], {}, []
            elif port in taken_ports:
                return False, f"port {port} wanted twice", [], {}, []
        taken_ports.append(port)
        own = {}
        if spec["placement"] == "own" and spec["resources"]:
            own, ev, why = free.choose(spec["resources"], unit_ok, lambda r, u, k: 1 if not k else 2)
            if own is None:
                return False, f"service {ref}: {why}", [], {}, []
            free.take(own, key)
            evict.update(ev)
            wait_for += ev
        new[key] = {
            "key": key, "ref": ref, "state": "planned", "spec": spec,
            "units": {r: u for r, u in alloc.items()
                      if spec["placement"] == "with_consumer" and resources[r]["kind"] == "indexed"},
            "alloc": own, "port": port, "wait_for": sorted(set(wait_for)),
            "run_id": None, "launches": 0, "created": s.now, "started": None,
            "ready_at": None, "idle_since": None, "stop_request": None, "outcome": None,
        }
    return True, "", keys, new, sorted(evict)


class PortBook:
    """Ports during one tick: who owns which, which pre-probed free ports are left."""

    def __init__(self, instances: dict, free_ports: list[int]):
        self.owner = {i["port"]: k for k, i in instances.items() if i.get("port")}
        self.pool = [p for p in free_ports if p not in self.owner]

    def pick(self, exclude=()):
        for p in self.pool:
            if p not in exclude:
                return p
        return None

    def claim(self, port, key):
        if port is not None:
            self.owner[port] = key
            if port in self.pool:
                self.pool.remove(port)


# ---------------------------------------------------------------- I/O side
def probe_ready(spec: dict, port, log_path: str, timeout: float = 2.0) -> bool:
    ready = spec["ready"]
    try:
        if "http" in ready:
            url = ready["http"]
            if url.startswith("/"):
                url = f"http://127.0.0.1:{port}{url}"
            with urllib.request.urlopen(url.replace("{port}", str(port)), timeout=timeout) as r:
                body = r.read(65536).decode("utf-8", "replace")
                return 200 <= r.status < 300 and ready.get("contains", "") in body
        if "tcp" in ready:
            with socket.create_connection(("127.0.0.1", int(port)), timeout=timeout):
                return True
        if "cmd" in ready:
            argv = [a.replace("{port}", str(port)) for a in ready["cmd"]]
            return subprocess.run(argv, timeout=timeout * 5, capture_output=True).returncode == 0
        if "log" in ready:
            with open(log_path, encoding="utf-8", errors="replace") as f:
                return re.search(ready["log"], f.read()) is not None
    except (OSError, subprocess.SubprocessError, ValueError):
        return False
    return False


def port_in_use(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5):
            return True
    except OSError:
        return False


def find_free_ports(lo: int, hi: int, n: int, avoid: set) -> list[int]:
    out = []
    for p in range(lo, hi + 1):
        if len(out) >= n:
            break
        if p in avoid:
            continue
        with socket.socket() as sk:
            try:
                sk.bind(("127.0.0.1", p))
            except OSError:
                continue
        out.append(p)
    return out
