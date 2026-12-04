"""Sensor framework: sample every tick, keep per-unit 'externally idle since' (design §6.7)."""
from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass
class SensorCtx:
    ours_pids: set = field(default_factory=set)
    our_units: set = field(default_factory=set)      # units held by our live runs
    recent_units: set = field(default_factory=set)   # units released within release_grace_s
    allow_pids: set = field(default_factory=set)


class Sensor:
    """Interface. sample() returns {unit: {"foreign_busy": bool, "why": str, "data": {...}}}."""
    name = ""

    def autoconf(self):
        return None

    def units(self) -> list[str]:
        return []

    def sample(self, ctx: SensorCtx) -> dict:
        raise NotImplementedError


class SensorHub:
    def __init__(self, sensors: dict, clock=time.monotonic):
        self.sensors, self.clock = sensors, clock
        self.free_since: dict = {}          # (sensor, unit) -> monotonic time, only in memory (P4)
        self.readings: dict = {}
        self.errors: dict = {}

    def units(self, name: str) -> list[str]:
        try:
            return [str(u) for u in self.sensors[name].units()]
        except Exception as e:
            self.errors[name] = f"units: {e}"
            return []

    def sample(self, ctx: SensorCtx) -> None:
        t = self.clock()
        self.readings = {}
        for name, sensor in self.sensors.items():
            try:
                rd = sensor.sample(ctx)
                self.errors.pop(name, None)
            except Exception as e:  # unknown -> nothing is allocatable on its units
                self.errors[name] = str(e)
                for k in [k for k in self.free_since if k[0] == name]:
                    del self.free_since[k]
                continue
            self.readings[name] = rd
            for unit, r in rd.items():
                key = (name, unit)
                if r["foreign_busy"]:
                    self.free_since.pop(key, None)
                else:
                    self.free_since.setdefault(key, t)

    def idle_for(self) -> dict:
        t = self.clock()
        return {k: t - v for k, v in self.free_since.items()}
