"""NVIDIA GPU sensor: unit discovery and external-occupancy detection via nvidia-smi."""
from __future__ import annotations

import shutil
import subprocess

from ..sensors import Sensor


def _num(x: str):
    try:
        return float(x)
    except ValueError:
        return None  # "[N/A]" etc.


class NvidiaSensor(Sensor):
    name = "nvidia"

    def __init__(self, foreign_mem_gb=1.0, idle_util_pct=5, foreign_detect=("pids", "memory", "util"),
                 timeout_s=10, idle_for="10m", cpu_per_gpu=1, runner=None):
        self.mem_mib = float(foreign_mem_gb) * 1024
        self.util_pct = float(idle_util_pct)
        self.detect = set(foreign_detect)
        self.timeout = timeout_s
        self.idle_for = idle_for
        self.cpu_per_gpu = int(cpu_per_gpu)
        self.run = runner or self._smi

    def _smi(self, args: list[str]) -> list[list[str]]:
        out = subprocess.run(["nvidia-smi", *args, "--format=csv,noheader,nounits"],
                             capture_output=True, text=True, timeout=self.timeout, check=True).stdout
        return [[c.strip() for c in line.split(",")] for line in out.splitlines() if line.strip()]

    def autoconf(self):
        if not shutil.which("nvidia-smi"):
            return None
        try:
            if not self.units():
                return None
        except (OSError, subprocess.SubprocessError):
            return None
        return {
            # GPU first: GPU tasks are admitted ahead of the rest, and each GPU keeps
            # cpu_per_gpu cores (the core zero-config `cpu` resource) for its next task
            "resources": {"gpu": {"kind": "indexed", "units": "auto:nvidia", "env": "CUDA_VISIBLE_DEVICES",
                                  "env_extra": {"CUDA_DEVICE_ORDER": "PCI_BUS_ID"},
                                  "idle": {"sensor": "nvidia", "for": self.idle_for},
                                  "first": True, "carve": {"cpu": self.cpu_per_gpu}}},
            "queues": {"gpu": {"barrier": True, "defaults": {"resources": {"gpu": 1}}}},
        }

    def units(self) -> list[str]:
        return [r[0] for r in self.run(["--query-gpu=index"])]

    def sample(self, ctx) -> dict:
        gpus = self.run(["--query-gpu=index,uuid,utilization.gpu,memory.used"])
        apps = self.run(["--query-compute-apps=gpu_uuid,pid,used_memory"])
        by_uuid: dict = {}
        for uuid, pid, mem in (a[:3] for a in apps if len(a) >= 3):
            if pid.isdigit():
                by_uuid.setdefault(uuid, []).append((int(pid), _num(mem)))
        out = {}
        for idx, uuid, util, mem in (g[:4] for g in gpus):
            procs = by_uuid.get(uuid, [])
            foreign = sorted(p for p, _ in procs if p not in ctx.ours_pids and p not in ctx.allow_pids)
            util_v, mem_v = _num(util), _num(mem)
            data = {"util": util_v, "mem_mib": mem_v, "pids": [p for p, _ in procs], "foreign_pids": foreign}
            why = ""
            if "pids" in self.detect and foreign:
                why = f"pid {','.join(map(str, foreign[:5]))}"
            elif idx not in ctx.our_units and idx not in ctx.recent_units:
                # nobody of ours is (or just was) on this GPU, so any usage is someone else's;
                # this also catches processes invisible from inside a container
                if "memory" in self.detect and mem_v is not None and mem_v > self.mem_mib:
                    why = f"{mem_v / 1024:.1f} GB used"
                elif "util" in self.detect and util_v is not None and util_v > self.util_pct:
                    why = f"util {util_v:g}%"
            out[idx] = {"foreign_busy": bool(why), "why": why, "data": data}
        return out
