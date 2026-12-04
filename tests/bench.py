"""Tick cost with many tasks: python -m tests.bench [N_DONE] [N_PENDING]  (real files, no processes)."""
import os
import shutil
import sys
import tempfile
import time

from jueq.config import load_config
from jueq.model import new_task
from jueq.store import Store
from jueq.worker import Worker


class NoBackend:
    children = []

    def probe(self, run_id):
        return {"state": "absent"}

    def reap(self):
        pass

    def ours_pids(self, ids):
        return set()

    def launch(self, *a):
        pass

    def stop(self, *a):
        pass


def main(n_done=2000, n_pending=500):
    root = tempfile.mkdtemp(prefix="jueq-bench-")
    try:
        cfg = load_config(root, override={"resources": {"cpu": {"kind": "counted", "capacity": 0}},
                                          "queues": {"default": {"defaults": {"resources": {"cpu": 1}}}}})
        st = Store(root)
        env = {f"VAR{i}": "x" * 40 for i in range(60)}
        for i in range(n_done + n_pending):
            t = new_task(id=f"{i:05d}_t", seq=i, name="t", argv=["true"], cwd=root, env=env,
                         resources={"cpu": 1}, submitted={"time": "2026-12-05T10:00:00+08:00"})
            t["state"] = "done" if i < n_done else "pending"
            t["history"].append({"time": "2026-12-05T10:00:00+08:00", "from": None, "to": t["state"],
                                 "why": "bench"})
            st.save_task(t)
        w = Worker(cfg, store=st, backend=NoBackend())
        for label in ("first tick", "steady tick", "steady tick"):
            t0 = time.perf_counter()
            w.tick()
            print(f"{label}: {(time.perf_counter() - t0) * 1000:.0f} ms "
                  f"({n_done} done + {n_pending} pending)")
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main(*map(int, sys.argv[1:]))
