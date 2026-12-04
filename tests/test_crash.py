"""Crash injection (design §13): stop the worker before/after every write and side effect,
restart it, and check the queue still converges with every command run exactly once."""
import contextlib
import io
import os
import shutil
import sys
import tempfile
import time
import unittest
import warnings

warnings.simplefilter("ignore", ResourceWarning)   # restarted workers drop their Popen handles
LINUX = sys.platform.startswith("linux")

if LINUX:
    from jueq import backend as backend_mod
    from jueq.cli import main as cli_main
    from jueq.config import load_config
    from jueq.store import Store
    from jueq.util import write_json
    from jueq.worker import Worker

CLIENT = "import os,urllib.request as u; u.urlopen(os.environ['JUEQ_SVC_WEB_URL']).read()"


class Crash(Exception):
    pass


class Injector:
    """Counts state writes and side effects; raises Crash at operation number `at`."""

    def __init__(self, at):
        self.at, self.n = at, 0

    def op(self, name):
        self.n += 1
        if self.n == self.at:
            raise Crash(name)


def instrument(w, inj):
    st, be = w.store, w.backend
    for name in ("save_task", "save_instances", "save_queues_state", "consume_intent", "event"):
        real = getattr(st, name)

        def wrapped(*a, _real=real, _name=name, **k):
            inj.op(_name + ":before")
            r = _real(*a, **k)
            inj.op(_name + ":after")
            return r
        setattr(st, name, wrapped)
    real_launch, real_stop = be.launch, be.stop

    def launch(run_id, spec):
        inj.op("launch:before")
        if inj.n + 1 == inj.at:                    # crash after spec.json, before the runner
            inj.n += 1
            os.makedirs(be._d(run_id), exist_ok=True)
            if not os.path.exists(be._d(run_id, "spec.json")):
                write_json(be._d(run_id, "spec.json"), spec)
            raise Crash("launch:mid")
        inj.n += 1
        real_launch(run_id, spec)
        inj.op("launch:after")

    def stop(run_id, grace):
        inj.op("stop:before")
        real_stop(run_id, grace)
    be.launch, be.stop = launch, stop


@unittest.skipUnless(LINUX, "needs Linux")
class CrashInjection(unittest.TestCase):
    def scenario(self, at):
        root = tempfile.mkdtemp(prefix="jueq-crash-")
        try:
            write_json(os.path.join(root, "config.json"), {
                "resources": {"cpu": {"kind": "counted", "capacity": 4}},
                "queues": {"default": {"defaults": {"resources": {"cpu": 1}}}},
                "tick_s": 0.2, "fast_tick_s": 0.1, "grace_s": 2, "keep_warm_s": 0.5,
                "startup_timeout_s": 20, "launch_grace_s": 1,
                "services": {"web": {"argv": [sys.executable, "-m", "http.server", "{port}",
                                              "--bind", "127.0.0.1"],
                                     "port": "auto", "ready": {"http": "/"}, "placement": "own",
                                     "resources": {"cpu": 1}}}})
            os.environ["JUEQ_ROOT"] = root
            counter, hooks = os.path.join(root, "COUNTER"), os.path.join(root, "HOOKS")
            with contextlib.redirect_stdout(io.StringIO()):
                cli_main(["add", "--needs", "web", "--on-end", f"echo hook >> {hooks}", "--",
                          "sh", "-c", f"echo run >> {counter}; {sys.executable} -c \"{CLIENT}\""])
            cfg = load_config(root)
            inj = Injector(at)
            w = Worker(cfg, store=Store(root))
            instrument(w, inj)
            crashed = None
            end = time.time() + 60
            while time.time() < end:
                try:
                    w.tick()
                except Crash as c:
                    crashed = str(c)
                    w = Worker(cfg, store=Store(root))    # restart: fresh memory, same disk
                    inj.at = 0
                t = next(iter(Store(root).load_tasks()[0].values()))
                inst = Store(root).load_instances()
                if t["state"] == "done" and (t.get("hooks") or {}).get("state") == "done" \
                        and not inst and os.path.exists(hooks):
                    break
                time.sleep(0.1)
            msg = f"crash at op {at} ({crashed})"
            self.assertEqual(t["state"], "done", msg)
            self.assertFalse(inst, msg)
            with open(counter) as f:
                self.assertEqual(f.read().count("run"), 1, msg)
            time.sleep(0.3)
            with open(hooks) as f:
                self.assertEqual(f.read().count("hook"), 1, msg)
            for rid in os.listdir(os.path.join(root, "runs")):   # nothing left running
                self.assertNotEqual(w.backend.probe(rid)["state"], "running", f"{msg}: {rid}")
            return inj.n, crashed
        finally:
            os.environ.pop("JUEQ_ROOT", None)
            shutil.rmtree(root, ignore_errors=True)

    def test_crash_everywhere(self):
        total, _ = self.scenario(at=0)          # baseline: count operations without crashing
        self.assertGreater(total, 10)
        for at in range(1, total + 1):
            with self.subTest(at=at):
                self.scenario(at)


if __name__ == "__main__":
    unittest.main()
