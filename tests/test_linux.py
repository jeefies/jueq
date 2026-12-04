"""Integration tests with real processes. Linux only; never touches GPUs (cpu-only config)."""
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

LINUX = sys.platform.startswith("linux")
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

if LINUX:
    from jueq.backend import LocalBackend
    from jueq.util import read_json, write_json

CONFIG = {
    "resources": {"cpu": {"kind": "counted", "capacity": 4}},
    "queues": {"default": {"defaults": {"resources": {"cpu": 1}}}},
    "tick_s": 1, "fast_tick_s": 0.3, "grace_s": 2, "keep_warm_s": 3, "startup_timeout_s": 20,
    "services": {"web": {"argv": [sys.executable, "-m", "http.server", "{port}", "--bind", "127.0.0.1"],
                         "port": "auto", "ready": {"http": "/"}, "placement": "own",
                         "resources": {"cpu": 1}}},
}


def wait_for(pred, timeout=20.0, step=0.2):
    end = time.time() + timeout
    while time.time() < end:
        v = pred()
        if v:
            return v
        time.sleep(step)
    raise AssertionError("condition not met in time")


@unittest.skipUnless(LINUX, "needs Linux")
class RunnerBackend(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jueq-test-")
        self.b = LocalBackend(self.root)

    def tearDown(self):
        for c in self.b.children:
            c.wait(timeout=10)
        shutil.rmtree(self.root, ignore_errors=True)

    def spec(self, argv, **kw):
        s = {"argv": argv, "cwd": self.root, "env": {"PATH": os.environ["PATH"]}, "inherit_env": False,
             "log": os.path.join(self.root, "logs", "x.log"), "timeout_s": None, "grace_s": 1}
        s.update(kw)
        return s

    def test_exit_code_and_log(self):
        self.b.launch("r1", self.spec(["sh", "-c", "echo hello $JUEQ_RUN_ID; exit 3"]))
        st = wait_for(lambda: (s := self.b.probe("r1"))["state"] == "exited" and s)
        self.assertEqual(st["exit"]["exit_code"], 3)
        with open(os.path.join(self.root, "logs", "x.log")) as f:
            self.assertIn("hello r1", f.read())

    def test_launch_is_idempotent(self):
        self.b.launch("r1", self.spec(["sh", "-c", "echo once >> " + os.path.join(self.root, "count")]))
        self.b.launch("r1", self.spec(["sh", "-c", "echo once >> " + os.path.join(self.root, "count")]))
        wait_for(lambda: self.b.probe("r1")["state"] == "exited")
        with open(os.path.join(self.root, "count")) as f:
            self.assertEqual(f.read().count("once"), 1)

    def test_timeout(self):
        self.b.launch("r1", self.spec(["sleep", "30"], timeout_s=1))
        st = wait_for(lambda: (s := self.b.probe("r1"))["state"] == "exited" and s, timeout=10)
        self.assertEqual(st["exit"]["reason"], "timeout")

    def test_stop_with_term_ignoring_child(self):
        self.b.launch("r1", self.spec(["sh", "-c", "trap '' TERM; sleep 30"]))
        wait_for(lambda: os.path.exists(os.path.join(self.root, "runs", "r1", "proc.json")))
        self.assertEqual(self.b.probe("r1")["state"], "running")
        self.b.stop("r1", 1)
        st = wait_for(lambda: (s := self.b.probe("r1"))["state"] == "exited" and s, timeout=10)
        self.assertEqual(st["exit"]["reason"], "stopped")
        self.assertEqual(st["exit"]["signal"], signal.SIGKILL)

    def test_child_keeps_lock_after_runner_kill9(self):
        self.b.launch("r1", self.spec(["sleep", "30"]))
        pj = wait_for(lambda: read_json(os.path.join(self.root, "runs", "r1", "proc.json")))
        os.kill(pj["runner_pid"], signal.SIGKILL)
        time.sleep(0.5)
        self.b.reap()
        self.assertEqual(self.b.probe("r1")["state"], "running")      # child still holds the lock
        self.assertIn(pj["child_pid"], self.b.ours_pids(["r1"]))
        self.b.stop("r1", 1)                                           # fallback: killpg
        st = wait_for(lambda: (s := self.b.probe("r1"))["state"] == "lost" and s, timeout=10)
        self.assertTrue(st["started"])

    def test_spawn_error(self):
        self.b.launch("r1", self.spec(["/nonexistent/binary"]))
        st = wait_for(lambda: (s := self.b.probe("r1"))["state"] == "exited" and s)
        self.assertEqual(st["exit"]["reason"], "spawn_error")


@unittest.skipUnless(LINUX, "needs Linux")
class EndToEnd(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jueq-e2e-")
        write_json(os.path.join(self.root, "config.json"), CONFIG)
        self.env = dict(os.environ, JUEQ_ROOT=self.root, PYTHONPATH=REPO)
        self.q("worker", "start")

    def tearDown(self):
        subprocess.run([sys.executable, "-m", "jueq", "pause", "--now"], env=self.env, capture_output=True)
        time.sleep(1)
        self.q("worker", "stop", check=False)
        shutil.rmtree(self.root, ignore_errors=True)

    def q(self, *args, check=True):
        r = subprocess.run([sys.executable, "-m", "jueq", *args], env=self.env, capture_output=True,
                           text=True, cwd=self.root, timeout=120)
        if check and r.returncode:
            raise AssertionError(f"jueq {args}: {r.returncode}\n{r.stdout}\n{r.stderr}")
        return r.stdout

    def task(self, tid):
        return read_json(os.path.join(self.root, "tasks", tid + ".json"))

    def add(self, *args):
        return self.q("add", *args).split()[0]

    def test_done_and_log(self):
        tid = self.add("--", "sh", "-c", "echo cpu=$JUEQ_ALLOC_CPU; echo 你好")
        wait_for(lambda: self.task(tid)["state"] == "done")
        out = self.q("log", tid)
        self.assertIn("cpu=1", out)
        self.assertIn("你好", out)

    def test_kill(self):
        tid = self.add("--", "sleep", "60")
        wait_for(lambda: self.task(tid)["state"] == "running")
        self.q("kill", tid)
        self.assertEqual(self.task(tid)["state"], "killed")

    def test_worker_crash_and_restart(self):
        tid = self.add("--", "sh", "-c", "sleep 3; echo survived")
        wait_for(lambda: self.task(tid)["state"] == "running")
        pid = read_json(os.path.join(self.root, "worker.json"))["pid"]
        os.kill(pid, signal.SIGKILL)
        time.sleep(4)                                   # task finishes while no worker exists
        self.q("worker", "start")
        wait_for(lambda: self.task(tid)["state"] == "done")
        self.assertIn("survived", self.q("log", tid))

    def test_service_lifecycle(self):
        client = ("import os,urllib.request as u;"
                  "print(u.urlopen(os.environ['JUEQ_SVC_WEB_URL']).status)")
        a = self.add("--needs", "web", "--", sys.executable, "-c", client)
        b = self.add("--needs", "web", "--after", a, "--", sys.executable, "-c", client)
        wait_for(lambda: self.task(b)["state"] in ("done", "failed"), timeout=40)
        self.assertEqual(self.task(a)["state"], "done")
        self.assertEqual(self.task(b)["state"], "done")
        self.assertIn("200", self.q("log", b))
        ra, rb = self.task(a)["runs"][-1]["services"][0], self.task(b)["runs"][-1]["services"][0]
        self.assertEqual(ra["run_id"], rb["run_id"])     # same instance reused
        wait_for(lambda: not read_json(os.path.join(self.root, "state", "instances.json"), {}), timeout=20)

    def test_on_end_hook(self):
        marker = os.path.join(self.root, "DONE")
        tid = self.add("--on-end", f"echo $JUEQ_STATE $JUEQ_EXIT > {marker}", "--", "sh", "-c", "exit 4")
        def content():
            if os.path.exists(marker):
                with open(marker) as f:
                    return f.read().strip()
        wait_for(content)
        self.assertEqual(content().split(), ["failed", "4"])
        self.assertEqual(self.task(tid)["fail_reason"], "exit 4")


if __name__ == "__main__":
    unittest.main()
