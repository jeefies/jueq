"""Integration tests with real processes. Linux only; never touches GPUs (cpu-only config)."""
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
    "autoconf": False,      # hermetic: nothing inferred from the host (no `default` queue, no GPUs)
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


class _E2EBase(unittest.TestCase):
    """Helpers only: a worker on a private JUEQ_ROOT driven through the real CLI."""

    def start(self, config, prefix):
        self.root = tempfile.mkdtemp(prefix=prefix)
        write_json(os.path.join(self.root, "config.json"), config)
        self.env = dict(os.environ, JUEQ_ROOT=self.root, PYTHONPATH=REPO)
        self.q("worker", "start")

    def tearDown(self):
        """Orderly shutdown through jueq; whatever happens, kill leftovers and remove the root."""
        try:
            if read_json(os.path.join(self.root, "worker.json"), {}) and self.worker_alive():
                subprocess.run([sys.executable, "-m", "jueq", "pause", "--now"], env=self.env,
                               capture_output=True)
                wait_for(lambda: not any(t["state"] in ("running", "preparing")
                                         for t in map(self.task, self.task_ids())), timeout=20)
                self.q("svc", "stop", check=False)
                wait_for(lambda: not read_json(os.path.join(self.root, "state", "instances.json"), {}),
                         timeout=20)
                self.q("worker", "stop", check=False)
        finally:
            self.kill_leftovers()
            shutil.rmtree(self.root, ignore_errors=True)

    def worker_alive(self):
        return subprocess.run([sys.executable, "-m", "jueq", "worker", "status"], env=self.env,
                              capture_output=True).returncode == 0

    def kill_leftovers(self):
        """Last resort when jueq itself is broken: stop processes recorded under THIS test root only."""
        targets = []
        w = read_json(os.path.join(self.root, "worker.json"), {}) or {}
        if w.get("pid"):
            targets.append((w["pid"], False))
        runs = os.path.join(self.root, "runs")
        for rid in os.listdir(runs) if os.path.isdir(runs) else []:
            p = read_json(os.path.join(runs, rid, "proc.json"), {}) or {}
            if p.get("child_pgid"):
                targets.append((p["child_pgid"], True))
            if p.get("runner_pid"):
                targets.append((p["runner_pid"], False))
        for pid, group in targets:
            try:
                with open(f"/proc/{pid}/environ", "rb") as f:
                    if f"JUEQ_ROOT={self.root}\0".encode() not in f.read():
                        continue                       # gone, or pid reused by something else
                os.killpg(pid, signal.SIGKILL) if group else os.kill(pid, signal.SIGKILL)
            except (FileNotFoundError, ProcessLookupError, PermissionError):
                pass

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

    def task_ids(self):
        return [f[:-5] for f in os.listdir(os.path.join(self.root, "tasks")) if f.endswith(".json")]


@unittest.skipUnless(LINUX, "needs Linux")
class EndToEnd(_E2EBase):
    def setUp(self):
        self.start(CONFIG, "jueq-e2e-")

    def test_done_and_log(self):
        tid = self.add("--", "sh", "-c", "echo cpu=$JUEQ_ALLOC_CPU; echo 你好")
        wait_for(lambda: self.task(tid)["state"] == "done")
        out = self.q("log", tid)
        self.assertIn("cpu=1", out)
        self.assertIn("你好", out)

    def test_add_follow_and_wait(self):
        r = subprocess.run([sys.executable, "-m", "jueq", "add", "--follow", "--", "sh", "-c",
                            "echo line1; sleep 1; echo line2"], env=self.env, capture_output=True,
                           text=True, timeout=60)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout.split(), ["line1", "line2"])    # only the task's output on stdout
        self.assertIn(": done", r.stderr)
        r = subprocess.run([sys.executable, "-m", "jueq", "add", "--wait", "--", "sh", "-c", "exit 5"],
                           env=self.env, capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 1)
        self.assertIn("exit 5", r.stderr)

    def test_worker_start_without_pythonpath(self):
        """The CLI must make the package importable for the detached worker itself."""
        self.q("worker", "stop")
        env = {k: v for k, v in self.env.items() if k != "PYTHONPATH"}
        code = f"import sys; sys.path.insert(0, {REPO!r}); from jueq.cli import main; main(sys.argv[1:])"
        cwd = tempfile.mkdtemp(prefix="jueq-cwd-")
        try:
            subprocess.run([sys.executable, "-c", code, "worker", "start"], env=env, cwd=cwd,
                           check=True, capture_output=True, timeout=30)
            tid = self.add("--", "true")
            self.assertTrue(wait_for(lambda: self.task(tid)["state"] == "done", timeout=30))
        finally:
            shutil.rmtree(cwd, ignore_errors=True)

    def test_wait_returns_on_blocked(self):
        bad = self.add("--", "false")
        dep = self.add("--after", bad, "--", "true")
        r = subprocess.run([sys.executable, "-m", "jueq", "wait", dep, "--timeout", "60"], env=self.env,
                           capture_output=True, text=True, timeout=90)
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)      # not 2 (timeout): it must not hang
        self.assertIn("blocked", r.stdout)
        self.assertIn(bad, r.stdout)                                # says which dependency failed

    def test_teardown_fallback_kills_only_this_root(self):
        tid = self.add("--", "sleep", "300")
        wait_for(lambda: self.task(tid)["state"] == "running", timeout=30)
        proc = read_json(os.path.join(self.root, "runs", self.task(tid)["run_id"], "proc.json"))
        worker = read_json(os.path.join(self.root, "worker.json"))["pid"]
        self.kill_leftovers()
        for pid in (proc["runner_pid"], proc["child_pid"], worker):
            wait_for(lambda: not os.path.exists(f"/proc/{pid}") or
                     open(f"/proc/{pid}/stat").read().split(")")[1].split()[0] == "Z", timeout=10)

    def test_ls_positions(self):
        self.q("pause")
        ids = [self.add("--", "true") for _ in range(3)]
        self.q("mv", ids[2], "1")
        out = self.q("ls")
        pos = {line.split()[0]: line.split()[4] for line in out.splitlines() if line.startswith(tuple(ids))}
        self.assertEqual([pos[i] for i in ids], ["#2", "#3", "#1"])
        self.q("resume")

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


SLOT_SERVER = ("import http.server,os,sys\n"
               "class H(http.server.BaseHTTPRequestHandler):\n"
               "    def do_GET(s):\n"
               "        b=(os.environ['NAME']+' '+os.environ['SLOT']).encode()\n"
               "        s.send_response(200); s.end_headers(); s.wfile.write(b)\n"
               "    def log_message(s,*a): pass\n"
               "http.server.HTTPServer(('127.0.0.1',int(sys.argv[1])),H).serve_forever()\n")


@unittest.skipUnless(LINUX, "needs Linux")
class WithConsumer(_E2EBase):
    """One fake device: services run on the consumer's unit and are evicted for another service."""

    def setUp(self):
        self.srv = tempfile.NamedTemporaryFile("w", suffix=".py", delete=False)
        self.srv.write(SLOT_SERVER)
        self.srv.close()

        def svc(name):
            return {"argv": [sys.executable, self.srv.name, "{port}"], "env": {"NAME": name},
                    "port": "auto", "ready": {"http": "/"}, "placement": "with_consumer"}
        self.start(dict(CONFIG, resources={"slot": {"kind": "indexed", "units": ["7"], "env": "SLOT"}},
                        queues={"dev": {"barrier": True, "defaults": {"resources": {"slot": 1}}}},
                        services={"m1": svc("m1"), "m2": svc("m2")}, keep_warm_s=60), "jueq-wc-")
        self.addCleanup(os.unlink, self.srv.name)

    def client(self, svc):
        return [sys.executable, "-c",
                f"import os,urllib.request as u;print('task', os.environ['SLOT'], "
                f"u.urlopen(os.environ['JUEQ_SVC_{svc.upper()}_URL']).read().decode())"]

    def instances(self):
        return read_json(os.path.join(self.root, "state", "instances.json"), {})

    def test_same_unit_reuse_then_evict(self):
        a = self.add("--needs", "m1", "--", *self.client("m1"))
        b = self.add("--needs", "m1", "--", *self.client("m1"))
        c = self.add("--needs", "m2", "--", *self.client("m2"))
        r = subprocess.run([sys.executable, "-m", "jueq", "wait", a, b, c, "--timeout", "60"],
                           env=self.env, capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("task 7 m1 7", self.q("log", a))        # service saw the task's unit
        self.assertIn("task 7 m2 7", self.q("log", c))
        sa, sb = (self.task(x)["runs"][-1]["services"][0]["run_id"] for x in (a, b))
        self.assertEqual(sa, sb)                              # m1 reused by b
        self.assertEqual(list(self.instances()), ["m2@slot:7"])   # m1 evicted for c
        events = self.q("events", "-n", "200")
        self.assertIn('"action": "evict"', events)

    def test_wait_exit_codes_and_restart(self):
        bad = self.add("--", "sh", "-c", "exit 2")
        r = subprocess.run([sys.executable, "-m", "jueq", "wait", bad, "--timeout", "30"],
                           env=self.env, capture_output=True, text=True)
        self.assertEqual(r.returncode, 1)
        self.assertIn("exit 2", r.stdout)
        slow = self.add("--", "sleep", "30")
        r = subprocess.run([sys.executable, "-m", "jueq", "wait", slow, "--timeout", "1"],
                           env=self.env, capture_output=True, text=True)
        self.assertEqual(r.returncode, 2)
        before = read_json(os.path.join(self.root, "worker.json"))["pid"]
        self.q("worker", "restart")
        after = read_json(os.path.join(self.root, "worker.json"))["pid"]
        self.assertNotEqual(before, after)
        self.assertEqual(self.task(slow)["state"], "running")     # unaffected by the restart


if __name__ == "__main__":
    unittest.main()
