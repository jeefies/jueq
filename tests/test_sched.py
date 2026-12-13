import unittest

from jueq.plan import task_launch
from tests.sim import Sim

CPU = {"cpu": {"kind": "counted", "capacity": 4}}
GPU1 = {"gpu": {"kind": "indexed", "units": ["0"], "env": "CUDA_VISIBLE_DEVICES",
                "idle": {"sensor": "fake", "for": "10m"}}}
GPU2 = {"gpu": {"kind": "indexed", "units": ["0", "1"], "env": "CUDA_VISIBLE_DEVICES",
                "idle": {"sensor": "fake", "for": "10m"}}}
Q = {"default": {"defaults": {"resources": {"cpu": 1}}}}
GQ = {"gpu": {"barrier": True, "defaults": {"resources": {"gpu": 1}}}}
SVC = {"a": {"argv": ["srv", "{port}"], "port": "auto", "ready": {"tcp": True}},
       "b": {"argv": ["srv", "{port}"], "port": "auto", "ready": {"tcp": True}}}


class Basics(unittest.TestCase):
    def test_run_to_done(self):
        s = Sim(CPU, Q)
        t = s.add(resources={"cpu": 1})
        s.tick()
        self.assertEqual(s.state(t), "running")
        rid = s.t(t)["run_id"]
        self.assertEqual(rid, f"{t}.1")
        self.assertEqual(s.launched, [rid])
        s.finish(rid, 0)
        s.tick()
        self.assertEqual(s.state(t), "done")
        self.assertEqual(s.t(t)["alloc"], {})

    def test_counted_capacity(self):
        s = Sim(CPU, Q)
        ids = [s.add(resources={"cpu": 2}) for _ in range(3)]
        s.tick()
        self.assertEqual([s.state(i) for i in ids], ["running", "running", "pending"])
        self.assertIn("cpu: 0 free", s.t(ids[2])["wait_reason"])

    def test_retry_then_fail(self):
        s = Sim(CPU, Q)
        t = s.add(resources={"cpu": 1}, retries=1)
        s.tick()
        s.finish(s.t(t)["run_id"], 3)
        s.tick()
        self.assertEqual(s.t(t)["attempt"], 1)
        self.assertEqual(s.state(t), "running")          # re-admitted in the same tick
        self.assertEqual(s.t(t)["run_id"], f"{t}.2")
        s.finish(s.t(t)["run_id"], 3)
        s.tick()
        self.assertEqual(s.state(t), "failed")
        self.assertEqual(s.t(t)["fail_reason"], "exit 3")

    def test_timeout_reported_by_runner(self):
        s = Sim(CPU, Q)
        t = s.add(resources={"cpu": 1})
        s.tick()
        s.finish(s.t(t)["run_id"], None, reason="timeout")
        s.tick()
        self.assertEqual(s.state(t), "timeout")

    def test_dependencies(self):
        s = Sim(CPU, Q)
        a = s.add(resources={"cpu": 4})
        b = s.add(resources={"cpu": 1}, after=[a])
        c = s.add(resources={"cpu": 1}, after_any=[a])
        s.tick()
        self.assertEqual(s.state(b), "pending")
        self.assertEqual(s.t(b)["wait_reason"], f"after {a}")
        s.finish(s.t(a)["run_id"], 1)
        s.tick()
        self.assertEqual(s.state(b), "blocked")
        self.assertEqual(s.state(c), "running")

    def test_crash_between_state_and_launch_relaunches(self):
        s = Sim(CPU, Q)
        t = s.add(resources={"cpu": 1})
        s.tick()
        rid = s.t(t)["run_id"]
        del s.runs[rid]                  # worker died before backend.launch
        s.launched.clear()
        s.tick()
        self.assertEqual(s.launched, [rid])
        self.assertEqual(s.state(t), "running")

    def test_lost_before_start_requeues_without_retry(self):
        s = Sim(CPU, Q)
        t = s.add(resources={"cpu": 1})
        s.tick()
        s.runs[s.t(t)["run_id"]] = {"state": "lost", "started": False}
        s.tick()
        self.assertEqual(s.t(t)["attempt"], 0)
        self.assertEqual(s.t(t)["run_id"], f"{t}.2")     # new run id, never reused

    def test_lost_after_start(self):
        s = Sim(CPU, Q)
        t = s.add(resources={"cpu": 1})
        s.tick()
        s.runs[s.t(t)["run_id"]] = {"state": "lost", "started": True}
        s.tick()
        self.assertEqual(s.state(t), "lost")


class Intents(unittest.TestCase):
    def test_kill_running(self):
        s = Sim(CPU, Q)
        t = s.add(resources={"cpu": 1})
        s.tick()
        s.intent("kill", t)
        s.tick()                          # stop_request written + stop effect
        self.assertEqual(s.t(t)["stop_request"], "kill")
        self.assertIn(s.t(t)["run_id"], s.stopped)
        s.tick()
        self.assertEqual(s.state(t), "killed")

    def test_pause_now_returns_to_front(self):
        s = Sim(CPU, Q)
        a = s.add(resources={"cpu": 4})
        b = s.add(resources={"cpu": 4})
        s.tick()
        s.intent("pause", None, now=True)
        s.tick()
        s.tick()
        self.assertEqual(s.state(a), "pending")
        self.assertLess(s.t(a)["order"], s.t(b)["order"])
        self.assertEqual(s.t(a)["attempt"], 0)
        s.intent("resume")
        s.tick()
        self.assertEqual(s.state(a), "running")

    def test_hold_release_rm_mv(self):
        s = Sim(CPU, Q)
        s.add(resources={"cpu": 4})
        b, c = s.add(resources={"cpu": 4}), s.add(resources={"cpu": 4})
        s.intent("hold", b)
        s.tick()
        self.assertEqual(s.state(b), "held")
        s.intent("release", b)
        s.intent("mv", c, pos=1)
        s.tick()
        self.assertLess(s.t(c)["order"], s.t(b)["order"])
        s.intent("rm", b)
        s.tick()
        self.assertEqual(s.state(b), "removed")

    def test_unknown_target_is_consumed(self):
        s = Sim(CPU, Q)
        s.intent("kill", "nope")
        plan = s.tick()
        self.assertTrue(plan.consumed[0][1].startswith("error"))


class Gpu(unittest.TestCase):
    def test_waits_for_external_idle(self):
        s = Sim(GPU1, GQ, units={"gpu": ["0"]})
        t = s.add(resources={"gpu": 1}, queue="gpu")
        s.busy("fake", "0")
        s.tick()
        self.assertIn("busy: pid 1234", s.t(t)["wait_reason"])
        s.idle("fake", ["0"], seconds=180)
        s.tick()
        self.assertIn("idle 3.0/10 min", s.t(t)["wait_reason"])
        s.idle("fake", ["0"], seconds=601)
        s.tick()
        self.assertEqual(s.state(t), "running")
        self.assertEqual(s.t(t)["alloc"], {"gpu": ["0"]})

    def test_barrier(self):
        s = Sim(GPU2, GQ, units={"gpu": ["0", "1"]})
        s.idle("fake", ["0", "1"])
        a = s.add(resources={"gpu": 1}, queue="gpu", gates=["file:x"])
        b = s.add(resources={"gpu": 1}, queue="gpu")
        s.tick()
        self.assertEqual(s.state(b), "pending")
        self.assertIn("barrier", s.t(b)["wait_reason"])
        s.gate_obs[(a, "file:x")] = True
        s.tick()
        self.assertEqual((s.state(a), s.state(b)), ("running", "running"))

    def test_reserve_prevents_starvation(self):
        q = {"eval": {"priority": 10, "reserve": True, "defaults": {}},
             "train": {"defaults": {}}}
        s = Sim(GPU2, q, units={"gpu": ["0", "1"]})
        s.idle("fake", ["0", "1"])
        t1 = s.add(resources={"gpu": 1}, queue="train")
        s.tick()
        ev = s.add(resources={"gpu": 2}, queue="eval")
        t2 = s.add(resources={"gpu": 1}, queue="train")
        s.tick()
        self.assertEqual(s.state(t2), "pending")      # gpu1 is reserved for eval
        s.finish(s.t(t1)["run_id"])
        s.tick()
        self.assertEqual(s.state(ev), "running")
        self.assertEqual(s.t(ev)["alloc"], {"gpu": ["0", "1"]})

    def test_sensor_unknown_blocks(self):
        s = Sim(GPU1, GQ, units={"gpu": ["0"]})
        t = s.add(resources={"gpu": 1}, queue="gpu")
        s.tick()
        self.assertIn("unknown", s.t(t)["wait_reason"])


def gpu_first(cpu, gpus):
    res = {"cpu": {"kind": "counted", "capacity": cpu},
           "gpu": {"kind": "indexed", "units": gpus, "env": "CUDA_VISIBLE_DEVICES",
                   "idle": {"sensor": "fake", "for": "10m"}, "first": True, "carve": {"cpu": 1}}}
    s = Sim(res, {"default": {"defaults": {"resources": {"cpu": 1}}},
                  "gpu": {"barrier": True, "defaults": {"resources": {"gpu": 1}}}}, units={"gpu": gpus})
    s.idle("fake", gpus)
    return s


class GpuFirst(unittest.TestCase):
    def test_gpu_task_admitted_before_earlier_cpu_task(self):
        s = gpu_first(2, ["0"])
        c = s.add(resources={"cpu": 2})
        g = s.add(resources={"gpu": 1}, queue="gpu")
        s.tick()
        self.assertEqual(s.state(g), "running")
        self.assertEqual(s.t(g)["alloc"], {"cpu": 1, "gpu": ["0"]})     # carve: 1 core by default
        self.assertEqual(s.state(c), "pending")
        self.assertIn("cpu: 1 free, need 2", s.t(c)["wait_reason"])
        env = task_launch(s.t(g), {}, s.cfg, "/tmp/x.log")["env"]
        self.assertEqual(env["JUEQ_ALLOC_CPU"], "1")

    def test_cpu_tasks_leave_a_core_per_free_gpu(self):
        s = gpu_first(4, ["0", "1"])
        cs = [s.add(resources={"cpu": 1}) for _ in range(3)]
        s.tick()
        self.assertEqual([s.state(c) for c in cs], ["running", "running", "pending"])
        self.assertIn("+2 kept for gpu", s.t(cs[2])["wait_reason"])
        g = [s.add(resources={"gpu": 1}, queue="gpu") for _ in range(2)]
        s.tick()
        self.assertEqual([s.state(x) for x in g], ["running", "running"])
        self.assertEqual(s.state(cs[2]), "pending")                      # 4 = 2 cpu tasks + 2 gpu tasks

    def test_kept_cores_follow_busy_gpus_too(self):
        s = gpu_first(3, ["0"])
        s.busy("fake", "0")                       # someone else's job: still keep its core ready
        cs = [s.add(resources={"cpu": 1}) for _ in range(3)]
        s.tick()
        self.assertEqual([s.state(c) for c in cs], ["running", "running", "pending"])

    def test_declared_cores_are_held_back_for_gpu_task(self):
        s = gpu_first(6, ["0"])
        a = s.add(resources={"cpu": 3})
        s.tick()
        g = s.add(resources={"gpu": 1, "cpu": 5}, queue="gpu")
        b = s.add(resources={"cpu": 1})
        s.tick()
        self.assertEqual(s.state(g), "pending")
        self.assertIn("cpu: 3 free, need 5", s.t(g)["wait_reason"])
        self.assertEqual(s.state(b), "pending")                         # would fit, but held back
        s.finish(s.t(a)["run_id"])
        s.tick()
        self.assertEqual(s.state(g), "running")
        self.assertEqual(s.t(g)["alloc"], {"cpu": 5, "gpu": ["0"]})
        self.assertEqual(s.state(b), "running")                         # the 6th core

    def test_no_hold_back_while_the_gpu_is_unavailable(self):
        s = gpu_first(6, ["0"])
        s.busy("fake", "0")
        a = s.add(resources={"cpu": 3})
        s.tick()
        g = s.add(resources={"gpu": 1, "cpu": 5}, queue="gpu")
        b = s.add(resources={"cpu": 1})
        s.tick()
        self.assertEqual(s.state(g), "pending")
        self.assertEqual((s.state(a), s.state(b)), ("running", "running"))

    def test_own_service_cannot_take_kept_cores(self):
        s = gpu_first(2, ["0"])
        s.cfg["services"] = {}
        from jueq.services import normalize_spec
        s.specs["s"] = normalize_spec("s", {"argv": ["srv"], "placement": "own", "resources": {"cpu": 2},
                                            "ready": {"tcp": True}}, s.cfg)
        t = s.add(resources={}, needs=["s"])
        s.tick()
        self.assertEqual(s.state(t), "pending")
        self.assertIn("service s: cpu: 1 free (+1 kept for gpu), need 2", s.t(t)["wait_reason"])

    def test_own_service_on_a_gpu_gets_its_core(self):
        s = gpu_first(4, ["0"])
        from jueq.services import normalize_spec
        s.specs["s"] = normalize_spec("s", {"argv": ["srv"], "placement": "own", "resources": {"gpu": 1},
                                            "ready": {"tcp": True}}, s.cfg)
        t = s.add(resources={"cpu": 1}, needs=["s"])
        s.tick()
        self.assertEqual(s.state(t), "preparing")
        self.assertEqual(s.instances["s"]["alloc"], {"cpu": 1, "gpu": ["0"]})
        c = s.add(resources={"cpu": 3})
        s.tick()
        self.assertIn("cpu: 2 free, need 3", s.t(c)["wait_reason"])     # 4 - task 1 - service 1

    def test_carve_validation(self):
        with self.assertRaisesRegex(ValueError, "not a counted resource"):
            Sim({"gpu": {"kind": "indexed", "units": ["0"], "carve": {"cpu": 1}}}, {"q": {}})
        with self.assertRaisesRegex(ValueError, "only for indexed"):
            Sim({"cpu": {"kind": "counted", "capacity": 2, "carve": {"cpu": 1}}}, {"q": {}})

    def test_without_first_and_carve_nothing_changes(self):
        s = Sim({**CPU, **GPU1}, {**Q, **GQ}, units={"gpu": ["0"]})
        s.idle("fake", ["0"])
        c = s.add(resources={"cpu": 4})
        g = s.add(resources={"gpu": 1}, queue="gpu")
        s.tick()
        self.assertEqual((s.state(c), s.state(g)), ("running", "running"))
        self.assertEqual(s.t(g)["alloc"], {"gpu": ["0"]})


class Services(unittest.TestCase):
    def setup(self, units=("0",), services=SVC):
        res = GPU2 if len(units) == 2 else GPU1
        s = Sim(res, GQ, services=services, units={"gpu": list(units)})
        s.idle("fake", list(units))
        return s

    def bring_up(self, s):
        """Advance until every starting instance is launched, then mark them ready."""
        s.tick()
        for k, i in s.instances.items():
            if i["state"] == "starting":
                s.ready[k] = True
        s.tick()

    def test_start_reuse_and_gc(self):
        s = self.setup()
        a = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        b = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        self.assertEqual(s.state(a), "preparing")
        self.assertEqual(s.instances["a@gpu:0"]["state"], "planned")
        self.bring_up(s)
        self.assertEqual(s.state(a), "running")
        launches = [r for r in s.launched if r.startswith("svc.")]
        self.assertEqual(len(launches), 1)
        s.finish(s.t(a)["run_id"])
        s.tick()
        s.tick()
        self.assertEqual(s.state(b), "running")       # reused, no new instance launch
        self.assertEqual(len([r for r in s.launched if r.startswith("svc.")]), 1)
        env = task_launch(s.t(b), s.instances, s.cfg, "x")["env"]
        self.assertEqual(env["JUEQ_SVC_A_PORT"], str(s.instances["a@gpu:0"]["port"]))
        self.assertEqual(env["CUDA_VISIBLE_DEVICES"], "0")
        s.finish(s.t(b)["run_id"])
        s.tick()
        s.tick(dt=601)
        self.assertEqual(s.instances["a@gpu:0"]["state"], "stopping")

    def test_manual_svc_stop_spares_instances_in_use(self):
        s = self.setup(units=("0", "1"))
        a = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        self.bring_up(s)
        s.finish(s.t(a)["run_id"])
        s.tick()
        b = s.add(resources={"gpu": 1}, queue="gpu", needs=["b"])
        s.tick()
        self.bring_up(s)
        self.assertEqual(s.state(b), "running")
        s.intent("svc_stop")
        plan = s.tick()
        self.assertEqual(plan.consumed[0][1], "stopping a@gpu:0")
        self.assertEqual(s.instances["b@gpu:1"]["state"], "ready")
        s.intent("svc_stop", "b@gpu:1")
        plan = s.tick()
        self.assertTrue(plan.consumed[0][1].startswith("error"))

    def test_evict_for_other_service(self):
        s = self.setup()
        a = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        self.bring_up(s)
        s.finish(s.t(a)["run_id"])
        s.tick()
        b = s.add(resources={"gpu": 1}, queue="gpu", needs=["b"])
        s.tick()
        self.assertEqual(s.state(b), "preparing")
        self.assertEqual(s.instances["a@gpu:0"]["state"], "stopping")
        self.assertEqual(s.instances["b@gpu:0"]["wait_for"], ["a@gpu:0"])
        s.tick()                                       # a exits (Sim stops immediately)
        self.assertNotIn("a@gpu:0", s.instances)
        self.bring_up(s)
        self.assertEqual(s.state(b), "running")

    def idle_a_b_slow_to_stop(self, s):
        """a and b idle on gpu:0, and neither exits on stop until told to."""
        t = s.add(resources={"gpu": 1}, queue="gpu", needs=["a", "b"])
        s.tick()
        self.bring_up(s)
        s.finish(s.t(t)["run_id"])
        s.tick()
        rids = {k: i["run_id"] for k, i in s.instances.items()}
        s.slow_stop |= set(rids.values())
        return rids

    def assert_waits_for_evicted(self, s, t, gone):
        """t stays preparing over several ticks while `gone` stop, then starts exactly once after."""
        launched = len(s.launched)
        for _ in range(3):
            s.tick()
            self.assertEqual(s.state(t), "preparing")
            self.assertIn("evicted", s.t(t)["wait_reason"])
        self.assertEqual(len(s.launched), launched)
        for rid in gone:
            s.runs[rid] = {"state": "exited", "started": True,
                           "exit": {"exit_code": None, "signal": 15, "reason": "stopped"}}
        s.tick()
        self.assertEqual(s.state(t), "running")
        self.assertEqual([r for r in s.launched if r.startswith(t)], [s.t(t)["run_id"]])
        s.tick()
        self.assertEqual(len([r for r in s.launched if r.startswith(t)]), 1)
        self.assertEqual(s.t(t)["wait_for"], [])

    def test_no_needs_waits_for_evicted_services(self):
        s = self.setup()
        rids = self.idle_a_b_slow_to_stop(s)
        t = s.add(resources={"gpu": 1}, queue="gpu")
        s.tick()
        self.assertEqual(s.state(t), "preparing")
        self.assertEqual(s.t(t)["wait_for"], ["a@gpu:0", "b@gpu:0"])
        self.assertEqual({i["state"] for i in s.instances.values()}, {"stopping"})
        self.assert_waits_for_evicted(s, t, rids.values())
        self.assertEqual(s.instances, {})

    def test_reused_needs_waits_for_evicted_services(self):
        s = self.setup()
        rids = self.idle_a_b_slow_to_stop(s)
        t = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        self.assertEqual(s.state(t), "preparing")
        self.assertEqual(s.t(t)["wait_for"], ["b@gpu:0"])
        self.assertEqual(s.instances["a@gpu:0"]["state"], "ready")
        self.assert_waits_for_evicted(s, t, [rids["b@gpu:0"]])
        self.assertEqual(list(s.instances), ["a@gpu:0"])           # a reused, never restarted
        self.assertEqual(s.instances["a@gpu:0"]["run_id"], rids["a@gpu:0"])

    def test_kill_while_waiting_for_eviction(self):
        s = self.setup()
        rids = self.idle_a_b_slow_to_stop(s)
        t = s.add(resources={"gpu": 1}, queue="gpu")
        s.tick()
        s.intent("kill", t)
        s.tick()
        self.assertEqual(s.state(t), "killed")
        self.assertEqual(s.t(t)["wait_for"], [])
        for rid in rids.values():                      # the eviction still runs to completion
            s.finish(rid)
        s.tick()
        self.assertEqual(s.instances, {})
        self.assertFalse([r for r in s.launched if r.startswith(t)])

    def test_pause_now_while_waiting_for_eviction(self):
        s = self.setup()
        rids = self.idle_a_b_slow_to_stop(s)
        t = s.add(resources={"gpu": 1}, queue="gpu")
        s.tick()
        s.intent("pause", "gpu", now=True)
        s.tick()
        self.assertEqual(s.state(t), "pending")
        self.assertEqual(s.t(t)["wait_for"], [])
        for rid in rids.values():
            s.finish(rid)
        s.tick()
        s.intent("resume", "gpu")
        s.tick()
        self.assertEqual(s.state(t), "running")      # nothing left to evict: starts on admission

    def test_preparing_task_without_wait_for_field(self):
        """A task file written before `wait_for` existed still starts."""
        s = self.setup()
        t = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        del s.tasks[t]["wait_for"]
        self.bring_up(s)
        self.assertEqual(s.state(t), "running")

    def test_prefers_free_unit_over_eviction(self):
        s = self.setup(units=("0", "1"))
        a = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        self.bring_up(s)
        s.finish(s.t(a)["run_id"])
        s.tick()
        c = s.add(resources={"gpu": 1}, queue="gpu")
        s.tick()
        self.assertEqual(s.t(c)["alloc"], {"gpu": ["1"]})
        self.assertEqual(s.instances["a@gpu:0"]["state"], "ready")

    def test_fixed_port_conflict_waits(self):
        svc = {"a": {"argv": ["srv"], "port": 8014, "ready": {"tcp": True}}}
        s = self.setup(units=("0", "1"), services=svc)
        q = {"gpu": {"defaults": {"resources": {"gpu": 1}}}}
        s.cfg["queues"] = q
        a = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        b = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        self.assertEqual(s.state(a), "preparing")
        self.assertEqual(s.state(b), "pending")
        self.assertIn("port 8014 used by a@gpu:0", s.t(b)["wait_reason"])

    def test_external_port_waits(self):
        svc = {"a": {"argv": ["srv"], "port": 8014, "ready": {"tcp": True}}}
        s = self.setup(services=svc)
        s.external_ports = {8014}
        t = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        self.assertIn("external", s.t(t)["wait_reason"])

    def test_startup_timeout_fails_task_and_stops_instance(self):
        s = self.setup()
        t = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        s.tick()
        s.tick(dt=700)
        self.assertEqual(s.state(t), "failed")
        self.assertTrue(s.t(t)["fail_reason"].startswith("service_error"))

    def test_service_that_crashed_can_be_started_again(self):
        """Regression (found on a real GPU): a re-planned key reused the old run_id, whose exit.json
        made the new instance look dead immediately, so the service could never start again."""
        s = self.setup()
        t1 = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        s.tick()
        first = next(i["run_id"] for i in s.instances.values())
        s.finish(first, code=1)
        s.tick()
        self.assertEqual(s.state(t1), "failed")
        self.assertEqual(s.instances, {})
        t2 = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        self.bring_up(s)
        second = next(i["run_id"] for i in s.instances.values())
        self.assertNotEqual(first, second)
        self.assertEqual(s.state(t2), "running")

    def test_kill_while_preparing_drops_planned_instance(self):
        s2 = self.setup()
        t = s2.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s2.tick()
        s2.intent("kill", t)
        s2.tick()
        self.assertEqual(s2.state(t), "killed")
        self.assertNotIn("a@gpu:0", s2.instances)

    def test_starting_instance_without_users_still_hard_holds_unit(self):
        s = self.setup()
        t = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        s.tick()                                        # instance starting
        s.intent("kill", t)
        s.tick()
        c = s.add(resources={"gpu": 1}, queue="gpu")
        s.tick()
        self.assertEqual(s.state(c), "pending")         # no double booking of gpu0
        self.assertIn("used by a@gpu:0", s.t(c)["wait_reason"])


class Robustness(unittest.TestCase):
    def test_hooks_are_level_triggered(self):
        s = Sim(CPU, Q)
        t = s.add(resources={"cpu": 1}, on_end=["echo done"])
        s.tick()
        s.finish(s.t(t)["run_id"], 0)
        s.tick()
        hook = f"hook.{t}.1.0"
        self.assertIn(hook, s.launched)
        self.assertEqual(s.t(t)["hooks"]["state"], "pending")
        del s.runs[hook]                 # crash: state saved, hook never launched
        s.launched.clear()
        s.tick()
        self.assertEqual(s.launched, [hook])
        s.launched.clear()
        s.tick()
        self.assertEqual(s.launched, [])
        self.assertEqual(s.t(t)["hooks"]["state"], "done")

    def test_instance_launch_that_never_started_is_retried(self):
        s = Sim(GPU1, GQ, services=SVC, units={"gpu": ["0"]})
        s.idle("fake", ["0"])
        t = s.add(resources={"gpu": 1}, queue="gpu", needs=["a"])
        s.tick()
        s.tick()
        rid = s.instances["a@gpu:0"]["run_id"]
        s.runs[rid] = {"state": "lost", "started": False}   # spec written, runner never came up
        s.launched.clear()
        s.tick()
        self.assertEqual(s.launched, [rid])
        self.assertEqual(s.state(t), "preparing")

    def test_bad_task_does_not_stall_queue(self):
        s = Sim(CPU, Q)
        bad = s.add(resources={"cpu": 1}, gates=["nosuch:1"])
        good = s.add(resources={"cpu": 1})
        s.tick()
        self.assertTrue(s.t(bad)["wait_reason"].startswith("error"))
        self.assertEqual(s.state(good), "running")

    def test_task_and_its_own_services_do_not_overlap(self):
        res = {"cpu": {"kind": "counted", "capacity": 2}}
        svc = {"s": {"argv": ["srv"], "placement": "own", "resources": {"cpu": 1}, "ready": {"tcp": True}},
               "u": {"argv": ["srv"], "placement": "own", "resources": {"cpu": 1}, "ready": {"tcp": True}}}
        s = Sim(res, {"q": {}}, services=svc)
        a = s.add(resources={"cpu": 2}, needs=["s"])
        b = s.add(resources={}, needs=["s", "u"])
        s.tick()
        self.assertEqual(s.state(a), "pending")
        self.assertIn("service s: cpu: 0 free, need 1", s.t(a)["wait_reason"])
        self.assertEqual(s.state(b), "preparing")                       # s + u = 2
        self.assertEqual(sorted(s.instances), ["s", "u"])

    def test_reused_own_instance_not_evicted_same_tick(self):
        res = {"gpu": {"kind": "indexed", "units": ["0"]}, "cpu": {"kind": "counted", "capacity": 4}}
        svc = {"s": {"argv": ["srv"], "placement": "own", "resources": {"gpu": 1}, "ready": {"tcp": True}}}
        s = Sim(res, Q, services=svc, units={"gpu": ["0"]})
        x = s.add(resources={"cpu": 1}, needs=["s"])
        s.tick()
        s.tick()
        s.ready["s"] = True
        s.tick()
        s.finish(s.t(x)["run_id"])
        s.tick()
        self.assertEqual(s.instances["s"]["state"], "ready")      # idle now
        a = s.add(resources={"cpu": 1}, needs=["s"])
        b = s.add(resources={"gpu": 1, "cpu": 1})
        s.tick()
        self.assertEqual(s.state(a), "running")
        self.assertEqual(s.state(b), "pending")
        self.assertEqual(s.instances["s"]["state"], "ready")


if __name__ == "__main__":
    unittest.main()
