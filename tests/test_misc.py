"""Config examples, CLI helpers, store archive/permissions. Any OS except where noted."""
import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import unittest
from unittest import mock

from jueq.cli import default_name, main as cli_main
from jueq.config import load_config
from jueq.services import Catalog
from jueq.store import Store

EXAMPLES = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "examples")


class Examples(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jueq-ex-")
        sys.path.insert(0, EXAMPLES)
        self.addCleanup(sys.path.remove, EXAMPLES)
        self.addCleanup(shutil.rmtree, self.root, True)

    def load(self, name):
        with open(os.path.join(EXAMPLES, name), encoding="utf-8") as f:
            cfg = json.load(f)
        return cfg

    def test_all_examples_normalize(self):
        for name in ("single_gpu_eval.json", "multi_gpu_sweep.json", "cpu_license.json"):
            with self.subTest(name=name):
                cfg = self.load(name)
                prof = os.path.join(self.root, "profiles")
                os.makedirs(prof, exist_ok=True)
                for svc in cfg.get("services", {}).values():
                    if "provider" in svc:
                        svc["args"]["dir"] = prof
                n = load_config(self.root, override=cfg)
                self.assertTrue(n["queues"])
                Catalog(n)                       # providers import and construct

    def test_profile_catalog(self):
        prof = os.path.join(self.root, "profiles")
        os.makedirs(prof)
        with open(os.path.join(prof, "qwen-7b.json"), "w") as f:
            json.dump({"path": "/models/qwen-7b", "port": 8014}, f)
        cfg = self.load("single_gpu_eval.json")
        cfg["services"]["llm"]["args"]["dir"] = prof
        cat = Catalog(load_config(self.root, override=cfg))
        self.assertEqual(cat.refs(), ["llm/qwen-7b"])
        spec = cat.spec("llm/qwen-7b")
        self.assertEqual((spec["port"], spec["placement"]), (8014, "with_consumer"))
        self.assertIn("/models/qwen-7b", spec["argv"])


class NvidiaAutoconf(unittest.TestCase):
    def test_gpu_first_with_a_core_per_gpu(self):
        from jueq.config import normalize
        from jueq.plugins import nvidia
        sensor = nvidia.NvidiaSensor(cpu_per_gpu=2, runner=lambda args: [["0"], ["1"]])
        with mock.patch.object(nvidia.shutil, "which", return_value="/usr/bin/nvidia-smi"):
            frag = sensor.autoconf()
        gpu = frag["resources"]["gpu"]
        self.assertTrue(gpu["first"])
        self.assertEqual(gpu["carve"], {"cpu": 2})
        cfg = load_config(tempfile.mkdtemp(), override={
            "resources": {"cpu": {"kind": "counted", "capacity": 8}, **frag["resources"]},
            "queues": frag["queues"]})
        self.assertEqual(normalize(cfg)["resources"]["gpu"]["carve"], {"cpu": 2})


class FakeSensor:
    def __init__(self, idle_for="10m"):
        self.idle_for = idle_for

    def autoconf(self):
        return {"resources": {"gpu": {"kind": "indexed", "units": ["0", "1"], "env": "CUDA_VISIBLE_DEVICES",
                                      "idle": {"sensor": "fake", "for": self.idle_for},
                                      "first": True, "carve": {"cpu": 1}}},
                "queues": {"gpu": {"barrier": True, "defaults": {"resources": {"gpu": 1}}}}}


class LayeredConfig(unittest.TestCase):
    """Inferred config + config.json as a JSON Merge Patch (issue #1)."""

    def load(self, user, gpu=True):
        root = tempfile.mkdtemp(prefix="jueq-cfg-")
        self.addCleanup(shutil.rmtree, root, True)
        with open(os.path.join(root, "config.json"), "w", encoding="utf-8") as f:
            json.dump(user, f)
        sensors = {"fake": FakeSensor} if gpu else {}
        with mock.patch.dict("jueq.config.BUILTIN_SENSORS", sensors, clear=True):
            return load_config(root)

    def test_merge_patch(self):
        from jueq.config import merge_patch
        base = {"a": {"b": 1, "c": [1, 2]}, "d": 1}
        self.assertEqual(merge_patch(base, {"a": {"b": None, "c": [3]}, "e": {"f": None}}),
                         {"a": {"c": [3]}, "d": 1, "e": {}})
        self.assertEqual(base, {"a": {"b": 1, "c": [1, 2]}, "d": 1})        # not mutated

    def test_issue_1_only_a_gpu_resource(self):
        cfg = self.load({"resources": {"gpu": {"kind": "indexed", "units": "auto:nvidia",
                                               "env": "CUDA_VISIBLE_DEVICES",
                                               "idle": {"sensor": "nvidia", "for": "0s"}}}}, gpu=False)
        self.assertEqual(cfg["resources"]["cpu"]["kind"], "counted")         # still inferred
        self.assertEqual(cfg["queues"]["default"]["defaults"]["resources"], {"cpu": 1})
        self.assertEqual(cfg["resources"]["gpu"]["idle"]["for_s"], 0)

    def test_patch_only_what_changes(self):
        cfg = self.load({"resources": {"gpu": {"idle": {"for": "0s"}}, "cpu": {"capacity": 3}}})
        gpu = cfg["resources"]["gpu"]
        self.assertEqual((gpu["idle"]["for_s"], gpu["units"], gpu["carve"]), (0, ["0", "1"], {"cpu": 1}))
        self.assertEqual(cfg["resources"]["cpu"]["capacity"], 3)
        self.assertEqual(sorted(cfg["queues"]), ["default", "gpu"])
        self.assertEqual(cfg["origin"]["resources.gpu"], "autoconf:fake + config.json")
        self.assertEqual(cfg["origin"]["queues.gpu"], "autoconf:fake")

    def test_sensor_options_shape_what_is_inferred(self):
        cfg = self.load({"sensors": {"fake": {"idle_for": "2m"}}})
        self.assertEqual(cfg["resources"]["gpu"]["idle"]["for_s"], 120)

    def test_null_deletes(self):
        cfg = self.load({"queues": {"gpu": None}, "resources": {"gpu": {"idle": None, "carve": None}}})
        self.assertNotIn("gpu", cfg["queues"])
        self.assertIsNone(cfg["resources"]["gpu"].get("idle"))
        self.assertEqual(cfg["resources"]["gpu"]["carve"], {})
        self.assertEqual(self.load({"tick_s": None})["tick_s"], 30)       # top-level null -> default

    def test_patching_something_not_inferred_here(self):
        with self.assertRaisesRegex(ValueError, r"resources\.gpu \(config\.json\): missing 'kind'\n"
                                                r"  -> nothing named 'gpu' is inferred on this machine"):
            self.load({"resources": {"gpu": {"idle": {"for": "0s"}}}}, gpu=False)

    def test_removing_what_an_inferred_queue_needs(self):
        with self.assertRaisesRegex(ValueError, r"queues\.default \(zero-config\): requests unknown "
                                                r"resource 'cpu'\n  -> this queue is inferred: keep "
                                                r"resources\.cpu, or set queues\.default to null"):
            self.load({"resources": {"cpu": None}}, gpu=False)
        with self.assertRaisesRegex(ValueError, r"resources\.gpu \(autoconf:fake\): carve 'cpu' is not a "
                                                r"counted resource\n  -> keep resources\.cpu, or set "
                                                r"resources\.gpu\.carve to null"):
            self.load({"resources": {"cpu": None}, "queues": {"default": None}})
        cfg = self.load({"resources": {"cpu": None, "gpu": {"carve": None}},
                         "queues": {"default": None}})
        self.assertEqual(sorted(cfg["resources"]), ["gpu"])

    def test_autoconf_off_and_by_name(self):
        with self.assertRaisesRegex(ValueError, "autoconf is off"):
            self.load({"autoconf": False, "resources": {"cpu": {"kind": "counted", "capacity": 2}}})
        cfg = self.load({"autoconf": False, "resources": {"cpu": {"kind": "counted", "capacity": 2}},
                         "queues": {"q": {}}})
        self.assertEqual((sorted(cfg["resources"]), sorted(cfg["queues"])), (["cpu"], ["q"]))
        cfg = self.load({"autoconf": []})
        self.assertEqual((sorted(cfg["resources"]), sorted(cfg["queues"])), (["cpu"], ["default"]))
        self.assertIn("gpu", self.load({"autoconf": ["fake"]})["resources"])


class CliHelpers(unittest.TestCase):
    def test_default_name(self):
        cases = {("python", "train.py", "--lr", "1"): "train", ("sh", "-c", "echo hi"): "sh",
                 ("./run.sh",): "run", ("python", "-m", "http.server"): "python",
                 ("bash", "scripts/x.sh"): "x"}
        for argv, want in cases.items():
            self.assertEqual(default_name(list(argv)), want)


class StoreArchive(unittest.TestCase):
    def setUp(self):
        self.root = os.path.join(tempfile.mkdtemp(prefix="jueq-st-"), "q")
        self.addCleanup(shutil.rmtree, os.path.dirname(self.root), True)
        os.environ["JUEQ_ROOT"] = self.root
        self.addCleanup(os.environ.pop, "JUEQ_ROOT", None)

    def run_cli(self, *args):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            cli_main(list(args))
        return out.getvalue()

    @unittest.skipUnless(sys.platform.startswith("linux"), "POSIX permissions")
    def test_root_is_private(self):
        Store(self.root)
        self.assertEqual(os.stat(self.root).st_mode & 0o777, 0o700)

    def test_prune_archives_finished_tasks(self):
        tid = self.run_cli("add", "--", "true").split()[0]
        st = Store(self.root)
        t = st.find_task(tid)
        t["state"] = "done"
        t["history"].append({"time": "2020-01-01T00:00:00+00:00", "from": "running", "to": "done",
                             "why": "test"})
        st.save_task(t)
        out = self.run_cli("prune", "--older-than", "1d")
        self.assertIn("archived " + tid, out)
        self.assertIsNone(st.find_task(tid))
        self.assertIn(f'"id": "{tid}"', self.run_cli("show", tid))


if __name__ == "__main__":
    unittest.main()


class Packaging(unittest.TestCase):
    ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    def test_every_relative_import_resolves(self):
        """Including imports inside functions, which only fail when that code path runs."""
        import ast
        import importlib
        import pathlib
        pkg_dir = pathlib.Path(self.ROOT, "jueq")
        for f in pkg_dir.rglob("*.py"):
            rel = f.relative_to(self.ROOT).with_suffix("").parts
            pkg = ".".join(rel[:-1])
            for n in ast.walk(ast.parse(f.read_text(encoding="utf-8"))):
                if not (isinstance(n, ast.ImportFrom) and n.level):
                    continue
                base = pkg.rsplit(".", n.level - 1)[0] if n.level > 1 else pkg
                mod = base + ("." + n.module if n.module else "")
                with self.subTest(file=str(f), module=mod):
                    m = importlib.import_module(mod)
                    for a in n.names:
                        if not hasattr(m, a.name):
                            importlib.import_module(mod + "." + a.name)

    def test_text_files_have_no_bom(self):
        """A BOM in pyproject.toml makes `pip install` fail."""
        for dirpath, dirs, files in os.walk(self.ROOT):
            dirs[:] = [d for d in dirs if not d.startswith(".") or d == ".github"]
            for fn in files:
                if fn.endswith((".py", ".toml", ".yml", ".json", ".md")):
                    with open(os.path.join(dirpath, fn), "rb") as fh:
                        self.assertNotEqual(fh.read(3), b"\xef\xbb\xbf", os.path.join(dirpath, fn))


class EventLog(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jueq-ev-")
        self.addCleanup(shutil.rmtree, self.root, True)
        self.st = Store(self.root)
        self.st.EVENTS_MAX_BYTES = 4000

    def test_rotation_and_tail_across_generations(self):
        for i in range(300):
            self.st.event("x", i=i, pad="p" * 30)
        self.assertTrue(os.path.exists(os.path.join(self.root, "events.1.jsonl")))
        self.assertLessEqual(os.path.getsize(os.path.join(self.root, "events.jsonl")), 4000 + 200)
        with open(os.path.join(self.root, "events.jsonl")) as f:
            current = sum(1 for _ in f)
        n = current + 10                                   # must reach into events.1.jsonl
        last = [e["i"] for e in self.st.read_events(n)]
        self.assertEqual(last, list(range(300 - n, 300)))  # in order, nothing skipped at the seam

    def test_tail_skips_partial_and_small_blocks(self):
        from jueq.store import _tail_lines
        p = os.path.join(self.root, "f")
        with open(p, "w") as f:
            f.write("".join(f"line{i}\n" for i in range(1000)) + '{"partial')
        self.assertEqual(_tail_lines(p, 3, block=7), ["line998", "line999", '{"partial'])
        self.assertEqual(len(_tail_lines(p, 5000, block=50)), 1001)
        self.assertEqual(self.st.read_events(5), [])       # missing file

    def test_store_attributes_used_by_the_code_exist(self):
        """Catches methods lost or misplaced in Store on any OS (most callers run only on Linux)."""
        import pathlib
        import re
        used = set()
        for f in pathlib.Path(Packaging.ROOT, "jueq").rglob("*.py"):
            used |= set(re.findall(r"\b(?:store|st|self\.store)\.([a-zA-Z_]\w*)", f.read_text(encoding="utf-8")))
        missing = sorted(a for a in used if not hasattr(Store, a) and not a.startswith("st_") and a != "root")
        self.assertEqual(missing, [])
