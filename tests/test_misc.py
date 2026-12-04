"""Config examples, CLI helpers, store archive/permissions. Any OS except where noted."""
import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import unittest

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
