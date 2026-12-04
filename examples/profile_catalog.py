"""Example service-catalog plugin: one model server per JSON profile in a directory.

profiles/<model>.json  ->  {"path": "/models/qwen-7b", "port": 8014}   (port optional: auto)

Config:
  "services": {"llm": {"provider": "profile_catalog:ProfileCatalog",
                       "args": {"dir": "/proj/profiles", "server": "/proj/server.py"}}}
Tasks then use `--needs llm/<model>`; they get JUEQ_SVC_LLM_<MODEL>_URL.
"""
import json
import os
import sys


class ProfileCatalog:
    def __init__(self, dir, server, python=None, startup_timeout_s=900, keep_warm_s=600):
        self.dir, self.server = dir, server
        self.python = python or sys.executable
        self.startup, self.keep_warm = startup_timeout_s, keep_warm_s

    def refs(self):
        return sorted(f[:-5] for f in os.listdir(self.dir) if f.endswith(".json"))

    def spec(self, key):
        with open(os.path.join(self.dir, key + ".json"), encoding="utf-8") as f:
            prof = json.load(f)
        return {
            "argv": [self.python, self.server, prof["path"], "--port", "{port}", "--log", "{log}"],
            "cwd": os.path.dirname(os.path.abspath(self.server)),
            "port": prof.get("port", "auto"),
            "ready": {"http": "/health"},
            "placement": "with_consumer",          # shares the consuming task's GPU
            "startup_timeout_s": self.startup,
            "keep_warm_s": self.keep_warm,
            "info": {"model_path": prof["path"]},  # recorded in the task's run for auditing
        }
