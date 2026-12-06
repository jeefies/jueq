"""Command line. Only writes new task files and intents; never signals or spawns tasks (I2)."""
from __future__ import annotations

import argparse
import os
import sys

from ..config import ConfigError, root_dir
from .admin import cmd_config, cmd_intent, cmd_worker
from .common import default_name

__all__ = ["main", "build_parser", "default_name"]
from .submit import cmd_add, cmd_retry, cmd_wait
from .views import cmd_events, cmd_log, cmd_ls_entry, cmd_prune, cmd_res, cmd_show, cmd_svc


def build_parser():
    p = argparse.ArgumentParser(prog="jueq", description="single-machine task queue")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("add", help="submit a command")
    s.add_argument("-q", "--queue")
    s.add_argument("--res", action="append", metavar="NAME=N")
    s.add_argument("--needs", action="append", metavar="REF[,REF]")
    s.add_argument("--gate", action="append")
    s.add_argument("--after", action="append")
    s.add_argument("--after-any", dest="after_any", action="append")
    s.add_argument("--priority", type=int, default=0)
    s.add_argument("--timeout")
    s.add_argument("--retries", type=int, default=0)
    s.add_argument("--on-end", dest="on_end", action="append", metavar="SHELL")
    s.add_argument("--env", action="append", metavar="K=V")
    s.add_argument("--clean-env", action="store_true")
    s.add_argument("--cwd")
    s.add_argument("--name")
    s.add_argument("--note")
    s.add_argument("--hold", action="store_true")
    s.add_argument("--wait", action="store_true", help="block until finished; exit 0 only if done")
    s.add_argument("--follow", "-f", action="store_true", help="like --wait, streaming the log")
    s.add_argument("argv", nargs=argparse.REMAINDER)
    s.set_defaults(fn=cmd_add)

    s = sub.add_parser("ls", help="list tasks")
    s.add_argument("--all", action="store_true")
    s.add_argument("-q", "--queue")
    s.add_argument("--json", action="store_true")
    s.add_argument("-w", "--watch", action="store_true", help="refresh every --interval seconds")
    s.add_argument("--interval", type=float, default=2.0)
    s.set_defaults(fn=cmd_ls_entry)

    s = sub.add_parser("show")
    s.add_argument("task")
    s.add_argument("--env", action="store_true")
    s.set_defaults(fn=cmd_show)

    s = sub.add_parser("log")
    s.add_argument("task")
    s.add_argument("-f", "--follow", action="store_true")
    s.add_argument("-n", "--lines", type=int, default=50)
    s.add_argument("--run", type=int, help="1-based run index (default: latest)")
    s.set_defaults(fn=cmd_log)

    for verb in ("hold", "release", "rm", "kill"):
        s = sub.add_parser(verb)
        s.add_argument("task")
        if verb == "kill":
            s.add_argument("--no-wait", action="store_true")
        s.set_defaults(fn=cmd_intent, verb=verb, no_wait=False)
    s = sub.add_parser("mv")
    s.add_argument("task")
    s.add_argument("pos", type=int)
    s.set_defaults(fn=cmd_intent, verb="mv", no_wait=False)
    s = sub.add_parser("prio")
    s.add_argument("task")
    s.add_argument("priority", type=int)
    s.set_defaults(fn=cmd_intent, verb="prio", no_wait=False)
    for verb in ("pause", "resume"):
        s = sub.add_parser(verb)
        s.add_argument("queue", nargs="?")
        if verb == "pause":
            s.add_argument("--now", action="store_true")
        s.set_defaults(fn=cmd_intent, verb=verb)

    s = sub.add_parser("wait", help="block until tasks finish; exit 0 only if all are done")
    s.add_argument("tasks", nargs="+")
    s.add_argument("--timeout")
    s.add_argument("--interval", type=float, default=1.0)
    s.set_defaults(fn=cmd_wait)

    s = sub.add_parser("prune", help="archive finished tasks (records -> archive/, logs kept)")
    s.add_argument("--older-than", default="30d")
    s.add_argument("--dry-run", action="store_true")
    s.set_defaults(fn=cmd_prune)

    s = sub.add_parser("retry")
    s.add_argument("task")
    s.set_defaults(fn=cmd_retry)
    sub.add_parser("res").set_defaults(fn=cmd_res)
    s = sub.add_parser("svc", help="list service instances; `svc stop [KEY]` stops idle ones")
    s.add_argument("action", nargs="?", choices=["ls", "stop"], default="ls")
    s.add_argument("key", nargs="?")
    s.set_defaults(fn=cmd_svc)
    s = sub.add_parser("events")
    s.add_argument("-n", "--lines", type=int, default=30)
    s.set_defaults(fn=cmd_events)
    s = sub.add_parser("worker")
    s.add_argument("action", choices=["start", "stop", "restart", "status", "ensure", "run"])
    s.set_defaults(fn=cmd_worker)
    sub.add_parser("config").set_defaults(fn=cmd_config)
    return p


def main(argv=None):
    a = build_parser().parse_args(argv)
    if getattr(a, "argv", None) and a.argv[0] == "--":
        a.argv = a.argv[1:]
    try:
        a.fn(a)
    except ConfigError as e:
        sys.exit(f"jueq: invalid config ({os.path.join(root_dir(), 'config.json')}):\n{e}")
