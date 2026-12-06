# jueq

A lightweight task queue for a single machine. Pure Python standard library; Linux.

- **Resources**: counted (`cpu: 8`, `license: 2`) and indexed (`gpu: 0,1`). Allocations are injected
  into the task environment (`CUDA_VISIBLE_DEVICES`, `JUEQ_ALLOC_*`).
- **Courtesy to other users**: an indexed resource can require its units to be idle *from other people's
  processes* for a while (`idle: 10m`) before anything is started on them. jueq never touches processes
  it did not start.
- **Long-running services**: declare an inference server, database, … once; tasks say `--needs web`.
  jueq starts it on the task's GPU, reuses it for the next task that needs it, evicts it when the
  GPU is needed for something else, and stops it after `keep_warm_s` of idleness.
- **Survives crashes**: every task and service runs under a small supervisor (`runner`) that holds a
  file lock and writes the exit status. The worker can be `kill -9`ed or restarted at any time; it
  reconciles from disk on the next tick.
- **Transparent**: all state is human-readable JSON under `~/.jueq` (override with `JUEQ_ROOT`).
  Task files keep the submitter's full environment so jobs run exactly as submitted; the directory is
  created owner-only (0700) because that environment may contain tokens.

Ready-made configs: [examples/](examples/) — one shared GPU with a model server per task,
a multi-GPU sweep with starvation protection, and a CPU/license setup; plus a sample service-catalog
plugin.

Usage guide: [USAGE.md](USAGE.md) (Chinese) — every command, option, config key and plugin interface.
Design: [docs/design.md](docs/design.md) (Chinese).

## Quick start

```sh
pip install -e .            # or: python -m jueq ...
jueq worker start
jueq add -- python train.py --lr 3e-4
jueq add -q gpu --retries 1 --timeout 6h -- python eval.py      # gpu queue exists if nvidia-smi works
jueq ls                      # or `jueq ls -w` to watch; pending tasks show their position (#1, #2, ...)
jueq log 0002 -f
jueq kill 0002
jueq add -q gpu --follow -- python quick_check.py   # queue it, stream its output, exit with its result
```

Zero configuration gives a `default` queue limited by CPU count and, when `nvidia-smi` is available,
a `gpu` resource (one task per GPU, external-idle for 10 minutes) and a `gpu` queue. GPU tasks are
admitted first and each free GPU keeps one CPU core for its next task (see USAGE §8.1).

## Commands

| | |
|---|---|
| `jueq add [-q Q] [--res gpu=2] [--needs svc] [--gate G] [--after ID] [--priority P] [--timeout 6h] [--retries K] [--on-end SHELL] [--wait\|--follow] -- CMD...` | submit (`--wait`/`--follow` block until finished; task output on stdout, jueq messages on stderr) |
| `jueq ls [--all] [--json] [-w]`, `jueq show T`, `jueq log T [-f]` | inspect |
| `jueq mv T POS`, `jueq prio T P`, `jueq hold T`, `jueq release T` | reorder / hold |
| `jueq rm T`, `jueq kill T`, `jueq retry T` | remove / stop / resubmit |
| `jueq wait T... [--timeout 2h]` | block until finished (or `blocked` by a failed dependency); exit 0 only if all are `done` (1 otherwise, 2 on timeout) |
| `jueq pause [Q] [--now]`, `jueq resume [Q]` | pause queues (`--now` also stops running tasks and requeues them at the front) |
| `jueq res`, `jueq svc`, `jueq events [-n N]` | resources, service instances, decision log (`events.jsonl`, rotated at 8 MB to `events.1.jsonl`) |
| `jueq svc stop [KEY]` | stop idle service instances now (instances in use are left alone) |
| `jueq prune [--older-than 30d] [--dry-run]` | move old finished task records to `archive/` (logs kept; `show` still finds them) |
| `jueq worker start\|stop\|restart\|status\|ensure\|run` | worker lifecycle (`stop`/`restart` leave running tasks alone; `ensure` is cron-friendly) |
| `jueq config` | effective configuration and sensor status |

Gates: `disk_free:<GB>[:<path>]`, `file:<path>`, `time:<HH:MM>`, `cmd:<shell>`.

## Configuration (`~/.jueq/config.json`)

The file is a JSON Merge Patch (RFC 7386) over the zero-config result: write only what changes,
`null` deletes (`{"sensors": {"nvidia": {"idle_for": "0s"}}}` just shortens the GPU idle wait;
`{"queues": {"gpu": null}}` drops the inferred `gpu` queue; `"autoconf": false` infers nothing).
`jueq config` shows the merged result and where each resource/queue came from. A full example:

```json
{
  "resources": {
    "gpu": {"kind": "indexed", "units": "auto:nvidia", "env": "CUDA_VISIBLE_DEVICES",
            "env_extra": {"CUDA_DEVICE_ORDER": "PCI_BUS_ID"},
            "idle": {"sensor": "nvidia", "for": "10m"}},
    "cpu": {"kind": "counted", "capacity": 8}
  },
  "queues": {
    "gpu":     {"barrier": true, "defaults": {"resources": {"gpu": 1}}},
    "eval":    {"priority": 10, "reserve": true, "defaults": {"resources": {"gpu": 2}}},
    "default": {"max_running": 4, "defaults": {"resources": {"cpu": 1}}}
  },
  "services": {
    "llm": {"argv": ["python", "server.py", "--port", "{port}"], "port": "auto",
            "ready": {"http": "/health"}, "placement": "with_consumer", "keep_warm_s": 600}
  }
}
```

- `barrier`: tasks in the queue start strictly in order.
- `reserve`: a task that cannot get its resources keeps later tasks (from any queue) from taking them,
  so big requests are not starved by small ones.
- `placement: with_consumer` runs the service on the consuming task's GPU; `own` gives it its own
  `resources`. Tasks get `JUEQ_SVC_<NAME>_PORT` / `_URL`.
- Plugins: `"plugins": ["mymodule"]` where the module defines `JUEQ_SENSORS` / `JUEQ_GATES`;
  service catalogs via `{"provider": "mymodule:Catalog", "args": {...}}` (refs look like `llm/7b`).

## Keeping the worker alive

The worker is crash-only: killing it never affects running tasks, and a new worker reconciles from disk.
To bring it back automatically after a reboot or crash, add a cron entry:

```
* * * * * JUEQ_ROOT=$HOME/.jueq /path/to/python -m jueq worker ensure >/dev/null 2>&1
```

## Tests

```sh
python -m unittest tests.test_sched tests.test_misc   # pure scheduler tests etc., any OS
python -m unittest tests.test_linux      # real processes, Linux only, CPU only
python -m unittest tests.test_crash      # crash injection at every write / side effect (~2 min)
python -m tests.bench 2000 500           # tick cost with 2000 finished + 500 waiting tasks
```

## License

MIT
