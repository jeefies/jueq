# jueq 使用手册

jueq 是单机任务队列：把命令排进队列，按资源（CPU 份额、GPU、许可证……）依次运行；GPU 可以要求“别人空闲一段时间后才用”；推理服务等长驻进程可以随任务自动启停、复用。
状态全部是 `~/.jueq` 下的 JSON 文件，worker 随时可以被杀掉重启，运行中的任务不受影响。

本手册讲怎么用；为什么这样设计见 [docs/design.md](docs/design.md)。

- [1. 安装与启动](#1-安装与启动)
- [2. 五分钟上手](#2-五分钟上手)
- [3. 基本概念](#3-基本概念)
- [4. 提交任务：`jueq add`](#4-提交任务jueq-add)
- [5. 查看](#5-查看)
- [6. 管理任务与队列](#6-管理任务与队列)
- [7. 配置文件](#7-配置文件)
- [8. GPU 共享与礼让](#8-gpu-共享与礼让)
- [9. 服务](#9-服务)
- [10. 门（gate）](#10-门gate)
- [11. 依赖、重试与结束 hook](#11-依赖重试与结束-hook)
- [12. 在脚本和 agent 里使用](#12-在脚本和-agent-里使用)
- [13. 运维](#13-运维)
- [14. 插件](#14-插件)
- [15. 常见问题](#15-常见问题)

---

## 1. 安装与启动

要求：Linux，Python ≥ 3.10，只用标准库。

```sh
git clone https://github.com/jeefies/jueq && cd jueq
pip install -e .                 # 得到 `jueq` 命令
# 不想安装也可以：PYTHONPATH=/path/to/jueq python -m jueq ...

jueq worker start                # 后台启动 worker（调度进程），日志在 ~/.jueq/worker.log
jueq config                      # 查看生效的配置和传感器状态
```

数据目录默认 `~/.jueq`，用环境变量 `JUEQ_ROOT` 改。不同的 `JUEQ_ROOT` 是完全独立的队列，各自需要一个 worker。

## 2. 五分钟上手

```sh
jueq add -- python train.py --lr 3e-4          # 进默认队列（按 CPU 份额并发）
jueq add -q gpu -- python eval.py              # 进 gpu 队列：独占一张 GPU，严格按顺序
jueq ls                                        # 看队列；等待中的任务会写明在等什么
jueq log 0002 -f                               # 跟踪 2 号任务的输出
jueq kill 0002                                 # 停掉它
jueq add -q gpu --follow -- python check.py    # 排队、实时输出、以任务结果作为退出码
```

`jueq ls` 的输出大致是：

```
worker: running
ID                           QUEUE    STATE        ELAPSED  INFO
0003_eval                    gpu      running      0:12:04  gpu=0
0004_eval                    gpu      pending            -  #1 behind 0003_eval (barrier)
0005_train                   default  pending            -  #1 gpu: need 1, 0 usable (0 busy: pid 41213)
```

INFO 一栏是每个任务**当前**卡在哪里（资源不够、在等依赖、门没打开、队列暂停……），排查“为什么不跑”先看这里。

## 3. 基本概念

| 概念 | 含义 |
|---|---|
| **任务**（task） | 一条命令及其环境、工作目录、资源需求。ID 形如 `0007_eval`（序号_名字）。 |
| **队列**（queue） | 任务的分组：优先级、默认资源、是否严格按顺序、最大并发。 |
| **资源**（resource） | `counted`：有总量的计数资源（`cpu: 8`、`license: 2`）；`indexed`：有编号的设备（`gpu: 0,1`），分配到的编号注入环境变量。 |
| **服务**（service） | 任务依赖的长驻进程（推理服务器、数据库……），由 jueq 启动、复用、回收。 |
| **门**（gate） | 额外的启动条件：磁盘空间、文件存在、时间、任意命令。 |
| **worker** | 唯一的调度进程。每拍（默认 30 秒，有变化时 2 秒，CLI 提交后立即）观察 → 决策 → 执行。 |

引用任务时，下面三种写法都可以：完整 ID `0007_eval`、序号 `7`、名字 `eval`（同名取最新的）。

**任务状态**

```
pending ──▶ preparing ──▶ running ──▶ done
   │  ▲      (等服务就绪)        ├──▶ failed / timeout   （可按 --retries 自动重试，回到 pending）
   ▼  │                          ├──▶ killed
  held                           └──▶ lost               （进程消失且没有退出记录，见 lost_policy）
blocked（依赖失败）     removed（排队中被 rm）
```

终态：`done failed timeout killed lost removed`。`blocked` 不是终态，但不会自己推进（见 §11）。

## 4. 提交任务：`jueq add`

```
jueq add [选项] -- 命令 参数...
```

`--` 之后的所有内容原样作为命令（不经过 shell；需要管道等请写 `sh -c '...'`）。

| 选项 | 说明 |
|---|---|
| `-q, --queue Q` | 队列，默认 `default_queue`（零配置下是 `default`） |
| `--res NAME=N` | 资源需求，可重复；覆盖队列默认值，`N=0` 表示去掉该项。`--res gpu=2` |
| `--needs REF[,REF]` | 依赖的服务，可重复，见 §9 |
| `--gate SPEC` | 启动门，可重复，见 §10 |
| `--after T[,T]` | 依赖：这些任务全部 `done` 后才启动；任一失败 → 本任务 `blocked` |
| `--after-any T[,T]` | 依赖：这些任务全部**结束**（无论成败）后启动 |
| `--priority P` | 队列内优先级，整数，越大越先，默认 0 |
| `--timeout D` | 运行时长上限（`90`、`10m`、`6h`、`1.5d`），超时先 TERM 再 KILL，状态 `timeout` |
| `--retries K` | 失败（非 0 退出、信号、超时）后自动重试 K 次 |
| `--on-end SHELL` | 任务结束时执行的 shell 命令，可重复，见 §11 |
| `--env K=V` | 追加/覆盖环境变量，可重复 |
| `--clean-env` | 不捕获当前环境，只用 `--env` 给的变量 |
| `--cwd DIR` | 工作目录，默认当前目录 |
| `--name NAME` | 任务名，默认从命令推断（`python train.py` → `train`）。同名的未结束任务只能有一个 |
| `--note TEXT` | 备注，`show` 里可见 |
| `--hold` | 提交为 `held`，`jueq release` 后才排队 |
| `--wait` | 阻塞到任务结束，退出码 0 表示 `done` |
| `-f, --follow` | 同 `--wait`，并实时输出任务日志 |

提交时会打印 `0007_eval  queue=gpu  ahead=2`，`ahead` 是排在它前面的任务数。

**任务的运行环境**

- **环境变量**：`add` 时捕获你当前 shell 的**全部**环境（conda 环境、`PATH`、token……），任务恰好在这个环境里运行，与 worker 的环境无关。因此要在激活了正确 conda 环境的 shell 里提交。
- **输出**：stdout 和 stderr 合并写入 `~/.jueq/logs/<run_id>.log`；stdin 是 `/dev/null`。
- **进程组**：任务在独立的进程组里运行，停止时整组收到信号。

jueq 额外注入的变量：

| 变量 | 内容 |
|---|---|
| `CUDA_VISIBLE_DEVICES`（或资源配置的 `env`） | 分配到的设备编号，如 `0` 或 `1,3` |
| `CUDA_DEVICE_ORDER=PCI_BUS_ID` 等 | 资源配置的 `env_extra` |
| `JUEQ_ALLOC_<资源>` | 分给**本任务**的资源：`JUEQ_ALLOC_GPU=0`、`JUEQ_ALLOC_CPU=4`。没申请的资源没有这个变量；可用来设线程数，如 `torch.set_num_threads(int(os.environ["JUEQ_ALLOC_CPU"]))` |
| `JUEQ_TASK_ID` / `JUEQ_RUN_ID` | 任务 ID / 本次运行 ID（`0007_eval.2` 表示第 2 次启动） |
| `JUEQ_SVC_<服务>_PORT` / `_URL` | 依赖服务的端口和 `http://127.0.0.1:<port>` |

服务名转换为变量名时，非字母数字字符变成 `_` 并大写：`llm/qwen-7b` → `JUEQ_SVC_LLM_QWEN_7B_URL`。

## 5. 查看

| 命令 | 说明 |
|---|---|
| `jueq ls` | 未结束的任务 + 24 小时内结束的任务。`--all` 全部；`-q Q` 只看一个队列；`--json` 机器可读；`-w` 每 2 秒刷新（`--interval` 调整） |
| `jueq show T` | 任务完整记录（JSON）：每次运行的起止、退出码、分配、使用的服务、状态历史。环境变量默认隐藏，`--env` 显示 |
| `jueq log T` | 最近一次运行的最后 50 行（`-n` 调整）；`-f` 跟踪到运行结束；`--run K` 看第 K 次运行 |
| `jueq res` | 每个资源的总量/设备、礼让规则、当前被谁占用 |
| `jueq svc` | 服务实例：状态、端口、使用者、空闲时长 |
| `jueq events` | 调度决策日志（状态迁移、实例启停、检测到外来进程……），`-n` 条数 |
| `jueq worker status` | worker 是否在运行（退出码 0 运行 / 3 未运行） |
| `jueq config` | 生效的完整配置（含零配置推断出的部分）和传感器状态 |

`ls` 里等待中的任务前面的 `#n` 是它在本队列中的位置。

## 6. 管理任务与队列

| 命令 | 作用于 | 效果 |
|---|---|---|
| `jueq kill T` | 运行中/准备中/排队中 | 运行中：TERM，`grace_s`（默认 60 秒）后 KILL，状态 `killed`；命令默认等到停止（`--no-wait` 不等）。排队中：`removed` |
| `jueq rm T` | 排队中（pending/held/blocked） | 移出队列，状态 `removed`；对运行中的任务报错，请用 `kill` |
| `jueq hold T` | pending | 暂扣，不参与调度 |
| `jueq release T` | held / blocked | 重新排队 |
| `jueq mv T POS` | 排队中 | 移到本队列第 POS 位（1 = 最前） |
| `jueq prio T P` | 任意未结束 | 修改优先级 |
| `jueq retry T` | 已结束 | 用相同参数重新提交为新任务（新 ID） |
| `jueq pause [Q]` | 队列（省略 = 全部） | 不再启动新任务，运行中的继续 |
| `jueq pause [Q] --now` | 同上 | 并停止运行中的任务，把它们放回队首（不计重试次数） |
| `jueq resume [Q]` | 队列 | 恢复 |
| `jueq wait T...` | 任务 | 阻塞到全部结束，见 §12 |
| `jueq prune` | 已结束任务 | 归档，见 §13 |

这些命令都是写一个意图文件（`control/`）交给 worker 执行，命令本身从不直接发信号、起进程。worker 没在运行时请求不会丢失：它留在队列里，worker 启动后按提交顺序执行。

## 7. 配置文件

`~/.jueq/config.json`。**不写配置文件也能用**（零配置）：

- `cpu`：计数资源，容量 = CPU 核数；`default` 队列每个任务占 1。
- 如果 `nvidia-smi` 可用：`gpu` 编号资源（自动发现 GPU，要求别人空闲 10 分钟）和 `gpu` 队列（每任务一张卡，严格按顺序）。并且 **GPU 优先**：GPU 任务先于其他任务分配，每张卡给它的下一个任务留 1 核 CPU，见 §8.1。

**配置文件只写要改的部分**：它叠加在零配置推断的结果上（JSON Merge Patch）。对象逐层合并，写 `null` 表示删除，其他值（包括数组）整体替换：

```jsonc
{"sensors": {"nvidia": {"idle_for": "0s"}}}          // 改礼让时间的最简写法（只影响推断出的 gpu）
{"resources": {"gpu": {"idle": {"for": "0s"}}}}      // 同上，直接改资源
{"resources": {"gpu": {"idle": null}}}               // 不礼让
{"resources": {"cpu": {"capacity": 8}}}              // 只让 jueq 用 8 核，其余照常推断
{"queues": {"gpu": null}}                            // 不要推断出的 gpu 队列
{"autoconf": false, "resources": {...}, "queues": {...}}  // 完全不推断，全部自己写
```

`autoconf` 也可以是传感器名列表（如 `["nvidia"]`），只推断核心部分（`cpu`、`default`）和列出的传感器。`jueq config` 显示合并结果，`origin` 字段标明每个资源/队列来自哪里（`zero-config`、`autoconf:nvidia`、`config.json`）。配置有误时命令直接报出条目、来源和改法，例如：

```
jueq: invalid config (~/.jueq/config.json):
queues.default (zero-config): requests unknown resource 'cpu'
  -> this queue is inferred: keep resources.cpu, or set queues.default to null
```

在没有 GPU 的机器上只写 `{"resources": {"gpu": {"idle": ...}}}` 会报 `missing 'kind'`：这里没有可以叠加的推断结果，要写完整定义。

修改配置后执行 `jueq worker restart` 生效（运行中的任务不受影响）。

完整示例见 [examples/](examples/)：单卡共享 + 模型服务、四卡扫参 + 防饿死、纯 CPU + 许可证。

### 7.1 顶层键

| 键 | 默认 | 说明 |
|---|---|---|
| `autoconf` | `true` | 是否叠加零配置推断：`true` / `false` / 传感器名列表，见 §7 |
| `resources` | 零配置 | 资源定义，§7.2 |
| `queues` | 零配置 | 队列定义，§7.3 |
| `default_queue` | `"default"` | `add` 不带 `-q` 时进入的队列 |
| `services` | `{}` | 服务定义，§9 |
| `sensors` | `{}` | 传感器参数，如 `{"nvidia": {"foreign_mem_gb": 2}}`，§8 |
| `plugins` | `[]` | 插件模块名，§14 |
| `allow_pids` | `[]` | 永远不算“别人”的进程 PID |
| `hooks` | `{"on_end": []}` | 所有任务结束时都执行的命令，§11 |
| `tick_s` / `fast_tick_s` | `30` / `2` | worker 节拍；有任务在准备/停止时用快节拍 |
| `grace_s` | `60` | 停止时 TERM 到 KILL 的宽限 |
| `sample_s` | `60` | GPU 使用情况记录间隔（写入 `logs/<run_id>.usage.log`） |
| `release_grace_s` | `60` | 自己的任务刚释放 GPU 后，这段时间内显存/利用率的残留不算别人在用 |
| `keep_warm_s` | `600` | 服务实例空闲多久后回收（可被服务单独覆盖） |
| `startup_timeout_s` | `600` | 服务启动超时（可被服务单独覆盖） |
| `launch_grace_s` | `30` | 启动后多久还没有进程记录才算启动丢失 |
| `port_range` | `[20000, 29999]` | 自动分配端口的范围 |
| `lost_policy` | `"mark"` | 运行中的进程消失且无退出记录时：`mark` 记为 `lost`；`requeue` 重新排队 |

时长可以写数字（秒）或 `"90s" "10m" "6h" "1.5d"`。

### 7.2 资源

```json
"resources": {
  "cpu":     {"kind": "counted", "capacity": 16},
  "license": {"kind": "counted", "capacity": 2},
  "gpu":     {"kind": "indexed", "units": "auto:nvidia",
              "env": "CUDA_VISIBLE_DEVICES", "env_extra": {"CUDA_DEVICE_ORDER": "PCI_BUS_ID"},
              "idle": {"sensor": "nvidia", "for": "10m"},
              "first": true, "carve": {"cpu": 1}}
}
```

| 字段 | 说明 |
|---|---|
| `kind` | `counted`（计数）或 `indexed`（编号设备） |
| `capacity` | counted 的总量 |
| `units` | indexed 的设备列表 `["0","1"]`，或 `"auto:<传感器>"` 自动发现 |
| `env` | 把分配到的编号（逗号分隔）写进这个环境变量 |
| `env_extra` | 分配到该资源时额外设置的环境变量 |
| `idle` | 礼让规则：`sensor` 判断设备是否被别人占用，`for` 要求连续空闲多久，§8 |
| `first` | 申请了该资源的任务先于其他所有任务分配，§8.1 |
| `carve` | 仅 indexed：每个未被占用的单元为它的下一个使用者留出的计数资源，如 `{"cpu": 1}`；拿到该单元的任务至少分到这么多，§8.1 |

资源只是**记账**：jueq 保证同时运行的任务申请量之和不超过容量，但不会限制进程实际用多少 CPU。

### 7.3 队列

```json
"queues": {
  "eval":    {"priority": 10, "reserve": true, "defaults": {"resources": {"gpu": 2}}},
  "gpu":     {"barrier": true, "defaults": {"resources": {"gpu": 1}, "needs": ["llm"]}},
  "default": {"max_running": 4, "defaults": {"resources": {"cpu": 1}, "gates": ["disk_free:20"]}}
}
```

| 字段 | 默认 | 说明 |
|---|---|---|
| `priority` | 0 | 队列间优先级，越大越先 |
| `barrier` | false | 严格按顺序：排在前面的任务没启动，后面的都不启动 |
| `reserve` | false | 排头任务资源不够时，替它**预留**：后来的任务（任何队列）不能抢占它等待的资源，防止大任务被小任务饿死 |
| `max_running` | 无 | 本队列同时运行（含准备中）的任务上限 |
| `defaults` | `{}` | 提交到本队列的任务默认的 `resources`、`needs`、`gates` |

全局调度顺序：是否申请了 `first` 资源（§8.1）→ 队列优先级 → 任务优先级 → 队列内位置（`mv`）→ 提交顺序。零配置下优先级都是 0，即先到先得。依次尝试每个等待中的任务，所需资源**全部**满足才启动（不会先占一部分再等另一部分）。

## 8. GPU 共享与礼让

GPU 资源配置了 `idle` 后，某张卡只有在**连续 `for` 时间内没有别人使用**时才会分给任务。“别人”的判断（内置 `nvidia` 传感器，每拍调用一次 `nvidia-smi`）：

1. 卡上有不属于 jueq 的计算进程（jueq 通过进程组和 `JUEQ_RUN_ID` 环境变量识别自己的进程）；
2. 卡上没有 jueq 的任务，但显存占用 > `foreign_mem_gb` 或利用率 > `idle_util_pct`（能发现容器里看不到 PID 的进程）。

所以：
- 自己的任务前后接续不需要重新等待（第二个任务在第一个结束的同一秒启动）。
- 有人在用 GPU 时任务会一直等待，INFO 显示 `gpu: need 1, 0 usable (0 busy: pid 41213)`；对方结束后再等满 `for`，INFO 显示 `idle 4.1/10 min`。
- 自己的任务运行期间如果有外来进程上卡，记一条 `foreign` 事件（`jueq events` 可见），**不会**杀任何进程——jueq 只碰自己启动的进程。

`nvidia` 传感器参数（写在 `"sensors": {"nvidia": {...}}`）：

| 参数 | 默认 | 说明 |
|---|---|---|
| `foreign_mem_gb` | 1.0 | 无自己任务时，显存超过多少算别人在用 |
| `idle_util_pct` | 5 | 无自己任务时，利用率超过多少算别人在用 |
| `foreign_detect` | `["pids","memory","util"]` | 启用哪些判断 |
| `timeout_s` | 10 | `nvidia-smi` 超时 |
| `idle_for` | `"10m"` | 零配置时生成的 `idle.for` |
| `cpu_per_gpu` | 1 | 零配置时生成的 `carve.cpu`（每张卡留几核），0 表示不留 |

只改礼让时间：`{"sensors": {"nvidia": {"idle_for": "2m"}}}`。不想礼让：`{"resources": {"gpu": {"idle": null}}}`。某些常驻进程（比如你自己的监控）不想算作“别人”：把 PID 写进 `allow_pids`。

> 注意：空闲计时只保存在 worker 内存中，**重启 worker 后重新计时**（偏保守，保证不打扰别人）。

### 8.1 GPU 优先

原则：**让 GPU 一直满载，CPU 任务用剩下的**。零配置下自动开启（`gpu` 资源的 `first` 和 `carve`）：

- **先分 GPU 任务**：申请了 GPU 的任务排在所有不申请 GPU 的任务前面；同类之间按提交顺序。
- **每张卡留 1 核**：每张没被 jueq 任务占用的卡（包括别人正在用、在礼让计时中的卡）留出 1 核 CPU，纯 CPU 任务拿不到。卡一空出来，下一个 GPU 任务总有 CPU 可用，立即开跑。GPU 任务没写 `--res cpu` 时分到 1 核（`JUEQ_ALLOC_CPU=1`）。
- **要更多核就声明**：`jueq add -q gpu --res cpu=8 -- ...`，8 是总数。卡已经可用、只差 CPU 时，空出来的 CPU 先攒给它，后面的纯 CPU 任务不能拿；卡本身还不可用（被占用、礼让计时中）时不攒，CPU 任务照常跑。

自带资源的服务（`placement: "own"`）按同样规则分配：只要 CPU 的服务拿不到给卡留的核；自己占卡的服务至少分到 1 核。空闲保温中的这类服务，它的卡算可驱逐、同样留 1 核，所以保温期间这张卡对应 2 核（服务自己 1 核 + 为驱逐它的下一个任务留 1 核）；下一个任务若是复用它，留的这 1 核就白留到保温结束。

例：8 核 2 卡、两张卡都空闲时，纯 CPU 任务最多用 6 核；`jueq res` 会显示 `admitted first; each unit keeps cpu=1`，等待原因形如 `cpu: 0 free (+2 kept for gpu), need 1`。

和 §7.2 一样，这些都是记账：jueq 不绑核。纯 CPU 任务记 1 核却开满所有线程，留出的核就没有实际效果，所以程序最好按 `JUEQ_ALLOC_CPU` 设置线程数。

不想要：`{"sensors": {"nvidia": {"cpu_per_gpu": 0}}}` 取消留核，`{"resources": {"gpu": {"first": false}}}` 取消优先。

## 9. 服务

服务是任务依赖的长驻进程。在配置里声明一次，任务写 `--needs NAME`：

```json
"services": {
  "llm": {"argv": ["python", "server.py", "--model", "/models/7b", "--port", "{port}"],
          "cwd": "/proj", "env": {"HF_HOME": "/data/hf"},
          "port": "auto", "ready": {"http": "/health"},
          "placement": "with_consumer", "keep_warm_s": "10m", "startup_timeout_s": "15m"}
}
```

```sh
jueq add -q gpu --needs llm -- python eval.py     # eval.py 读 $JUEQ_SVC_LLM_URL
```

**生命周期**：任务被调度时，如有可复用的就绪实例直接用；否则启动新实例，任务处于 `preparing`，等实例就绪（`ready` 探测成功）后任务才启动。任务结束后实例保留 `keep_warm_s`，期间后续任务直接复用；超时无人用则停止。启动失败或超过 `startup_timeout_s`，依赖它的任务以 `service_error` 失败。

| 字段 | 默认 | 说明 |
|---|---|---|
| `argv` | 必填 | 启动命令。占位符：`{port}` 端口、`{log}` 日志路径、`{run_id}` |
| `cwd` / `env` | 无 | 工作目录 / 额外环境变量（也可用占位符）。服务继承 **worker** 的环境，另加 `PORT` 和设备变量 |
| `port` | `"auto"` | `"auto"` 从 `port_range` 分配；整数为固定端口（被外部占用时等待）；`null` 不需要端口 |
| `ready` | `{"tcp": true}` | 就绪探测：`{"http": "/health", "contains": "ok"}`（路径或含 `{port}` 的完整 URL，2xx 且包含 `contains`）；`{"tcp": true}`；`{"cmd": ["curl", "-sf", "localhost:{port}"]}`；`{"log": "正则"}` |
| `placement` | `"with_consumer"` | `with_consumer`：跑在使用它的任务分到的 GPU 上（同卡，`CUDA_VISIBLE_DEVICES` 相同，不额外占资源）；`own`：按 `resources` 单独申请资源 |
| `resources` | `{}` | `own` 时服务自己占用的资源 |
| `keep_warm_s` / `startup_timeout_s` | 全局值 | 见 §7.1 |
| `info` | `{}` | 任意信息，会记录到使用它的每次运行里，便于审计 |

`with_consumer` 的实例按“服务@设备”区分（如 `llm@gpu:0`）。一张卡上已有别的服务的**空闲**实例而新任务需要这张卡时，空闲实例会被停掉让位；正在被使用的实例绝不会被停。调度时优先：复用已就绪实例 > 用空闲的卡 > 让位空闲实例。

**手动管理**：`jueq svc` 查看；`jueq svc stop` 停止所有空闲实例，`jueq svc stop KEY` 停止指定实例（有使用者时拒绝）。`jueq worker stop` **不会**停止服务实例（它们和任务一样独立于 worker 存活），需要时先 `svc stop`。

**服务目录插件**：服务很多（比如每个模型一个配置文件）时，用 provider 动态提供，任务写 `--needs llm/qwen-7b`。见 §14 和 [examples/profile_catalog.py](examples/profile_catalog.py)。

## 10. 门（gate）

门是额外的启动条件，每拍检查，不满足时任务等待并在 INFO 显示原因。

| 写法 | 满足条件 |
|---|---|
| `disk_free:<GB>[:<路径>]` | 路径（默认任务工作目录）所在磁盘剩余 ≥ GB |
| `file:<路径>` | 文件存在（相对路径相对任务工作目录） |
| `time:<HH:MM>` | 提交后的下一个 HH:MM 之后 |
| `cmd:<shell 命令>` | 命令（在任务工作目录执行，15 秒超时）退出码为 0 |

```sh
jueq add --gate disk_free:50 --gate file:data/ready.flag -- python preprocess.py
jueq add --gate time:22:00 -- python nightly.py
jueq add --gate 'cmd:curl -sf http://storage/health' -- python upload.py
```

## 11. 依赖、重试与结束 hook

**依赖**

```sh
A=$(jueq add -- python prepare.py | cut -d' ' -f1)
jueq add --after $A -- python train.py              # prepare 成功后才开始
jueq add --after-any $A -- python cleanup.py        # prepare 结束后（无论成败）开始
```

`--after` 的依赖失败、被 kill 或被 rm 时，下游任务变为 `blocked`，INFO 写明是哪个依赖。处理方法：

- 修好问题后 `jueq retry A` 重新提交上游（得到新 ID）；`blocked` 的下游仍指向旧 ID，需要 `jueq rm` 后重新提交。
- 或者确认不需要依赖了，`jueq release` 它（但依赖仍未满足时会再次被 block）。

**重试**：`--retries K` 在非 0 退出、被信号杀死、超时后自动重试，最多 K 次，`show` 里能看到每一次运行。`kill` 和 `pause --now` 不计入重试。启动前就丢失的运行（如 worker 在启动过程中崩溃）会重新启动，也不计入重试。

**结束 hook**：任务进入任意终态（含 `killed`、`removed`）后执行，在任务的工作目录和环境下以 `sh -c` 运行，60 秒超时，可用变量：

| 变量 | 内容 |
|---|---|
| `JUEQ_EVENT` | `end` |
| `JUEQ_TASK_ID` / `JUEQ_TASK_NAME` | 任务 ID / 名字 |
| `JUEQ_STATE` | 终态：`done failed timeout killed lost removed` |
| `JUEQ_EXIT` | 最后一次运行的退出码（被信号杀死时为空） |
| `JUEQ_LOG` | 最后一次运行的日志路径 |
| `JUEQ_FINISHED` | 结束时间 |

```sh
jueq add --on-end 'notify-send "$JUEQ_TASK_NAME: $JUEQ_STATE"' -- python train.py
```

全局 hook 写在配置 `"hooks": {"on_end": ["..."]}`，对所有任务生效。hook 保证执行一次：worker 在 hook 执行前后崩溃都会在重启后补上。

## 12. 在脚本和 agent 里使用

**一条命令跑完并拿结果**：

```sh
jueq add -q gpu --follow -- python eval.py --ckpt best.pt > result.txt
echo $?          # 0 = done；1 = 失败/被杀/blocked
```

`--follow` 时 **stdout 只有任务自己的输出**，jueq 的提示（排队位置、等待原因、最终状态）都在 stderr，可以放心重定向或管道。如果是重试，多次运行的输出依次输出。

**等待已提交的任务**：

```sh
jueq wait 0007 0008 --timeout 2h
```

| 退出码 | 含义 |
|---|---|
| 0 | 全部 `done` |
| 1 | 全部已结束（或 `blocked`），但至少一个不是 `done` |
| 2 | 超时，仍有任务未结束 |

**机器可读**：`jueq ls --all --json`、`jueq show T`（JSON）、`~/.jueq/events.jsonl`（每行一个 JSON 事件）。任务文件 `~/.jueq/tasks/<id>.json` 也可以直接读，但**只读**——修改请用命令。

## 13. 运维

**worker 生命周期**

| 命令 | 说明 |
|---|---|
| `jueq worker start` | 后台启动（已在运行则提示） |
| `jueq worker stop` | 停止 worker；**运行中的任务和服务继续运行**，下次启动后继续管理 |
| `jueq worker restart` | 重启（改配置、升级 jueq 后用） |
| `jueq worker ensure` | 没在运行就启动，适合 cron |
| `jueq worker run` | 前台运行（调试用） |

worker 可以随时被 `kill -9`、机器可以重启：所有状态都在磁盘上，每个任务由一个独立的小监督进程（runner）看护，它持有文件锁并写退出记录。新的 worker 启动后核对磁盘状态即可继续。开机/崩溃后自动拉起：

```
* * * * * JUEQ_ROOT=$HOME/.jueq /path/to/python -m jueq worker ensure >/dev/null 2>&1
```

**清理**：`jueq prune` 把 30 天前（`--older-than` 调整）结束的任务记录移到 `archive/tasks/`，日志保留，`jueq show` 仍能查到；仍被未结束任务依赖、或 hook 未执行完的不会被归档。`--dry-run` 只列出。事件日志超过 8 MB 自动轮转为 `events.1.jsonl`（保留一代）。

**数据目录**

```
~/.jueq/
  config.json            配置
  tasks/<id>.json        每个任务一个文件（含提交时的完整环境变量）
  control/               CLI 发给 worker 的意图（处理后删除）
  runs/<run_id>/         每次运行的控制文件：spec.json、lock、proc.json、exit.json
  logs/<run_id>.log      输出；<run_id>.usage.log 是 GPU 使用采样
  state/                 instances.json（服务实例）、queues.json（暂停状态）
  events.jsonl           决策日志
  archive/tasks/         prune 归档
  worker.json / worker.log / worker.lock
```

目录创建时权限为 0700，因为任务文件里保存了提交者的环境变量（可能含 token）。多人共用一台机器时，每人用自己的 `JUEQ_ROOT`；jueq 之间通过 GPU 礼让规则互相避让。

## 14. 插件

插件是普通 Python 模块，放在 worker 能 import 的位置（`PYTHONPATH` 或已安装），在配置中列出：`"plugins": ["mymodule"]`。改动后 `jueq worker restart`。

**传感器**（判断设备是否被别人占用，用于 `units: "auto:<name>"` 和 `idle.sensor`）：

```python
from jueq.sensors import Sensor

class MyNpu(Sensor):
    name = "mynpu"
    def __init__(self, **params): ...          # 参数来自配置 "sensors": {"mynpu": {...}}
    def units(self):                           # 设备编号列表
        return ["0", "1"]
    def sample(self, ctx):                     # 每拍调用
        # ctx.ours_pids：jueq 自己的进程；ctx.our_units：jueq 正在用的设备；ctx.allow_pids
        return {"0": {"foreign_busy": False, "why": "", "data": {}}, ...}
    def autoconf(self):                        # 可选：零配置时贡献的 resources / queues
        return None

JUEQ_SENSORS = {"mynpu": MyNpu}
```

**门**：

```python
from jueq.gates import Gate

class QuotaOk(Gate):
    name = "quota"                             # 用法：--gate quota:<arg>，self.arg 是冒号后的部分
    def probe(self, task):                     # 可选：在 worker 里每拍执行的 I/O，返回观测值
        return read_quota()
    def check(self, task, obs, view):          # 纯函数：返回 (是否满足, 不满足的原因)
        return (obs > 10, f"quota: {obs} left")

JUEQ_GATES = {"quota": QuotaOk}
```

**服务目录**（provider）：

```json
"services": {"llm": {"provider": "mymodule:Catalog", "args": {"dir": "/proj/profiles"}}}
```

```python
class Catalog:
    def __init__(self, dir): ...               # 参数来自 "args"
    def refs(self):                            # 可用的 key 列表；任务用 --needs llm/<key>
        return ["qwen-7b", "llama-8b"]
    def spec(self, key):                       # 返回与 §9 静态服务相同字段的 dict
        return {"argv": [...], "port": "auto", "ready": {"http": "/health"}}
```

完整例子：[examples/profile_catalog.py](examples/profile_catalog.py)。

## 15. 常见问题

**任务一直 pending？** 看 `jueq ls` 的 INFO：
- `gpu: need 1, 0 usable (0 busy: pid …)` — GPU 被别人占用，`ps -p <pid>` 看是谁；`idle x/10 min` — 正在等空闲计时。
- `behind 0003_x (barrier)` — 顺序队列里前面的任务还没启动。
- `queue gpu paused` — `jueq resume`。
- `after 0005_x` — 依赖未完成。
- `error: …` — 任务本身有问题（如门的插件没加载），只影响这一个任务。

如果 INFO 为空或 `worker: NOT running`：`jueq worker start`，看 `~/.jueq/worker.log`。

**命令找不到 / 用错了 Python？** 任务用的是**提交时**的环境。在激活了正确环境的 shell 里重新提交，或写绝对路径。

**`jueq add: an unfinished task is already named 'x'`？** 同名的旧任务还没结束——包括 `blocked` 的任务。`jueq rm` 掉旧的或换个 `--name`。

**任务以 `service_error` 失败？** 服务没起来或超时。`jueq events` 找到实例的 run_id，看 `~/.jueq/logs/<run_id>.log`。修好后重新提交即可，失败的实例不会被复用。

**停 worker 后 GPU 上还有进程？** 服务实例和任务都独立于 worker 运行，这是设计如此。用 `jueq svc stop`、`jueq kill` 停止，或重新启动 worker 让它按 `keep_warm_s` 回收。

**会不会误杀别人的进程？** 不会。jueq 只给自己启动的进程组发信号，并在发信号前核对进程启动时间以防 PID 被复用。别人的进程只会让 jueq 等待。

**能跨机器吗？** 不能，jueq 只管一台机器。
