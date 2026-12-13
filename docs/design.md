# jueq 设计文档：单机任务调度系统

- 版本：v3（2026-12-05）。v2 经评审后修正与精简，修订记录见附录 C。
- 定位：单机、单用户、Python 标准库实现的通用任务调度器。本文不含任何项目特有知识。

---

## 0. 阅读指引

自顶向下，每层只依赖上一层：

```
§1 问题与范围 → §2 核心思想 → §3 设计原则 → §4 概念模型 → §5 架构
→ §6 核心机制 → §7 扩展点 → §8 模块 → §9 数据 → §10 流程 → §11 故障 → §12 接口
→ §13 测试 → §14 计划 → §15 决策
```

---

## 1. 问题与范围

在**一台机器**上，用户（人或 agent）有一批 shell 命令要执行，它们：

1. **争用稀缺资源**：GPU、CPU 槽、许可证……需要排队、限并发、独占。
2. **依赖长驻服务**：推理 server、数据库……启动代价高，应按需启动、复用、空闲回收。
3. **与外部使用者共享机器**：别人的进程不归我们管——别人在用时等，绝不干扰。
4. **运行时间长**：要能插队、暂停、取消、重试；调度器崩溃或机器重启不丢状态。
5. **结果要可追溯**：命令、环境、资源、服务、状态历史、日志全部落盘。

| | 适用 | 不适用 |
|---|---|---|
| 规模 | 单机；0–8 块 GPU；几十到几千个任务 | 多机集群 |
| 任务 | shell 命令，分钟到天级 | 毫秒级、高吞吐 |
| 用户 | 单用户（或共用账号的人 + agent） | 多租户、配额 |
| 平台 | Linux（物理机、虚拟机、容器） | 其他系统只能开发和跑纯函数测试 |

非目标（v1）：多机、按显存装箱、抢占、Web UI、任务内部断点续跑。

---

## 2. 核心思想

> **jueq 是一个对账循环。任务文件声明"要什么"，worker 每一拍观察"实际怎样"，把两者推近一步。所有领域知识都是声明，核心只懂抽象。**

**I1 对账循环**：每一拍 **观察 → 决策 → 行动**。worker 不依赖内存里"上次做了什么"；崩溃恢复不是特殊流程，重启后的第一拍与任何一拍相同；每个动作幂等，且按"状态"而非"事件"触发——"任务处于 running 而它的 Run 不存在"本身就足以触发启动。

**I2 单写者**：worker 是调度状态的唯一写者。CLI 只投递意图（intent）文件，不改状态、不发信号、不起进程（唯一例外：`jueq add` 新建任务文件）。

**I3 一切执行都是 Run，每个 Run 有一个看护进程**：任务的每次启动、服务的每个实例、每次 hook 调用，都是一个 Run，由独立的 runner 进程启动和看护。runner 持有文件锁（锁被持有 ⇔ 活着）、写退出文件、是唯一向其进程组发信号的一方。worker 可以随时死，Run 不受影响。

**I4 决策是纯函数**：`decide(Snapshot) -> Plan`。所有 I/O（读文件、探端口、跑命令、调 nvidia-smi）都在观察阶段完成，决策阶段只读快照。

**I5 领域知识都是声明**：核心只认识**资源、服务、传感器、门、执行后端**五种抽象。GPU、推理 server、nvidia-smi 都只是配置或插件。

**I6 礼让**：不是本系统启动的进程只被观察，永不被结束、永不被接管。系统内部的互斥靠资源分配，不靠等待。

---

## 3. 设计原则

| 编号 | 原则 | 含义 |
|---|---|---|
| P1 | 先落盘，后动作 | 一拍的所有状态写入先完成，然后才执行任何副作用（启动、停止、hook） |
| P2 | 动作幂等 | 重复执行同一动作结果不变；runner 收到第二次 SIGTERM 时忽略 |
| P3 | 身份不靠 PID | 身份 = run_id + 锁；发信号前确认锁被持有、进程启动时间一致 |
| P4 | 内存只是缓存 | 唯一跨拍的内存状态是传感器的"空闲起始时刻"，丢失后从 0 计（保守） |
| P5 | 外部只读 | 代码里不存在对非本系统 Run 发信号的路径 |
| P6 | 原因显式 | 每个等待中的任务有 `wait_reason`，每个失败有 `fail_reason`，每个决策记事件 |
| P7 | 核心零领域词汇 | 核心模块不出现 gpu、cuda、nvidia 等字面量；零配置探测也由插件提供 |
| P8 | 轻量 | 标准库；文件存储；单文件 ≤ 300 行 |

---

## 4. 概念模型

### 4.1 名词

| 名词 | 定义 |
|---|---|
| **Task** | 一条命令（argv）及其声明：队列、资源请求、所需服务、门、依赖、优先级、超时、重试、hook |
| **Queue** | 任务分组：优先级、暂停、`barrier`（严格按序）、`reserve`（资源预留）、`max_running`、默认值 |
| **Resource** | 声明的容量。`counted`：一个数（`cpu: 8`）；`indexed`：一组单元，每单元容量 1（`gpu: ["0","1"]`）。indexed 资源可带 `idle` 属性：单元须被外部空闲满一段时间才可分配 |
| **Allocation** | 任务或服务实例持有的资源，如 `{"gpu": ["1"], "cpu": 2}`，以环境变量注入进程 |
| **Service** | 声明的长驻进程：命令、端口（固定或自动）、就绪探针、放置方式、回收时间 |
| **Instance** | 一个服务实例，由实例键标识（服务名，或服务名 + 所在单元） |
| **Run** | 统一执行单元：一个 runner 及其看护的进程组。`run_id` 每次启动唯一 |
| **Sensor** | 为 indexed 资源服务的观测插件：发现单元、判断每个单元是否被外部占用 |
| **Gate** | 任务级的前置条件：`probe`（观察阶段，可 I/O）+ `check`（决策阶段，纯函数） |
| **Intent** | CLI 交给 worker 的指令文件 |
| **Event** | worker 的每个决策、每个观察到的变化，追加到 `events.jsonl` |
| **stop_request** | 任务或实例上的"要停止及原因"字段（kill / pause / evict / gc / timeout），先落盘再发信号，使停止流程可跨 worker 重启 |

### 4.2 Task 状态机

```mermaid
stateDiagram-v2
    [*] --> pending: add
    pending --> held: hold
    held --> pending: release
    pending --> blocked: 依赖以非成功结束
    blocked --> pending: release
    pending --> preparing: 准入（资源已分配，服务已规划）
    preparing --> running: 服务全部就绪、为它驱逐的实例全部退出，任务 Run 已登记
    preparing --> pending: pause --now
    preparing --> killed: kill
    preparing --> failed: 服务启动失败（service_error）
    running --> done: 退出码 0
    running --> failed: 退出码 ≠ 0 且重试用尽
    running --> timeout: 超时且重试用尽
    running --> pending: 失败/超时但还有重试；pause --now；Run 启动即丢失
    running --> killed: kill
    running --> lost: Run 消失且无退出记录（lost_policy=mark）
    pending --> removed: rm / kill
    held --> removed: rm / kill
    blocked --> removed: rm / kill
```

- 终态：`done failed timeout killed lost removed`；"成功"仅指 `done`。
- 自动重试在收尾时直接决定去向（pending 或终态），终态不会再变。
- `jueq retry T` 不改原任务，复制出新任务（`retry_of = T`），T 须处于终态。
- 资源从进入 preparing 起持有，到离开 running 时释放。
- 迁移表在 `model.py` 中显式定义，表外迁移抛错。

### 4.3 Instance 状态机

```mermaid
stateDiagram-v2
    [*] --> planned: 准入时规划（占住单元和端口）
    planned --> [*]: 已无使用者
    planned --> starting: 需驱逐的实例都已消失 → 启动 Run
    starting --> ready: 就绪探针通过
    starting --> stopping: 启动超时（结果记为 failed）
    starting --> [*]: Run 退出（failed，记事件）
    ready --> stopping: 无使用者且空闲 ≥ keep_warm_s（gc）/ 被驱逐（evict）
    ready --> [*]: Run 意外退出（记事件）
    stopping --> [*]: Run 已退出
```

- **idle** = ready 且无使用者。只有 idle 实例的资源是"可驱逐的"；planned / starting / stopping 实例的资源一律是硬占用，即使没有使用者。
- 使用者不落盘，每拍从 preparing / running 任务的 `services` 字段推出（单一事实来源）。

---

## 5. 架构

### 5.1 进程

```
 用户 / agent ──jueq add/ls/kill…──> QROOT（tasks/ control/ runs/ logs/ state/）
                                      ▲   │
                    runner 写 proc/exit │   │ 读快照、写状态
                                      │   ▼
                          worker（单实例，flock）──launch──> runner ──> 进程组
```

worker 退出后 runner 被 init 收养，照常运行并写退出文件。runner 自成会话；它启动的命令另成进程组。

### 5.2 一拍

```
observe()：读 tasks / instances / queues / intents；backend.probe 每个相关 Run；
           传感器采样；门 probe；实例就绪探针；端口探测
     │ Snapshot
decide()：纯函数 → Plan{改动的任务, 改动的实例, 队列状态, 已处理意图, 副作用列表, 事件}
     │
act()：  ① 写状态文件（先实例表与队列状态，后任务文件：任务只会引用已落盘的实例）
        ② 删除已处理的意图 ③ 执行副作用（stop、launch）④ 追加事件
```

### 5.3 模块与依赖

```
cli ──> store, config, model, gates, services(catalog)        （不依赖 worker）
worker ──> store, config, backend, sensors, gates(probe), services(probe), sched
sched（纯）──> alloc（纯）, services（纯规划部分）, gates（纯 check 部分）, model
runner：独立脚本，只依赖标准库
plugins/nvidia：实现 Sensor 接口
```

`sched.decide` 是唯一的决策入口；`alloc`、`services` 的规划函数只被它调用。

---

## 6. 核心机制

### 6.1 拍

`decide` 内部固定顺序：

1. **意图**：按文件名顺序应用（`wake kill rm hold release mv prio pause resume svc_stop worker_stop`；重复应用无害，见 §11）。
2. **任务收尾**：running 任务按 Run 状态推进（§6.2 观测表）。
3. **实例**：推进每个实例的状态机；推进 preparing 任务（服务全就绪且为它驱逐的实例都已退出 → running；有服务失败 → failed）。
4. **依赖传播**：依赖以非成功结束的 pending 任务 → blocked。
5. **准入**：§6.5。
6. **回收**：idle 满 `keep_warm_s` 的实例 → stopping。
7. **hook**：为终态任务补发欠着的 hook（§6.2）。
8. **等待原因**：只在变化时写盘（贯穿第 3、5 步）。

单个任务在准入中出错（如门插件缺失）只影响它自己：`wait_reason = "error: …"`，记 `task_error` 事件。复用已就绪的实例时，任务在同一拍内直接启动。

拍长：常规 `tick_s=30`；存在 preparing、stopping、starting 时 `fast_tick_s=2`；两拍之间每秒检查 `control/` 是否有新文件，有则立即开始下一拍。

### 6.2 Run 与 runner

```
runs/<run_id>/
  spec.json   worker 写：argv、cwd、env、log、timeout_s、grace_s
  lock        runner 创建并 flock(LOCK_EX)；子进程通过 pass_fds 继承
  proc.json   runner 写：runner_pid/start、child_pgid/start（/proc starttime）
  exit.json   runner 写：exit_code、signal、reason（exited|timeout|stopped|spawn_error）、end
  stop.json   兜底停止时 worker 写：首次发信号时刻
```

`run_id`：任务为 `<task_id>.<n>`，`n` 是该任务的启动计数（每次启动 +1，与重试次数无关）；实例为 `svc.<key>.<created_ms>.<n>`（`created_ms` 是实例记录的创建时间，在启动前已落盘：同一实例崩溃后重发得到同一 id；同一 key 被重新规划时得到新 id，不会撞上旧 run 目录里的 exit.json）；hook 为 `hook.<task_id>.<n>.<i>`。所有 run_id 永不复用——launch 是幂等的，复用会把旧结果当成新进程的结果。

**runner 顺序**：读 spec → 拿锁 → 以新会话 Popen（继承锁 fd，注入 `JUEQ_RUN_ID`）→ 写 proc.json → 等待（超时：TERM→宽限→KILL，reason=timeout；收到 SIGTERM：同流程，reason=stopped）→ 写 exit.json → 退出。

**观测表**（`backend.probe` 的全部逻辑；锁用 `LOCK_SH|LOCK_NB` 试探）：

| 条件（自上而下第一条成立的） | 状态 |
|---|---|
| 无 spec.json | `absent`（从未启动） |
| 有 exit.json | `exited`（锁仍被持有则附带"残留进程"标记） |
| 锁被持有 | `running`（无 proc.json 时为启动中，同样视为 running） |
| 有 proc.json | `lost`（锁已释放且无退出文件：机器重启或被整组 kill -9） |
| spec.json 写出 < `launch_grace_s`（默认 30 s） | `starting` |
| 否则 | `lost`（runner 未能起来） |

**决策对各状态的反应**（任务）：`absent` → 若无 stop_request 则发起 launch（幂等补做）；`running` → 若有 stop_request 则发 stop（幂等）；`exited` → 收尾；`lost` → 若启动计数对应的 Run 从未写出 proc.json，则回 pending 且不计重试，否则按 `lost_policy` 处理。

**从未起来的 Run**（`absent`，或 `lost` 且未写出 proc.json——worker 恰好崩在写 spec.json 与启动 runner 之间）：实例与 hook 用**同一个 run_id** 重新 launch，后端会先清掉残留目录；任务则回 pending、换新 run_id。`starting` 状态不算"已启动"：hook 只有在其 runner 确实起来后才记为完成。

**hook 是状态驱动的**：任务进入终态时只在任务文件里记下欠着的 hook（`hooks: {state: pending, runs: [[run_id, cmd], …]}`），之后每一拍补发缺失的，全部确认启动后记为 `done`。因此崩溃不会丢 hook，也不会重复执行。

### 6.3 资源

```json
"resources": {
  "gpu": {"kind": "indexed", "units": "auto:nvidia", "env": "CUDA_VISIBLE_DEVICES",
          "idle": {"sensor": "nvidia", "for": "10m"}},
  "cpu": {"kind": "counted", "capacity": 8}
}
```

- `units`：写死的列表，或 `auto:<sensor>` 由传感器发现。
- `env`：分到的单元用逗号连接后注入该变量；所有分配同时以 `JUEQ_ALLOC_<NAME>` 注入。
- `idle`：单元只有在传感器判定其"外部空闲"满 `for` 时长后才可分配。
- `first`：申请了该资源的任务在全局排序中排在其他任务之前（§6.4）。
- `carve`（仅 indexed）：`{计数资源: n}`。每个未被硬占用的单元（空闲或可驱逐，含外部占用中的）为下一个使用者留出 n，不拿这些单元的任务看到的可用量 = 剩余 − 留出量；拿到 k 个单元的任务可用它们的 k·n，且该计数资源的分配量至少为 k·n。
- 可用量 = 总量 − 硬占用。硬占用：preparing/running 任务的分配；非 idle 实例的分配（含 planned、starting、stopping）。idle 实例的单元是**可驱逐**的。

**单元选择顺序**：① 上有本任务所需服务的 idle 实例（复用）② 完全空闲 ③ 可驱逐（需要先停掉上面的 idle 实例）。同档按编号。

### 6.4 队列与排序

```json
"queues": {
  "gpu":     {"priority": 0, "barrier": true, "reserve": true,
              "defaults": {"resources": {"gpu": 1}}},
  "default": {"barrier": false, "max_running": 4, "defaults": {"resources": {"cpu": 1}}}
}
```

- 全局排序键：`(not first, -queue.priority, -task.priority, task.order)`，`first` = 任务申请了带 `first` 的资源。`order` 初值为序号；`mv` 设为相邻两项的中值；被 `pause --now` 打断的任务取队首。
- **barrier**：同队列中前面的任务未准入，后面的也不准入。
- **reserve**：该队列的任务因资源不足未准入时，把它请求的资源（当前可用的部分）在本拍内预留，排序在它之后的**任何队列**的任务都不能拿走。用于防止大请求被小请求饿死；默认关闭（全局队首阻塞会降低多卡利用率）。
- **first 任务的计数资源**：first 任务的编号资源可以满足、只差计数资源时，把它还差的计数资源（扣除 carve 已留出的）在本拍内留住，不需 `reserve`。编号资源本身不可用时不留，避免长期压住 CPU。
- 队列暂停状态持久化在 `state/queues.json`。

### 6.5 准入

按全局排序遍历 pending 任务，依次检查，第一个失败项即 `wait_reason`：

```
1. 依赖     after 全部 done；after_any 全部终态
2. 队列     未暂停；max_running 未满；未被同队列 barrier 挡住
3. 门       每个门的 check(task, obs, view)
4. 资源     从可用量中选单元（§6.3），idle 不满足的单元被排除并写明原因
5. 服务     为每个所需服务定位实例：复用 / 新规划（端口须可用，见 §6.6）
```

4、5 一起成功才准入：任务 → preparing，记 `alloc` 与 `services`；新规划的实例进入 planned；需驱逐的 idle 实例 → stopping(evict)，并记入任务的 `wait_for`（任务在它们全部退出前不启动，即使无需新实例）；本拍内扣减可用量与端口。失败则什么都不占（不会出现"准入又释放"的抖动）；若队列 `reserve`，按 §6.4 预留。

### 6.6 服务

```json
"services": {
  "redis": {"argv": ["redis-server", "--port", "{port}"], "port": "auto",
            "ready": {"tcp": true}, "placement": "own", "resources": {"cpu": 1}},
  "llm": {"provider": "myproj.jueq_plugin:Catalog", "args": {"dir": "profiles"}}
}
```

- **目录**：静态声明（一个名字一个服务），或插件目录（`provider`，按引用 `llm/E2B` 动态给出规格）。任务以 `--needs llm/E2B,redis` 引用。
- **放置**：`with_consumer`——实例跑在使用者任务的单元上（注入相同的设备环境变量），实例键 = 服务引用 + 单元；`own`——实例自己申请 `resources`，实例键 = 服务引用。`own` 实例在扣除了任务自身分配（及同一任务已规划的其他实例）之后的可用量上分配，规则与任务相同（含 `carve`）。空闲的 own 实例占的单元是可驱逐的，因此照常留出 carve：保温期间该单元对应实例自身分配 + carve。下一个使用者若驱逐它，可立即用上 carve，不必等实例退出；若复用它，carve 白留到保温结束。选择不去猜测下一个使用者。
- **端口**：`"auto"`（默认）由 worker 从 `port_range` 中挑一个当前可绑定的端口；固定端口时，端口被我们另一个实例占用 → 该实例 idle 则驱逐，否则等待；被外部进程占用 → 等待。端口在准入时确定，写入实例记录，通过 `{port}` 代入命令、通过 `JUEQ_SVC_<NAME>_PORT` 注入使用者。
- **就绪探针**：`{"http": "/health"}`（相对路径即 `http://127.0.0.1:{port}` 下）、`{"tcp": true}`、`{"cmd": [...]}`、`{"log": "正则"}`；单次超时 2 s，在观察阶段执行。
- **超时**：实例自己计时（starting 超过 `startup_timeout_s` → stopping，结果 failed），与使用者无关，因此不会产生无人看管的孤儿实例。
- **失败**：实例失败时，等待它的 preparing 任务 → failed(service_error)。v1 不做冷却与自动重启。
- 不接管外部启动的服务，哪怕它在同一端口跑着同一个模型（I6）。

### 6.7 传感器

传感器只为 indexed 资源服务：

```python
class Sensor:
    name = "nvidia"
    def autoconf(self) -> dict | None: ...        # 零配置时提供 resources/queues 片段；不可用返回 None
    def units(self) -> list[str]: ...
    def sample(self, ctx: SensorCtx) -> dict[str, Reading]: ...

SensorCtx = (ours_pids: set[int], our_units: set[str], recent_units: set[str])
Reading   = (foreign_busy: bool, why: str, data: dict)
```

- `ours_pids` 由后端提供：所有存活 Run 的进程组成员，以及环境里带 `JUEQ_RUN_ID` 的进程（覆盖子进程自己 setsid 的情况）。
- `our_units`：当前被本系统存活 Run 占用的单元；`recent_units`：最近 `release_grace_s`（默认 60 s）内释放的单元。
- worker 为每个 `(sensor, unit)` 维护 `free_since`：`foreign_busy` 为假时开始计时，为真时清零；传感器失败时视为未知，单元不可分配。

**nvidia 传感器的判定**（每块 GPU）：

```
foreign_pids = 该 GPU 上的计算进程 − ours_pids − allow_pids
若单元 ∈ our_units ∪ recent_units：busy = foreign_pids 非空              （只信 PID）
否则：busy = foreign_pids 非空 或 已用显存 > foreign_mem_gb 或 利用率 > idle_util_pct
```

这样在容器里（看不到别人的 PID、也看不到自己的 PID），自己任务的显存不会被误判为外部占用；任务 A 结束后，同一块卡上的任务 B 可以立即开始。注入环境时同时设置 `CUDA_DEVICE_ORDER=PCI_BUS_ID`，保证编号与 nvidia-smi 一致。

### 6.8 门

```python
class Gate:
    name = "disk_free"
    def __init__(self, arg: str): ...                 # 解析失败抛 ValueError（提交时报错）
    def probe(self, task): return None                # 观察阶段，可 I/O
    def check(self, task, obs, view) -> tuple[bool, str]: ...   # 决策阶段，纯函数
```

`view` 是只读快照：`now`、全部任务（可做依赖历史类的判断）。

| 内置门 | 成立条件 |
|---|---|
| `disk_free:<GB>[:<路径>]` | 剩余空间 ≥ GB（路径缺省为任务 cwd） |
| `file:<路径>` | 文件存在 |
| `time:<HH:MM>` | 不早于提交后第一次到达的 HH:MM |
| `cmd:<shell>` | 命令退出码 0（15 s 超时；同一命令每拍只跑一次） |

GPU 空闲不再是门，而是资源的 `idle` 属性（§6.3）。

### 6.9 停止与超时

```
停止 Run R：
  1. stop_request 已落盘（P1）
  2. 锁未被持有 → 无事可做
  3. runner 存活且启动时间一致 → SIGTERM runner（runner 负责 TERM → 宽限 → KILL）
     runner 已死、锁仍被持有 → killpg(child_pgid, TERM)，记 stop.json；超过宽限后 KILL
        （先核对 child_pgid 组长的启动时间）
  4. 每拍重复 1–3（幂等），直到 exit.json 出现或锁释放
```

任务的 `timeout_s` 由 runner 执行，worker 不在时照样生效。

---

## 7. 扩展点

| 扩展点 | 接口 | 内置 | 例 |
|---|---|---|---|
| Sensor | `autoconf / units / sample` | nvidia | AMD GPU（`env: HIP_VISIBLE_DEVICES`） |
| Gate | `probe / check` | disk_free, file, time, cmd | "数据集已同步" |
| Catalog | `refs() / spec(ref)` | 静态 | 扫描项目 profiles 目录 |
| Backend | `launch / probe / stop / ours_pids` | local | v2：Slurm |
| Hook | 外部命令 + 环境变量 | — | 推送通知、写完成标记 |

插件用 `"module:Class"` 写在配置的 `plugins` / `provider` 中加载。

**思想实验**（评审中提出）：
- AMD GPU：只写传感器插件 + 配置。
- 每天最多跑 N 小时：写一个门，`view` 中有全部任务的运行历史。
- 服务需要 2 块 GPU：`placement: own`，`resources: {"gpu": 2}`；在准入第 5 步与任务的资源一起从可用量中扣减。
- 按显存装箱：需新增 `pooled` 资源类型，会改动 `alloc` 和 `with_consumer` 的实例键——列为 v2。
- Slurm：实现 Backend；停止协议和 `ours_pids` 已收进 Backend 接口，核心不变。

---

## 8. 模块

| 文件 | 职责 |
|---|---|
| `model.py` | Task / Instance 数据、状态、迁移表 |
| `util.py` | 原子写、文件锁、时长解析、时间 |
| `config.py` | 配置加载、默认值、插件加载、零配置 |
| `store.py` | QROOT 读写：任务、实例、队列、意图、事件、序号、归档；worker 读任务走 (inode, mtime, size) 解析缓存，返回对象只读 |
| `alloc.py` | 可用量计算、单元选择、预留（纯） |
| `services.py` | 目录、服务规格、实例键、准入时的服务规划（纯）、就绪探针（I/O） |
| `gates.py` | 门的解析、probe、check |
| `plan.py` | Snapshot、Plan、启动规格（环境变量注入）的构造（纯） |
| `sched.py` + `sched_*.py` | `decide()`（纯）；意图、服务实例、hook 分别在 `sched_intents` `sched_instances` `sched_hooks`（mixin） |
| `backend.py` | local 后端：launch / probe / stop / ours_pids |
| `runner.py` | 看护进程（独立脚本） |
| `sensors.py` | 传感器框架、`free_since`；`plugins/nvidia.py` |
| `worker.py` | 单实例锁、observe、act、主循环 |
| `cli/` | 命令行：`submit`（add/retry/wait）、`views`（只读视图）、`admin`（意图、worker、config）、`common` |

可替换边界：Backend、Sensor、时钟。测试中替换为假实现，`sched` / `alloc` / `services` 规划部分不 import 任何系统模块。

---

## 9. 数据

```
QROOT/                      默认 ~/.jueq，可用 JUEQ_ROOT 覆盖；新建时权限 0700（任务文件含提交者环境变量）
  archive/tasks/<id>.json   `jueq prune` 归档的已结束任务（日志保留在 logs/）
  config.json               可选；缺省时零配置
  worker.lock  worker.log  seq
  state/queues.json  state/instances.json
  tasks/<id>.json           <id> = 4 位序号_名字
  control/<ns>_<rand>.json
  runs/<run_id>/
  logs/<run_id>.log  logs/<run_id>.usage.log
  events.jsonl                 # 超过 8 MB 轮转为 events.1.jsonl（保留一代）
```

任务文件（节选）：

```json
{"id": "0042_eval", "seq": 42, "name": "eval",
 "argv": ["python", "eval.py"], "cwd": "/home/u/proj", "env": {"...": "提交时完整环境"},
 "queue": "gpu", "resources": {"gpu": 1}, "needs": ["llm/E2B"], "gates": ["disk_free:20"],
 "after": [], "after_any": [], "priority": 0, "order": 42.0,
 "timeout_s": null, "retries": 0, "on_end": [], "note": "", "retry_of": null,
 "submitted": {"time": "...", "by": "u@host", "host": "box", "git": {"commit": "497079a", "dirty": true}},
 "state": "running", "alloc": {"gpu": ["0"]}, "services": ["llm/E2B@gpu:0"],
 "wait_reason": null, "fail_reason": null, "stop_request": null,
 "attempt": 1, "launches": 1, "run_id": "0042_eval.1",
 "hooks": null,   // 终态后: {"state": "pending"|"done", "time": …, "runs": [["hook.0042_eval.1.0", "echo …"]]}
 "runs": [{"run_id": "0042_eval.1", "start": "...", "end": null, "exit": null, "reason": null,
           "alloc": {"gpu": ["0"]}, "services": [{"key": "llm/E2B@gpu:0", "port": 8014, "run_id": "svc...."}]}],
 "history": [{"time": "...", "from": null, "to": "pending", "why": "add"}]}
```

- `argv` 直接 exec，不经 shell。
- `env` 默认是提交时的完整环境（`--clean-env` 关闭）；运行时再注入 `JUEQ_*` 与设备变量。
- `on_end`：任务级 hook（shell 命令），与全局 `hooks.on_end` 一起在终态时以 Run 的形式执行；取代 v2 的 `--marker`：`--on-end 'echo $JUEQ_EXIT > logs/X.DONE'`。

---

## 10. 关键流程

**提交**：合并队列默认值 → 校验（argv、队列、资源名与数量、服务引用、门语法、依赖、名字唯一）→ 分配序号 → 原子写任务文件 → 写 wake 意图 → 打印 id。

**一个带服务的任务**：pending（等外部空闲）→ 准入：分配 gpu0、规划实例 `llm/E2B@gpu:0`（端口确定）→ 实例 planned → starting（launch）→ ready → 任务 running（launch，注入 `JUEQ_SVC_LLM_E2B_PORT`）→ 退出码 0 → done，释放 gpu0；实例 idle → 若下个任务需要则复用，若下个任务分到 gpu0 但不需要它则驱逐，否则 `keep_warm_s` 后回收。

**kill**：pending/held/blocked → removed；preparing → killed（它规划的实例若无其他使用者：planned 直接删除，starting 照常走完再按 idle 回收）；running → `stop_request=kill` → 停止协议 → killed。

**pause --now**：队列暂停；running → `stop_request=pause` → pending（队首，不计重试）；preparing → pending。

**worker 重启**：就是普通的一拍。

---

## 11. 故障模型

| 故障 | 处理 |
|---|---|
| worker 在任意时刻被 kill -9 | 下一拍对账；Run 不受影响 |
| 写完状态、启动 Run 之前崩溃 | Run 为 `absent` → 补做 launch |
| 写完 spec.json、runner 未起来时崩溃 | 超过 `launch_grace_s` 后为"lost 且未启动" → 同一 run_id 重新 launch（任务换新 run_id） |
| 某个任务的声明出错（门插件被移除等） | 该任务的 `wait_reason` 为 `error: …`，记 `task_error` 事件，其他任务照常调度 |
| runner 已拿锁、未写 proc.json | 锁被持有 → `running`，不会被误判 |
| runner 被 kill -9，子进程仍在 | 锁仍被持有 → `running`；停止走兜底；结束后 `lost` |
| 机器重启 | 锁全部释放、无 exit.json → `lost` / 实例消失 |
| PID 复用 | 发信号前核对锁和启动时间 |
| 任务残留 daemon 进程 | 按 exit.json 收尾，记事件 |
| 传感器失败 | 单元视为未知，不可分配 |
| 运行中出现外部使用者 | 记 `foreign` 事件，不抢占 |
| 服务启动失败 / 超时 | 实例失败；等待它的任务 failed(service_error) |
| 固定端口被外部占用 | 准入时等待，原因写明 |
| 磁盘写满 | 本拍中止，下拍重试 |
| 任务文件损坏 | 跳过并记事件，`ls` 显示 |
| 两个 worker | flock，第二个退出 |

---

## 12. 接口

### 12.1 CLI（命令名 `jueq`）

```
jueq add [-q QUEUE] [--res NAME=N ...] [--needs REF,...] [--gate G ...] [--after A,B] [--after-any A]
         [--priority P] [--timeout 6h] [--retries K] [--on-end CMD] [--env K=V ...] [--clean-env]
         [--cwd DIR] [--name N] [--note TEXT] [--hold] -- ARGV...
jueq ls [--all] [-q QUEUE] [--json]       jueq show T        jueq log T [-f] [-n N]
jueq mv T POS   jueq prio T P   jueq hold T   jueq release T   jueq rm T   jueq kill T
jueq retry T    jueq pause [Q] [--now]   jueq resume [Q]
jueq wait T... [--timeout D]           全部结束（或 blocked：依赖失败、不会自行推进）才返回；全部 done 退出码 0，否则 1，超时 2
jueq add --wait | --follow …           提交后等待结束（--follow 同时输出日志）；stdout 只有任务输出，jueq 自身信息走 stderr
jueq ls -w                             定时刷新；等待中的任务显示队列内位置 #n
jueq prune [--older-than 30d]          归档已结束、且无未结束任务依赖的任务记录
jueq svc stop [KEY]                    立即停止空闲实例（有使用者的不动）；worker 停止后实例照常存活，需要时先执行此命令
jueq res        jueq svc        jueq events [-n N]
jueq worker start|stop|restart|status|ensure|run
jueq config
```

改变状态的命令写意图后等待 worker 处理（至多 10 s），worker 未运行时提示"已排队"。`worker stop` 只让 worker 退出，正在运行的任务不受影响（I3）；要停任务用 `pause --now`。

### 12.2 配置

```json
{
  "resources": {}, "queues": {}, "autoconf": true, "default_queue": "default", "services": {},
  "sensors": {"nvidia": {"foreign_mem_gb": 1.0, "idle_util_pct": 5}},
  "plugins": [], "allow_pids": [],
  "tick_s": 30, "fast_tick_s": 2, "grace_s": 60, "sample_s": 60, "release_grace_s": 60,
  "keep_warm_s": 600, "startup_timeout_s": 600, "launch_grace_s": 30, "port_range": [20000, 29999],
  "lost_policy": "mark", "hooks": {"on_end": []}
}
```

零配置：一个 `default` 队列 + `cpu` 资源（容量 = CPU 核数）；各传感器的 `autoconf()` 可追加片段（nvidia 可用时追加 `gpu` 资源，`idle.for=10m`、`first=true`、`carve={cpu: 1}`，以及 `gpu` 队列，`barrier=true`）。

**分层合并**：核心默认值 → 推断层（零配置 `cpu`/`default`，再按名字顺序叠各传感器的 `autoconf()`）→ `config.json` → 调用方 override，每层都按 RFC 7386 JSON Merge Patch 叠到前一层上：对象逐层合并，`null` 删除，其他值整体替换（数组也是）。决定推断的键（`autoconf`、`plugins`、`sensors`）先从后两层读出。`autoconf`：`true` 全部推断；`false` 不推断；传感器名列表则只推断核心部分和列出的传感器。顶层键为 `null` 时恢复默认值。

合并时记录每个条目来自哪些层（`origin`，如 `"resources.gpu": "autoconf:nvidia + config.json"`），`jueq config` 输出它；校验错误（`ConfigError`）带上条目、来源和改法，CLI 与 worker 只打印这段信息。例如删了 `cpu` 而推断的 `default` 队列还要它时：`queues.default (zero-config): requests unknown resource 'cpu' / -> this queue is inferred: keep resources.cpu, or set queues.default to null`。

---

## 13. 测试

| 层 | 内容 | 环境 |
|---|---|---|
| 单元 | alloc、sched.decide、服务规划、门、迁移表 | 任意 |
| 场景 | 假后端 + 假传感器驱动 worker 多拍：复用/驱逐、barrier、reserve、外部占用、干预 | 任意 |
| 集成 | 真实 runner：退出码、超时、停止、锁继承、kill -9 runner | Linux（CI） |
| 崩溃 | `tests/test_crash.py`：在每次状态写入、意图删除、事件追加、launch（含"写完 spec 未起 runner"）、stop 的前后注入崩溃（约 40 个点），重启后任务恰好执行一次、hook 恰好一次、服务实例最终回收 | Linux |

---

## 14. 计划

| 里程碑 | 内容 |
|---|---|
| M0 | model、store、runner、backend、sched（counted 资源）、worker、CLI 基本命令；崩溃测试 |
| M1 | indexed 资源、传感器、nvidia、idle、reserve、门 |
| M2 | 服务：目录、放置、端口、探针、复用/驱逐/回收 |
| M3 | 干预命令、依赖、重试、hook |
| v2 | Slurm 后端、pooled 资源、多用户 |

---

## 15. 决策

| 编号 | 决策 | 放弃的方案 |
|---|---|---|
| D1 | 自研 | 包装 pueue（两份状态） |
| D2 | 文件存储 | SQLite（不透明） |
| D3 | 每个 Run 一个 runner；任务、实例、hook 统一为 Run | worker 直接管理进程 |
| D4 | flock + fd 继承判活 | PID + `kill -0` |
| D5 | run_id 按启动计数，与重试次数解耦 | run_id = 尝试次数（会重用） |
| D6 | 资源只有 counted / indexed | 通用约束求解 |
| D7 | GPU 空闲是资源属性，不是门 | "资源相关门"（三处配合表达一件事） |
| D8 | 已被本系统占用的单元只按 PID 判外部占用 | 统一按显存/利用率（容器内误判自己） |
| D9 | 服务在准入时与资源一起规划，端口在准入时确定 | 准入后再检查端口（会抖动、会冲突） |
| D10 | 实例自己计时，非 idle 实例的资源一律硬占用 | 由使用者计时（会产生孤儿） |
| D11 | 不接管外部服务 | 身份匹配即复用 |
| D12 | 保存提交时完整环境 | 只存显式变量 |
| D13 | 不抢占；`reserve` 可选 | 默认全局预留 |
| D14 | 只支持 Linux 运行 | 跨平台 |
| D15 | 用户配置按 JSON Merge Patch 叠在推断结果上（按条目） | 按顶层键整块替换（只写一半时两半互相引用会断，issue #1） |

---

## 附录 A：配置示例

**A.1 单 GPU 推理评测**（任务与推理 server 共占一块卡，严格串行，外部空闲 10 分钟才开始）

```json
{"resources": {"gpu": {"kind": "indexed", "units": "auto:nvidia", "env": "CUDA_VISIBLE_DEVICES",
                       "idle": {"sensor": "nvidia", "for": "10m"}},
               "cpu": {"kind": "counted", "capacity": 4}},
 "queues": {"gpu": {"barrier": true, "defaults": {"resources": {"gpu": 1}}},
            "default": {"max_running": 2, "defaults": {"resources": {"cpu": 1}}}},
 "services": {"llm": {"provider": "myproj.jueq_plugin:ProfileCatalog", "args": {"dir": "/proj/profiles"}}}}
```

**A.2 四卡训练扫参**（评测要 2 卡，不能被单卡任务饿死）

```json
{"resources": {"gpu": {"kind": "indexed", "units": "auto:nvidia", "env": "CUDA_VISIBLE_DEVICES",
                       "idle": {"sensor": "nvidia", "for": "5m"}}},
 "queues": {"eval":  {"priority": 10, "reserve": true, "defaults": {"resources": {"gpu": 2}}},
            "train": {"defaults": {"resources": {"gpu": 1}}}}}
```

**A.3 纯 CPU + 许可证**

```json
{"resources": {"cpu": {"kind": "counted", "capacity": 32},
               "license": {"kind": "counted", "capacity": 2}},
 "queues": {"default": {"defaults": {"resources": {"cpu": 4}}}}}
```

## 附录 B：借鉴

Kubernetes controller（对账循环）、pueue（CLI 与状态）、nq（flock 判活）、containerd-shim / conmon（看护进程）、Slurm（indexed 资源、afterok/afterany）、llama-swap（服务按需起停）、docker-compose（就绪探针）。

## 附录 C：v2 → v3 修订

| 评审发现 | 修订 |
|---|---|
| 跨队列饿死（barrier 只管本队列） | 新增队列 `reserve`（§6.4） |
| 多卡同服务固定端口冲突 | 端口在准入时确定；默认 auto 端口（§6.6、D9） |
| 容器内把自己的显存判为外部占用 | 本系统占用的单元只按 PID 判定；`JUEQ_RUN_ID` 识别自身进程（§6.7、D8） |
| 观测表"未启动"行未看锁；run_id 重用 | 观测表先看锁；run_id 按启动计数（§6.2、D5） |
| 孤儿 starting 实例 | 实例自己计时；非 idle 实例硬占用（§4.3、D10） |
| 不必要的驱逐 | 单元选择顺序：复用 > 空闲 > 可驱逐（§6.3） |
| 服务预检与 ensure 重复 | 合并到准入第 5 步（§6.5） |
| 状态机缺迁移；retry 语义不清 | 补全 §4.2、§4.3 |
| `cmd:` 门破坏纯函数 | 门拆为 probe + check（§6.8） |
| 资源相关门过于复杂 | 改为资源 `idle` 属性（D7） |
| identity 探针、gc 启发式、表驱动目录、冷却、marker、file/clock 传感器 | 删除或推迟；marker 由任务级 hook 取代 |
| 停止协议与 ours_pids 绑死 local 后端 | 收进 Backend 接口 |
| users 双事实来源 | 每拍推导，不落盘 |
| 零配置探测写在核心里 | 由传感器 `autoconf()` 提供 |
