# Easy Agent 执行性能报告

## 工单默认入口与分叉复测

旧脚本默认调用 `start_run` 再 `resume_run`。物流首轮打开主库两次、打开运行锁一次、提交五次，LangGraph 则复用同一个主库连接。常用 SQLite 3.51.2 环境中，Easy Agent 用 `TRUNCATE/FULL`，LangGraph 用 `WAL/FULL`。独立复现旧命令时，物流全流程为 22.23 ms 对 9.86 ms。 [旧输出](../tests/evidence/archive/2026-11-21/ticket-latency/before-default.txt) · [SQL 计数](../tests/evidence/archive/2026-11-21/ticket-latency/sql-before.json) · [SQLite 日志模式](https://sqlite.org/pragma.html#pragma_journal_mode)

新版示例默认预建双方的资料图和主图，复用双方的 SQLite 连接。Easy Agent 用 `Graph.run(..., store=store)` 启动，只有纯计算节点标为可重放，物流首轮合成一次提交。终端显示实际运行方式和 SQLite 同步级别，`--no-session` 可测 Easy Agent 逐次开关连接的耗时。 [对照示例](../examples/compare_ticket.py)

| 3.51.2 环境，25 次中位数（ms） | 默认 Easy Agent | 默认 LangGraph | 逐次连接 Easy Agent | 同组 LangGraph |
| --- | ---: | ---: | ---: | ---: |
| 物流全流程 | 7.47 | 9.48 | 8.80 | 8.59 |
| 退款批准全流程 | 17.23 | 20.41 | 20.48 | 19.73 |
| 退款拒绝全流程 | 17.55 | 22.19 | 20.19 | 20.54 |
| 批准后续跑 | 5.80 | 3.59 | 7.44 | 3.33 |
| 重放末步 | 4.83 | 2.60 | 6.34 | 2.55 |
| 改稿分叉 | 3.90 | 2.33 | 5.52 | 2.24 |

新入口 `fork_run(..., advance=True)` 将分支登记与首次推进合并，保留独立运行 ID、历史和审批。用相同工单、相同会话和资料图构建方式隔离这项改动，重放末步 **8.84 → 4.70 ms**，改稿分叉 **8.01 → 3.69 ms**，两步各少一次提交和一次运行锁。旧两阶段模式下，重放与改稿原先各打开主库两次。 [改前计时](../tests/evidence/archive/2026-11-21/ticket-latency/same-fixture-before.json) · [改后计时](../tests/evidence/archive/2026-11-21/ticket-latency/same-fixture-after.json) · [改后 SQL 计数](../tests/evidence/archive/2026-11-21/ticket-latency/sql-after.json)

常用环境的批准后续跑仍多花约 2.2 ms。两边在 SQLite 3.53.4 均用 `WAL/FULL` 时，默认批准后续跑为 4.10 ms 对 3.64 ms，重放为 2.96 ms 对 2.66 ms。Easy Agent 续跑需先锁定原运行，并同步写入审批和审计。 [默认输出](../tests/evidence/archive/2026-11-21/ticket-latency/after-default.txt) · [逐次连接](../tests/evidence/archive/2026-11-21/ticket-latency/after-cold.txt) · [旧路径](../tests/evidence/archive/2026-11-21/ticket-latency/after-staged.txt) · [WAL 输出](../tests/evidence/archive/2026-11-21/ticket-latency/after-wal.txt)

最终 Python 3.10 和 3.13 各通过 312 项确定性测试，SQLite 3.53.4 通过 36 项持久化测试，含分叉发布失败后的续跑。联合回归 8 个场景、21 次真实请求均通过，用时 25.05 秒。 [联合回归](../tests/evidence/archive/2026-11-21/ticket-latency/api-round.json)

## 增量存储实测

本轮将一次 SQLite 提交里的历史末点读取合成一次，并按表批量插入。历史批次保存完整的首尾记录，中间用变化的字段和队列片段保存，任一历史点仍可分叉。运行当前状态保持完整，恢复和分叉批量读取引用的 Info。 [存储设计](issues.md#批量与增量存储设计) · [实现](../easy_agent/run_store.py)

SQLite 审计复用配置，省去可从记录重建的标识和默认值。`store.logs()` 继续返回完整事件。JSONL 在执行外部动作前刷新，模型请求额度和开始事件同一次提交。可选 MessagePack 只编码 Info 和审计事件，旧 JSON 行可混读。新版可读旧库，使用增量历史、紧凑审计或 MessagePack 的库应由新版读取。 [审计](../easy_agent/events.py) · [MessagePack 编码接口](https://ormsgpack.readthedocs.io/en/stable/api.html)

### 宽图

64、128、256 个独立的纯计算节点，单次登记并执行，用同一脚本对本轮改动前后分别预热一次、采样七次。SQLite 3.53.4，WAL，`synchronous=FULL`，耗时为中位数。

| 节点数 | 运行耗时（ms） | 检查点数据量 | 读取历史末点的 SQL 次数 | 逻辑检查点数 |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 50.54 → 34.46 | 690,259 B → 147,166 B | 67 → 3 | 67 |
| 128 | 117.24 → 66.83 | 2,652,694 B → 415,188 B | 131 → 5 | 131 |
| 256 | 295.92 → 157.94 | 10,405,078 B → 1,310,508 B | 259 → 9 | 259 |

256 节点用时下降 46.6%，历史记录缩小 87.4%，提交次数均为 9。审计正文及共享配置从 1,197,139 B 降到 696,912 B。选用 `ormsgpack 1.12.2` 后，审计降到 643,078 B，同组宽图中位数为 141.97 ms。常用 SQLite 3.51.2 环境的 256 节点用时从 266.12 ms 降到 162.71 ms。 [WAL 改前](../tests/evidence/archive/2026-11-21/incremental-storage/before-wal.json) · [WAL 改后](../tests/evidence/archive/2026-11-21/incremental-storage/after-wal.json) · [常用环境改前](../tests/evidence/archive/2026-11-21/incremental-storage/before-common.json) · [常用环境改后](../tests/evidence/archive/2026-11-21/incremental-storage/after-common.json)

### 同一工单与 LangGraph

执行同一份工单代码，双方各用本机 SQLite 库。Easy Agent 使用直接入口和纯计算重放，LangGraph 1.2.24 使用 `durability="sync"` 和 SQLite 插件 3.1.3。各组交替执行 25 次，校验草稿、审批、重放与分叉结果。下表为 SQLite 3.53.4 双方均用 WAL 和 `FULL` 的全流程中位数，单位为 ms。

| Easy Agent 连接方式 | 框架 | 物流 | 退款通过 | 退款拒绝 |
| --- | --- | ---: | ---: | ---: |
| 独立调用 | Easy Agent | 12.75 | 24.38 | 22.80 |
| 独立调用对照 | LangGraph | 10.11 | 23.01 | 20.65 |
| 批量会话 | Easy Agent | 6.63 | 13.00 | 12.37 |
| 批量会话对照 | LangGraph | 8.39 | 20.44 | 19.36 |

在常用 SQLite 3.51.2 环境中，Easy Agent 使用 `TRUNCATE`，LangGraph 使用 `WAL`。独立调用的物流耗时改前 9.80 ms、改后 10.31 ms，LangGraph 同组 9.17 ms。退款批准的独立续跑为 7.85 ms，LangGraph 为 3.53 ms。轻节点延迟仍明显受连接生命周期和同步提交影响，宽图的增量收益不能推到三五个节点的工单。 [复现脚本](../tests/evidence/archive/2026-11-21/incremental-storage/benchmark.py) · [SQLite 日志模式](https://sqlite.org/pragma.html#pragma_journal_mode)

### 回归

Python 3.10 和 3.13 各通过 310 项确定性测试。包含 8 个场景和 21 次真实模型请求的联合回归用时 24.25 秒，凭据保护、资源退出和 50 个源码指纹均核对通过。SQLite 3.53.4 另通过 34 项持久化测试，独立进程用新版打开上一轮生成的待审批库，完成续跑、分叉并读取混合格式日志。 [联合回归](../tests/evidence/archive/2026-11-21/incremental-storage-final/api-round.json) · [Python 3.13](../tests/evidence/archive/2026-11-21/incremental-storage-final/python313-tests.txt) · [新版 SQLite](../tests/evidence/archive/2026-11-21/incremental-storage-final/sqlite353-tests.txt) · [旧库兼容](../tests/evidence/archive/2026-11-21/incremental-storage-final/compatibility.txt)

## 早期运行时优化

优化后，默认环境的八路持久化 I/O 从 **600.72 ms 降到 149.22 ms**。有长短分支的 DAG 在两种 SQLite 环境下均快于本次 LangGraph `sync` 对照。三组轻节点工单的端到端耗时均下降，LangGraph 在这些工单上仍明显更快。

## 落实的优化

| 路径 | 实现与作用 |
| --- | --- |
| SQLite 连接与提交 | 登记和分叉各复用一条连接，续跑经 RunStore 的单写入线程复用连接。`with store.session():` 可覆盖一批登记、查询和分叉。合并节点领取与步数预留、审批决定与续跑确认，跳过内容和事件均未变化的检查点写入。 [RunStore](../easy_agent/run_store.py) · [续跑](../easy_agent/_durable.py) |
| 数据与日志 | 每个检查点只序列化本次新增的 `Info`，同一续跑内复用已读记录。节点交付和发布共享不可变载荷及摘要，分别保留来源和 ID。内存图的 JSONL 审计在本次运行内只打开一次追加文件。 [Info](../easy_agent/info.py) · [事件](../easy_agent/events.py) |
| 编译与调度 | 复用同一图的拓扑和适用的持久化指纹，编辑后重建，账户、权限及额度继续按次验证。汇合来源用集合索引，重试用最小堆，异步 DAG 可用 `schedule="critical_path"` 按最长剩余路径的节点数调度。 [编译](../easy_agent/_compiler.py) · [调度](../easy_agent/graph.py) |
| 有界持久化并发 | SQLite 续跑遵循 `max_concurrency` 和 `max_parallelism`。业务调用前等待预算提交确认，后继可在各自前驱提交后启动。遇到审批先收束已启动的工作。进程异常退出后保留已提交输出，在途尝试记录为 `INTERRUPTED`。 [续跑](../easy_agent/_durable.py) · [并发回归](../tests/test_durable_runs.py) |
| HTTP | 同一运行中，相同账户及端点复用一个 HTTPX 客户端，供不同模型节点、重试和工具续轮共享，暂停或结束时关闭。 [模型客户端](../easy_agent/_api.py) |

持久化使用 `synchronous=FULL`。修复 WAL-reset 缺陷的 SQLite 可为新库自动启用 WAL，已有库沿用其日志模式。本机常用环境是 SQLite 3.51.2，新版实测在独立进程加载 3.53.4。 [SQLite WAL 版本说明](https://sqlite.org/wal.html#the_wal_reset_bug)

## 相对 LangGraph 的运行结果

本机 Intel Core Ultra 7 356H，Windows，Python 3.10.20，LangGraph 1.2.24 和 SQLite 检查点插件 3.1.3。两边运行相同业务，使用独立 SQLite 文件并等待同步检查点提交，预热一次、交替执行五次。以下为端到端中位数，单位均为 ms。

| 场景 | Easy Agent 改前 | Easy Agent 改后 | LangGraph | SQLite |
| --- | ---: | ---: | ---: | --- |
| 物流工单 | 68.83 | 50.83 | 7.83 | 3.51.2 |
| 退款审批通过 | 121.71 | 110.83 | 22.76 | 3.51.2 |
| 退款审批拒绝 | 112.51 | 96.21 | 19.64 | 3.51.2 |
| 八个独立 I/O 节点，每个等待 40 ms，最多并发 4 个 | 600.72 | 149.22 | 110.63 | 3.51.2 |
| 两路长短分支，各自输出，最多并发 2 个 | 445.68 | 293.12 | 354.26 | 3.51.2 |
| 退款审批通过，新库启用 WAL | 122.02 | 66.44 | 23.79 | 3.53.4 |
| 八个独立 I/O 节点，新库启用 WAL | 602.05 | 129.21 | 120.38 | 3.53.4 |
| 两路长短分支，新库启用 WAL | 486.35 | 230.97 | 312.71 | 3.53.4 |

- **长短分支是已测到的领先场景。** 一路等待 150 ms，另一路依次执行四个 40 ms 的节点。当前 Easy Agent 在约 118 ms 启动四节点链上的第二步，LangGraph 在约 185 ms 启动。Easy Agent 的后继只等待自身前驱提交，LangGraph 的 Pregel 执行等待该超步的节点完成。该用例在两种 SQLite 环境下分别少用 **17.3%** 和 **26.1%** 的时间。 [并发原始数据](../tests/evidence/archive/2026-11-21/runtime-performance/profile-after.json) · [WAL 数据](../tests/evidence/archive/2026-11-21/runtime-performance/profile-after-wal.json) · [LangGraph 执行模型](https://docs.langchain.com/oss/python/langgraph/pregel#overview)
- **轻节点工单仍受持久化开销制约。** 工单包含资料整理，审批由脚本立即提交，模型请求数为零。批准场景在默认环境的续跑从 38.57 降到 22.65 ms，重放从 34.44 降到 24.13 ms，改稿分叉从 35.05 增到 44.77 ms。在新版 WAL 环境，改稿分叉为 17.18 ms，同版改前为 25.94 ms。审批暂停、批准或拒绝、重放和改稿均校验业务输出。 [改前](../tests/evidence/archive/2026-11-21/runtime-performance/comparison-before.txt) · [改后](../tests/evidence/archive/2026-11-21/runtime-performance/comparison-after.txt) · [新版改前](../tests/evidence/archive/2026-11-21/runtime-performance/comparison-before-fixed.txt) · [新版改后](../tests/evidence/archive/2026-11-21/runtime-performance/comparison-after-wal.txt)

## 减少的开销

| 在同一测试中的计数或耗时 | 改前 | 改后 |
| --- | ---: | ---: |
| 退款批准及读历史、重放和分叉的主库打开次数 | 65 | 8 |
| 同一路径的 SQLite 事务提交次数 | 31 | 24 |
| 同一路径的 `Info.to_dict` 次数 | 41 | 19 |
| 同一路径的 JSONL 追加文件打开次数 | 16 | 1 |
| 1024 节点链拓扑改动后的首次校验 | 12.43 ms | 13.54 ms |
| 1024 节点链复用拓扑时的校验 | 12.14 ms | 7.71 ms |
| 两槽 DAG 采用默认 FIFO 或关键路径优先 | 246.11 ms（当前 FIFO） | 125.96 ms（当前关键路径优先） |

批量连接会话的收益取决于 SQLite 和磁盘状态。独立的 15 样本会话实验中，默认环境退款批准由 86.92 ms 降到 79.09 ms，新版 WAL 环境由 101.06 ms 降到 81.31 ms。 [改前计数](../tests/evidence/archive/2026-11-21/runtime-performance/profile-before.json) · [改后计数](../tests/evidence/archive/2026-11-21/runtime-performance/profile-after.json)

## PyTorch CUDA 节点

`TensorSearch` 在进入计时前把 65,536 个 256 维向量放到设备上。一次普通 `Graph.run` 批量检索 32 条查询，执行矩阵乘法与 `topk`，结果回到 CPU 后封装成 `Info`。预热一次后采样五次，RTX 5060 Laptop GPU 中位数 **6.56 ms**，16 线程 CPU 中位数 **11.45 ms**，返回的匹配项一致。PyTorch 是示例的可选依赖，加速范围是节点内的本地张量计算。 [CUDA 示例](../examples/torch_node.py) · [原始输出](../tests/evidence/archive/2026-11-21/runtime-performance/gpu.txt) · [PyTorch CUDA 执行语义](https://docs.pytorch.org/docs/stable/notes/cuda.html)

```powershell
python -X utf8 -m examples.compare_ticket
python -X utf8 tests/evidence/archive/2026-11-21/runtime-performance/benchmark.py .
python -X utf8 -m examples.torch_node
```

## 回归结果与任务耗时

- Python 3.10 与 3.13 各通过 295 项确定性测试。联合入口的 8 个真实模型场景共 21 次请求全部通过，整个联合入口用时 26.64 秒。
- SQLite 3.53.4 的 21 项持久化测试全部通过，覆盖并行分支中断、审批前收束、提交取消和事务回滚。独立进程还验证了顺序模式下新旧实现互读待审批检查点并完成续跑。 [回归与日志模式](../tests/evidence/archive/2026-11-21/runtime-performance/validation.json) · [兼容性](../tests/evidence/archive/2026-11-21/runtime-performance/compatibility.txt)
- 本次任务从北京时间 12:51:43 到 13:24:36，共 **32 分 53 秒**，包含实现、对照实验、回归和归档。

## 检查点合并复测

参考 LangGraph 将节点待写入和历史快照分别组织的思路，Easy Agent 先收集本轮待写入，再把节点结果、后继领取和逻辑历史放入同一事务。启动并入首次领取，末节点结果并入最终发布。内置模型、无输入 Schema 的显式工具及同一轮并行领取可合并预算预留，自定义业务回调仍需先获得领取确认。批量 `RunStore.session()` 还复用同步事件循环和写入线程。 [LangGraph 待写入](https://docs.langchain.com/oss/python/langgraph/checkpointers#super-steps) · [合并设计](issues.md#检查点合并设计)

改前为上一轮优化后的源码。工单复用同一业务逻辑，LangGraph 1.2.24 用 `durability="sync"`。SQLite 3.51.2 环境下 Easy Agent 用 `DELETE`，LangGraph 用 `WAL`。SQLite 3.53.4 环境下双方均用 `WAL`。每组预热两次、交替采样十五次，表中是从资料整理到流程结束的中位数，单位为 ms。事务数来自 SQLite `COMMIT` 计数，重放与分叉单独计算。

| 环境及场景 | Easy Agent 改前 | Easy Agent 改后 | LangGraph | Easy Agent 主流程事务 |
| --- | ---: | ---: | ---: | ---: |
| SQLite 3.51.2 默认 · 物流 | 59.26 | 43.91 | 10.42 | 9 → 5 |
| SQLite 3.51.2 默认 · 批准 | 92.93 | 70.16 | 23.16 | 16 → 7 |
| SQLite 3.51.2 默认 · 拒绝 | 89.65 | 80.11 | 21.87 | 16 → 7 |
| SQLite 3.53.4 WAL 会话 · 物流 | 26.83 | 31.06 | 8.91 | 9 → 5 |
| SQLite 3.53.4 WAL 会话 · 批准 | 37.33 | 22.99 | 23.45 | 16 → 7 |
| SQLite 3.53.4 WAL 会话 · 拒绝 | 35.00 | 39.92 | 21.60 | 16 → 7 |

新版 WAL 会话中，物流首轮从 21.34 ms 降到 12.19 ms，批准续跑从 12.43 ms 降到 6.37 ms。端到端还包含资料图，物流和拒绝的资料整理耗时上升，导致这两组端到端中位数增加。退款批准连同读历史、重放和分叉的事务总数从 24 降到 12。 [默认改前](../tests/evidence/archive/2026-11-21/checkpoint-batching/before.json) · [默认改后](../tests/evidence/archive/2026-11-21/checkpoint-batching/after.json) · [WAL 改前](../tests/evidence/archive/2026-11-21/checkpoint-batching/before-wal.json) · [WAL 改后](../tests/evidence/archive/2026-11-21/checkpoint-batching/after-wal.json) · [计数脚本](../tests/evidence/archive/2026-11-21/checkpoint-batching/benchmark.py)

Python 3.10 和 3.13 各通过 300 项测试，真实模型的 8 个场景和 21 次请求通过。SQLite 3.53.4 的 26 项持久化测试通过，新旧实现互续同一待审批工单通过。[联合回归](../tests/evidence/archive/2026-11-21/checkpoint-batching/validation.json)

## 本地执行内核复测

- **同步顺序执行。** 仅含同步回调、内置审批和普通类型校验的图复用调用线程的事件循环。协调器直接等待有时限保护的工作线程，去掉每节点的两层异步任务和完成队列往返。SQLite 提交直接在调用线程完成，JSONL 日志一次打开即创建并写入。 [调度](../easy_agent/graph.py) · [续跑](../easy_agent/_durable.py)
- **登记与推进。** `Graph.run(inputs, store=store)` 将登记放入首个事务。标记 `replay_safe=True` 的顺序纯计算节点可合并检查点，崩溃时允许从最近提交重算。同一工单的模型与工具用量仍在外部调用前提交，检查点历史经同一事务保存。 [用法](../GUIDE.md) · [恢复设计](issues.md#本地顺序执行优化)
- **SQLite。** 旧版 SQLite 的回滚连接从 `DELETE` 改用 `TRUNCATE`，事务完成时把日志截断为零。新版库的 WAL 两边按原设置对比，两类连接都用 `synchronous=FULL`。 [SQLite 日志模式](https://sqlite.org/pragma.html#pragma_journal_mode)

同一工单使用 25 次采样，重新运行上一轮源码取得改前基线。表中为端到端中位数，单位为 ms。直接入口同时启用纯计算重放，LangGraph 一列来自该组对应的 `durability="sync"` 对照。

| 场景 | 两阶段改前 | 两阶段改后 | 直接入口＋纯计算重放 | LangGraph | Easy Agent 事务数 |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite 3.51.2 · 物流 | 77.54 | 49.65 | 18.17 | 16.09 | 5 → 1 |
| SQLite 3.51.2 · 批准 | 99.82 | 66.03 | 43.51 | 41.09 | 7 → 3 |
| SQLite 3.51.2 · 拒绝 | 89.30 | 57.16 | 42.28 | 39.53 | 7 → 3 |
| SQLite 3.53.4 WAL · 物流 | 58.39 | 41.82 | 22.23 | 16.02 | 5 → 1 |
| SQLite 3.53.4 WAL · 批准 | 70.21 | 54.18 | 41.03 | 36.15 | 7 → 3 |
| SQLite 3.53.4 WAL · 拒绝 | 69.43 | 53.05 | 40.94 | 35.29 | 7 → 3 |

SQLite 3.51.2 的直接入口中，物流持久化首轮为 12.29 ms，LangGraph 为 12.25 ms，端到端还包含资料图。两阶段入口的物流同组对照为 49.65 ms 和 19.54 ms，差距仍有 2.54 倍。 [默认改前](../tests/evidence/archive/2026-11-21/local-kernel/before.json) · [默认改后](../tests/evidence/archive/2026-11-21/local-kernel/after.json) · [WAL 改后](../tests/evidence/archive/2026-11-21/local-kernel/after-wal.json) · [采样脚本](../tests/evidence/archive/2026-11-21/local-kernel/benchmark.py)

`TensorSearch` 将固定形状的矩阵乘法与 `topk` 捕获到同一 CUDA Graph，后续每批只提交一次捕获好的计算。RTX 5060 Laptop GPU 上，经普通 `Graph.run` 的 25 次中位数为 **8.07 ms → 7.45 ms**，4 组查询的匹配结果逐一相等。计时包含输入传输和结果回到 CPU，捕获与预热在计时前完成。 [PyTorch CUDA Graph](https://docs.pytorch.org/docs/main/notes/cuda.html#cuda-graphs) · [实测](../tests/evidence/archive/2026-11-21/local-kernel/gpu-capture.txt)

```powershell
python -X utf8 -m examples.compare_ticket --direct --replay-safe
python -X utf8 -m examples.torch_node --capture
```

Python 3.10 和 3.13 各通过 305 项确定性测试，真实模型的 8 个场景和 21 次请求通过。SQLite 3.53.4 的 31 项持久化测试通过，前后版本可互续默认节点配置的待审批工单。 [联合回归](../tests/evidence/archive/2026-11-21/local-kernel/validation.json) · [跨版本结果](../tests/evidence/archive/2026-11-21/local-kernel/compatibility.txt)
