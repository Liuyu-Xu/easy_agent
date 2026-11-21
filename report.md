# Easy Agent

## 用三个核心类组织可控的 Agent 工作流

**创新大赛答辩稿 · 客服工单案例**

借鉴 PyTorch 的层级组合思路，把业务步骤写成 `Node`，把步骤和子流程组装成 `Graph`，用 `Info` 在节点之间传递可追溯的数据。

---

## S-1042 的真实模型工作流

客户说“包裹三天没有更新，我想申请退款。” `HubNode` 用一次真实模型请求，从客户消息和配送记录提取事实与待确认项。退款子图读取本地规则，由 `Node` 再请求一次模型生成回复草稿。

```mermaid
flowchart LR
    A["客户消息与配送记录"] --> B["HubNode 提取事实和缺项"]
    B --> C["Node 起草退款回复"]
    E["本地 Tool 读取退款规则"] --> C
    C --> D["保存草稿，暂停待审"]
    D -->|批准| F["返回草稿和可发送标记"]
```

实测六次均完成待审与批准续跑。Easy Agent 第二次的待审草稿写道“为便于进一步核实，请您提供订单号”，并保留“您的退款资格暂无法确认”的状态。换机可配置模型后运行新工单，恢复原工单需要原 SQLite 库或一致性备份，以及兼容的图定义和配置。 [模型版工单](examples/ticket_review.py) · [逐次结果](tests/evidence/archive/2026-11-21/ticket-live/comparison.json)

---

## 固定草稿下的本地流程对照

两边共用 Python 函数生成固定草稿，单独衡量编排、审批续跑和本机持久化。两张工单都已三天没有配送更新，主图按工单类型分流。

```mermaid
flowchart LR
    A["工单与物流记录"] --> B["资料整理"]
    B --> C{"按类型分流"}
    C -->|物流查询| D["起草物流回复"]
    C -->|退款申请| E["查询规则并起草"]
    E --> F["人工审批"]
    D --> G["返回草稿与可发送标记"]
    F -->|批准或拒绝| G
```

| 场景 | 两个框架的业务结果 |
| --- | --- |
| S-1043 物流查询 | 直接返回物流草稿，可发送 |
| S-1042 退款批准 | 先暂停等待审批，批准后草稿可发送 |
| S-1042 退款拒绝 | 保留原草稿，可发送标记为假 |

退款批准场景还验证了从历史点重放末步，以及改稿分叉后发起独立审批。 [工单案例](compare.md)

---

## Node 把每个业务步骤写清楚

两边共用起草函数，把物流情况和退款规则拼成回复。LangGraph 将其写入共享状态的 `input` 字段，Easy Agent 封装成文本 `Info` 交给下游。

```python
class RefundDraft(Node):
    def process(self, info):
        return Info(draft_refund(info.data)["input"])
```

换成模型起草时，使用者直接写自然语言任务，框架将任务拼入系统提示词。

```python
draft = Node("参考工单和退款规则，写一段客服回复。")
```

本地计算沿用 `process(info)`，人审节点用 `Node(approval_permission=APPROVE)` 声明。业务逻辑、模型任务和审批边界在节点定义处即可读到。 [节点写法](GUIDE.md#定义节点)

---

## Graph 像 Node 一样嵌入父图

**主图接入退款 Graph，退款 Graph 再接入写作 Graph。** 每层用同一套接口声明成员、连线和边界。

```python
wording = Graph(name="wording")
wording.draft = RefundDraft(replay_safe=True)
refund.involve(
    nodes=[policy, wording],
    relations=[(policy, wording)],
    start=[policy], end=[wording],
)
```

- 主图把退款子图和普通节点一起放进 `nodes=[intake, shipping, refund, review, finish]`。团队可以按业务拆图，接口一致时可替换写作实现，沿用主图连线。
- LangGraph 示例用 `flow.add_node("refund", refund.compile())` 接入子图，沿用共享状态字段。Easy Agent 直接装配 Graph 对象，由根图统一调度、计入预算并记录节点路径。

独立 Graph 支持多入口、多出口，资料整理图收两份 Info、返回两份 Info。Graph 作为节点嵌入父图时，对外各暴露一个入口和出口，内部依然可以分支和汇合。 [资料图](examples/ticket_review.py) · [装配代码](examples/compare_ticket.py) · [LangGraph 子图](https://docs.langchain.com/oss/python/langgraph/use-subgraphs#add-a-subgraph-as-a-node)

---

## Info 让每份产物可追溯

```python
fields, days = materials.run([Info(ticket), Info(tracking)])
```

- **边界明确。** 两份输入、两份输出，按 `start` 和 `end` 的声明顺序对应。工单节点提取类型，物流节点提取未更新天数。
- **产物可查。** `Info` 封装不可变业务数据。框架记录产物来自哪次运行、哪个节点以及哪些上游 `Info`，内容摘要也用于校验审批草稿。
- **对照差异。** LangGraph 工单示例通过 `ticket`、`tracking`、`input` 等字段交接。Easy Agent 从每个节点的输入输出就能看到交接的数据及其来源。

[Info 实现](easy_agent/info.py) · [LangGraph 状态接口](https://docs.langchain.com/oss/python/langgraph/graph-api#state)

---

## 编码清晰度看三处实际写法

| 同一步 | Easy Agent | LangGraph 工单实现 |
| --- | --- | --- |
| 按工单类型分支 | `routes` 直接列 `category` 与目标节点，固定连线写在 `relations` | `category(state)` 取字段，`add_conditional_edges` 注册分支 |
| 暂停并批准 | 从 `RunStatus.approval` 取待审草稿，用 `ApprovalDecision` 调用 `resume_run` | 节点调用 `interrupt()` 暂停，应用读取 `__interrupt__`，再用 `Command(resume=...)` 传回决定 |
| 改稿后再次送审 | `fork_run(..., new_input=Info(草稿), advance=True)` 新建分支并推进 | `update_state` 写入改稿，再用 `invoke` 运行分支 |

对象引用直接对应图上的节点。审批、重放和改稿各有明确的调用入口，读代码时能定位分支和改动范围。 [逐步代码对照](compare.md)

---

## 设计取舍落实到工单上

| 设计思想 | 工单中的做法 |
| --- | --- |
| **简易** | 自然语言定义模型任务。普通节点与子图采用同一套装配写法，父图按业务分层阅读。 |
| **安全** | `refund_policy` 须在工具白名单中，并要求 `policy:read`。框架核对审批 ID、草稿摘要和审批权限。 |
| **轻便** | 默认直接依赖只有 `httpx` 和 `python-dotenv`。本机持久化使用标准库 SQLite，已声明可重放的纯计算可合并提交。 |
| **可操控** | 用 `max_steps`、`max_model_requests`、`max_tool_calls` 控制单次运行。暂停后可继续原运行，也能从历史点开独立分支。 |

在工单实验中，物流首轮由五次同步提交合并为一次。退款规则工具与审批仍有持久化边界。 [SQL 计数与性能报告](docs/runtime-performance.md#工单默认入口与分叉复测)

---

## 真实模型端到端实测

| S-1042 退款批准，用时中位数 | Easy Agent | LangGraph |
| --- | ---: | ---: |
| 整理资料到批准完成 | 3.59 秒 | 2.56 秒 |
| 两次模型 HTTP 请求 | 3.33 秒 | 2.40 秒 |
| HTTP 之外 | 182.04 ms | 164.66 ms |

两边用同一 `deepseek-flash`、提示词和输出上限（整理 384、起草 256 Token），各交替执行三次，合计 12 次真实请求。SQLite 3.51.2 双方均为 TRUNCATE/FULL，预建图并复用存储连接，批准由脚本立即提交。HTTP 用时包含网络与服务端处理，剩余用时包含本地调度、客户端初始化和持久化。三项分别取中位数。

本轮 LangGraph 端到端中位数少用约 1.03 秒，且模型 HTTP 占每次用时的约 93%–95%。草稿独立生成，生成长度会变化，每边三次用于演示本轮真实运行。 [逐次测量与草稿](tests/evidence/archive/2026-11-21/ticket-live/comparison.json) · [对照脚本](tests/evidence/archive/2026-11-21/ticket-live/compare_ticket_model.py)

---

## 固定草稿下，本地流程少用约 31%–41% 时间

| 场景 | Easy Agent | LangGraph | Easy Agent 少用时间 |
| --- | ---: | ---: | ---: |
| 物流查询 | **6.13 ms** | 8.83 ms | 30.6% |
| 退款批准 | **12.32 ms** | 20.89 ms | 41.0% |
| 退款拒绝 | **11.98 ms** | 20.18 ms | 40.6% |

退款批准首轮到待审为 **5.60 对 15.74 ms**。批准后的续跑为 **4.10 对 3.64 ms**，这一阶段 LangGraph 更快。

双方均使用 SQLite 3.53.4 的 WAL 日志和 FULL 同步。LangGraph 版本为 1.2.24，SQLite 检查点插件为 3.1.3。双方预建图并复用连接，预热一次后交替执行 25 次，取中位数。草稿由 Python 函数生成，脚本立即提交审批。用时从资料整理计到原工单完成，重放与分叉另计。 [同条件原始输出](tests/evidence/archive/2026-11-21/ticket-latency/after-wal.txt)

---

## 复现与答辩备查

```bash
python -X utf8 -m examples.compare_ticket
python -X utf8 -m examples.compare_ticket --no-session
```

常用 SQLite 3.51.2 环境的默认批量实测如下，Easy Agent 使用 `TRUNCATE/FULL`，LangGraph 使用 `WAL/FULL`。

| 全流程 | Easy Agent | LangGraph |
| --- | ---: | ---: |
| 物流查询 | 7.47 ms | 9.48 ms |
| 退款批准 | 17.23 ms | 20.41 ms |
| 退款拒绝 | 17.55 ms | 22.19 ms |

`--no-session` 关闭 Easy Agent 的连接复用，物流为 8.80 对 8.59 ms。 [实测口径与分阶段数据](docs/runtime-performance.md#工单默认入口与分叉复测)
