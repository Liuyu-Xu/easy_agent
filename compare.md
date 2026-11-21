# 同一张客服工单，用 Easy Agent 和 LangGraph 怎么写

客户发现包裹三天没更新。客服系统从**工单**取编号和诉求，从**物流记录**取多久没更新，最后生成一段可给客户看的回复。问物流的工单可以直接交付草稿。要求退款的工单要先查退款规则，等人工确认草稿后再决定能否发送。

```python
ticket = {"number": "S-1042", "request": "refund"}
tracking = {"days_without_update": 3}
# 物流查询使用 {"number": "S-1043", "request": "shipping"}
```

最终结果包括 `draft`（回复内容）、`decision`（处理决定）和 `ready_to_send`（是否可以发送）。下面两个程序使用相同输入和固定回复规则，因此可以逐步对照框架负责的工作。[完整示例](examples/compare_ticket.py)

```mermaid
flowchart TD
    T[客服工单] --> A[提取工单号和诉求]
    L[物流记录] --> B[提取停更天数]
    A --> C[合成一份工单资料]
    B --> C
    C --> D[写草稿开头并按诉求分流]
    D -->|问物流| S[写物流回复]
    D -->|要求退款| R
    subgraph REF[退款子图]
        R[读取退款规则] --> W[起草子图]
    end
    W --> H[等人工审批]
    S --> F[返回草稿、决定和可发送标记]
    H -->|批准或拒绝| F
```

## 1. 从两个入口整理两份资料

共用的 `ticket_fields` 把工单的 `number` 和 `request` 提取为 `ticket_id` 和 `category`，`tracking_fields` 把物流记录提取为 `late_days`。

**Easy Agent** 的两个节点分别接收一份 `Info`，输入和输出都按边界列表的顺序排列。

```python
from easy_agent import Graph, Info
from examples.compare_ticket import ReadTicket, ReadTracking

materials = Graph()
materials.ticket = ReadTicket()
materials.tracking = ReadTracking()
materials.start = [materials.ticket, materials.tracking]
materials.end = [materials.ticket, materials.tracking]
fields, days = materials.run([Info(ticket), Info(tracking)])
facts_easy = {**fields.data, **days.data}
```

**LangGraph** 把两份来源装进同一个状态字典。两条 `START` 边启动两个函数，两个函数各写自己的字段，`output_schema` 声明对外输出。

```python
from langgraph.graph import END, START, StateGraph
from examples.compare_ticket import Materials, TicketFacts, ticket_fields, tracking_fields

sources = StateGraph(Materials, output_schema=TicketFacts)
sources.add_node("ticket", ticket_fields)
sources.add_node("tracking", tracking_fields)
sources.add_edge(START, "ticket").add_edge(START, "tracking")
sources.add_edge("ticket", END).add_edge("tracking", END)
facts_langgraph = sources.compile().invoke({"ticket": ticket, "tracking": tracking})
```

**输出与取舍。** Easy Agent 返回两份可独立追踪的 `Info`，内容分别是 `{"ticket_id": "S-1042", "category": "refund"}` 和 `{"late_days": 3}`。LangGraph 返回一个含这三个字段的字典，后续直接读取。Easy Agent 的多入多出也支持用 `HubNode` 为图中间的节点声明固定端口，一次模型调用可整理多份输入并分别输出。[本项目的 Hub 示例](GUIDE.md#资料整理图有两个入口和两个出口) · [LangGraph 输入输出 Schema](https://docs.langchain.com/oss/python/langgraph/graph-api#schema)

## 2. 定义起草节点，把退款流程拆成两层

`prepare` 用工单号和停更天数生成开头。物流用固定查件文案，退款用 `read_policy` 取退款文案，再用 `draft_refund` 把规则和开头拼成草稿。下方 `ReadPolicy` 与 `RefundDraft` 用的就是这两个业务函数。

**Easy Agent** 借鉴 PyTorch 的属性命名方式，用 `wording.draft` 给内层节点命名。`wording` 图在 `refund` 图里充当节点，下一步再把 `refund` 放进客服主图。

```python
from examples.compare_ticket import ReadPolicy, RefundDraft

access = {"allowed_tools": {"refund_policy"}, "allowed_permissions": {"policy:read"}}
wording = Graph(name="wording")
wording.draft = RefundDraft()
policy = ReadPolicy(tool_name="refund_policy", required_permissions={"policy:read"})
refund = Graph(name="refund", **access)
refund.involve(
    nodes=[policy, wording], relations=[(policy, wording)],
    start=[policy], end=[wording],
)
```

**LangGraph** 把内层编译后的图注册到外层。两层使用同一套 `State` 字段，规则节点只写 `policy`，起草节点只写 `input`。

```python
from examples.compare_ticket import State, draft_refund, read_policy

wording_lg = StateGraph(State)
wording_lg.add_node("draft", draft_refund)
wording_lg.add_edge(START, "draft").add_edge("draft", END)
refund_lg = StateGraph(State)
refund_lg.add_sequence([("policy", read_policy), ("wording", wording_lg.compile())])
refund_lg.add_edge(START, "policy").add_edge("wording", END)
```

**输出与取舍。** 两边都得到以“S-1042 包裹已 3 天未更新。”开头的退款草稿。Easy Agent 向下游交付文本 `Info`，日志可定位 `refund.wording.draft`。LangGraph 将草稿保存在共享状态的 `input` 字段。Easy Agent 的根图统一管子图的工具授权和调用额度，`max_tool_calls=0` 时查规则前就会结束，实测工具调用数为零。[子图与权限](easy_agent/graph.py) · [LangGraph 子图](https://docs.langchain.com/oss/python/langgraph/use-subgraphs)

## 3. 根据诉求选路，装配主图

`Prepare` 封装了 `prepare` 的结果和类别，`ShippingDraft` 写物流草稿并给出 `auto`，`Finish` 把草稿和决定整理成最终结果。

**Easy Agent** 在 `routes` 声明读取哪个字段和各值的去向。`review` 是声明式审批节点，批准、拒绝和到期都交给同一个输出节点处理。

```python
from easy_agent import Node
from examples.compare_ticket import Finish, Prepare, ShippingDraft

intake, shipping, finish = Prepare(), ShippingDraft(), Finish()
review = Node(approval_permission="ticket:approve")
flow = Graph(name="ticket_compare", revision="1", **access)
flow.involve(
    nodes=[intake, shipping, refund, review, finish],
    relations=[(shipping, finish), (refund, review)],
    start=[intake], end=[finish],
    routes={
        intake: {"field": "category", "cases": {"shipping": shipping, "refund": refund}},
        review: {"field": "decision", "cases": dict.fromkeys(("approved", "rejected", "expired"), finish)},
    },
)
```

**LangGraph** 让普通 Python 函数计算目标。这里的 `category` 返回 `state["category"]`，`wait_for_review` 返回 `interrupt(state["input"])`，后一函数负责交出待审草稿。

```python
from examples.compare_ticket import category, draft_shipping, finish_reply, prepare, wait_for_review

lg = StateGraph(State)
lg.add_node("intake", prepare)
lg.add_node("shipping", draft_shipping)
lg.add_node("refund", refund_lg.compile())
lg.add_sequence([("review", wait_for_review), ("finish", finish_reply)])
lg.add_edge(START, "intake")
lg.add_conditional_edges("intake", category, {"shipping": "shipping", "refund": "refund"})
lg.add_edge("shipping", "finish").add_edge("refund", "review").add_edge("finish", END)
```

**输出与取舍。** 输入 `shipping` 时两边都进物流节点，`refund` 都进退款子图。单字段分流时 Easy Agent 省一个路由函数。LangGraph 的函数可以组合更多字段来决定路径，也支持按运行时列表分派多项工作。[条件边与动态分发](https://docs.langchain.com/oss/python/langgraph/graph-api-send-command)

## 4. 开始运行，到退款草稿处暂停

**Easy Agent** 先登记运行和额度，再推进到待审。`run_id` 由框架生成，另一个进程打开同一数据库就能查看这笔运行。

```python
from easy_agent import RunStore

store = RunStore("easy.sqlite")
run_id = flow.start_run([Info(facts_easy)], store=store, max_model_requests=0, max_tool_calls=1)
print(store.get_run(run_id).status)  # READY
waiting = flow.resume_run(run_id, store=store)
print(waiting.status, waiting.approval.info.text)
```

**LangGraph** 由调用方指定 `thread_id`，首次 `invoke` 启动并保存检查点。后续可以重开原文件，用同一个线程 ID 接着运行。

```python
from langgraph.checkpoint.sqlite import SqliteSaver

config = {"configurable": {"thread_id": "refund-S-1042"}}
with SqliteSaver.from_conn_string("langgraph.sqlite") as saver:
    graph = lg.compile(checkpointer=saver)
    graph.invoke(facts_langgraph, config, durability="sync")
    snapshot = graph.get_state(config)
    print(snapshot.next, snapshot.interrupts[0].value)
```

| 输出 | Easy Agent | LangGraph |
| --- | --- | --- |
| 工单进度 | `WAITING_APPROVAL` | 下一个节点 `("review",)`，有一条中断 |
| 待审内容 | `waiting.approval` 提供草稿、审批 ID、摘要 | `snapshot.interrupts[0]` 提供中断 ID 和草稿 |

两边的草稿相同，先查规则一次，再起草一次。Easy Agent 有独立的登记和推进接口，便于把接单与执行交给不同进程。[本项目运行接口](easy_agent/graph.py) · [LangGraph 检查点](https://docs.langchain.com/oss/python/langgraph/checkpointers)

## 5. 提交人工决定，拿到结果

**Easy Agent** 把审批权限和原草稿摘要放进回执，框架核对后续跑。`tester` 是示例审批人，正式业务从登录身份取得审批人和权限。

```python
from easy_agent import ApprovalDecision

store = RunStore("easy.sqlite")
pending = store.get_run(run_id).approval
answer = ApprovalDecision(pending.approval_id, pending.digest, "approved", "tester", {"ticket:approve"})
result = flow.resume_run(run_id, store=store, decision=answer)
print(result.status, dict(result.outputs[0].data))
```

**LangGraph** 把回执交回中断节点。该节点从头执行，并把 `interrupt` 返回的审批字段合并到状态。

```python
from langgraph.types import Command

with SqliteSaver.from_conn_string("langgraph.sqlite") as saver:
    graph = lg.compile(checkpointer=saver)
    pending_lg = graph.get_state(config).interrupts[0]
    answer_lg = {"decision": "approved", "reviewer": "tester"}
    result_lg = graph.invoke(Command(resume={pending_lg.id: answer_lg}), config, durability="sync")
print(result_lg["result"])
```

两边的**业务输出**完全相同，Easy Agent 输出在 `result.outputs[0].data`，LangGraph 输出在 `result_lg["result"]`。批准退款工单后得到以下结果，拒绝时决定为 `rejected` 且可发送为假。物流工单直接得到 `auto` 且可发送为真。

```json
{
  "draft": "S-1042 包裹已 3 天未更新。请提供订单号，我们会核对配送状态和退款资格，核实后告知结果。",
  "decision": "approved",
  "ready_to_send": true
}
```

**安全上的区别。** 两边续跑都复用前面完成的草稿。Easy Agent 对审批权限和摘要做内置校验，实测缺权限和摘要不符均被拒绝，重复提交同一决定只写一条审批记录。LangGraph 中断可以携带定制的表单和回执，审批身份、内容校验由应用接入。[Easy Agent 审批](easy_agent/_durable.py) · [LangGraph 中断](https://docs.langchain.com/oss/python/langgraph/interrupts)

## 6. 选一个历史点，重放末步

让共用的 `format_reply` 在人工批准后抛出异常，然后恢复正常函数。要重放的是失败的格式化，前面的查规则、起草和审批结果都可以保留。

**Easy Agent** 从格式化前找一个已提交的检查点，使用 `fork_run` 登记一笔新运行并继续。

```python
history = store.history(run_id)
before_finish = next(point for point in history if point.next_nodes == (flow.end[0].name,))
replay = flow.fork_run(run_id, before_finish.checkpoint_id, store=store, advance=True)
print(replay.status, replay.outputs[0].data)
```

**LangGraph** 可沿线程最新检查点继续失败节点，也能明确选择一个历史点重放。下面的代码选择格式化节点前的检查点。

```python
with SqliteSaver.from_conn_string("langgraph.sqlite") as saver:
    graph = lg.compile(checkpointer=saver)
    history_lg = list(graph.get_state_history(config))
    before_finish_lg = next(point for point in history_lg if point.next == ("finish",))
    replay_lg = graph.invoke(None, before_finish_lg.config, durability="sync")
print(replay_lg["result"])
```

**实测结果。** 原样重放时两边都只执行一次格式化，都得到 `approved` 和 `true`。Easy Agent 的失败记录可继续查询，新运行继承检查点的预算和已用额度，之后的步骤重新执行并计入额度。LangGraph 的 `invoke(None, config)` 允许在原线程的最新状态补跑，使用历史 `config` 则从所选检查点开始。[本项目的重放](easy_agent/_durable.py) · [LangGraph 重放](https://docs.langchain.com/oss/python/langgraph/use-time-travel#replay)

## 7. 在历史点改稿，开一条分支

想比较另一个版本的草稿，就选原先等待审批的位置。下面两边都把待审批文本改成“请先提供订单号，客服会查阅物流和退款记录。”

**Easy Agent** 用同一个 `fork_run` 接口，`new_input` 是下一节点收到的新数据。

```python
alternate = "请先提供订单号，客服会查阅物流和退款记录。"
before_review = next(point for point in history if point.status == "WAITING_APPROVAL")
edited = flow.fork_run(
    run_id, before_review.checkpoint_id, store=store, new_input=Info(alternate), advance=True,
)
print(edited.status, edited.approval.info.text)
```

**LangGraph** 用 `update_state` 从历史点建立修改后的状态，再从对应的检查点执行。

```python
before_review_lg = next(point for point in history_lg if point.next == ("review",))
with SqliteSaver.from_conn_string("langgraph.sqlite") as saver:
    graph = lg.compile(checkpointer=saver)
    edited_config = graph.update_state(before_review_lg.config, {"input": alternate})
    edited_lg = graph.invoke(None, edited_config, durability="sync")
print(edited_lg["__interrupt__"][0].value)
```

**实测结果与取舍。** 两个分支都拿着新草稿等人工审核，原草稿和结果仍可查询。Easy Agent 的分支有独立运行 ID 和审批 ID，旧回执无法批准新草稿。修改输入需选只有一个待执行节点且尚无审批决定的点，已审批的点仍可原样重放。LangGraph 可修改多个状态字段，分支检查点仍在同一个线程历史里。[Easy Agent 分叉规则](GUIDE.md#从检查点重放或分叉) · [LangGraph 分叉](https://docs.langchain.com/oss/python/langgraph/use-time-travel#fork)

## 综合区别

| 维度 | Easy Agent | LangGraph |
| --- | --- | --- |
| 图与数据 | 按 `Info` 交接，可按列表声明多个入口和出口。子 `Graph` 可递归当节点装配，根图统一调度并保存逐节点来源。 | 按状态字段更新。子图可共享字段或在节点里映射数据，并行更新可用 reducer 合并。[状态更新](https://docs.langchain.com/oss/python/langgraph/graph-api#reducers) |
| 运行控制 | 工具权限、模型和工具调用额度与人审回执有内置接口。 | 条件函数、动态分派及回执格式可定制，工具策略可结合上层中间件。[中间件](https://docs.langchain.com/oss/python/langchain/middleware/built-in) |
| 持久化粒度 | 本机 SQLite 保留节点提交历史，嵌套节点也有检查点。`resume_run` 继续原运行，`fork_run` 从历史点登记新运行。 | 父图按超步保存，可为子图启用独立历史。支持多种检查点后端，并可在原线程中重放及分叉。[检查点](https://docs.langchain.com/oss/python/langgraph/checkpointers) · [子图历史](https://docs.langchain.com/oss/python/langgraph/use-time-travel#subgraphs) |
| 模型调用 | `Node("根据工单和退款规则写回复草稿")` 自动生成系统提示，业务数据单独传入。 | 在节点内构造提示并调用选定的模型 SDK，消息、结构化结果和流式交互可按所用集成定制。[流式输出](https://docs.langchain.com/oss/python/langgraph/streaming) |

## 本项目的优势

- **简洁。** 简单路由直接列出字段和去向，自然语言任务一行定义。复杂流程可逐层拆成子图，外层只接这份子图的入口和出口。
- **安全。** 框架集中管理工具白名单、权限、调用额度和审批校验。有副作用的外部业务操作由应用管理，审批和数据来源可追查。
- **轻便。** Easy Agent 的直接运行依赖是 `httpx` 和 `python-dotenv`，持久化、重放和分叉共用标准库 SQLite。这个 LangGraph 对照另安装 SQLite 检查点包。[依赖声明](pyproject.toml) · [LangGraph 检查点](https://docs.langchain.com/oss/python/langgraph/checkpointers)

## 本项目的不足

- **拓扑的限制集中在组合边界。** 根图和固定端口 Hub 支持多入多出，作为父图节点的子图目前需要一个入口和一个出口。带显式出口的条件图要汇入同一出口，循环限于一个有界单路径反馈，运行时按数据量动态派发任务更适合 LangGraph。[编译约束](easy_agent/_compiler.py) · [未决事项](docs/issues.md)
- **持久化的扩展较窄。** 同一运行可在本机并行推进，节点尝试前后的快照经单写入线程提交。历史和运行参数保存到 SQLite，检查点保留策略和多机 Worker 仍待实现，失败后可从已提交历史点开新运行。LangGraph 可选择 Postgres 等后端，支持恢复同一线程的失败后缀。[LangGraph 故障处理](https://docs.langchain.com/oss/python/langgraph/fault-tolerance)
- **模型生态较窄。** 内置是 DeepSeek 非流式适配，普通模型节点返回文本，固定端口 Hub 有自己的结构化输出。多模型、即时消息流和任意结构化模型输出由应用或外部集成负责。[模型适配](easy_agent/_api.py)

## 运行对比实验

终端按三种工单场景并排显示耗时和框架返回形式。例如待审时，Easy Agent 返回 `WAITING_APPROVAL` 和 `ApprovalRequest`，LangGraph 返回 `__interrupt__` 和 `Interrupt`。表下方显示双方校验一致的业务字段和草稿。[完整示例](examples/compare_ticket.py)

默认两边都预建资料图和主图，并在整批工单中复用各自的 SQLite 连接。每组预热一次，再交替执行 25 次，终端显示中位数、SQLite 日志模式和同步级别。流程合计包含资料整理、规则工具和立即提交的审批，重放与改稿分叉单独计时。模型请求数为零。[工单复测](docs/runtime-performance.md#工单默认入口与分叉复测)

```bash
python -m pip install -e . "langgraph==1.2.24" "langgraph-checkpoint-sqlite==3.1.3"
python -X utf8 -m examples.compare_ticket
python -X utf8 -m examples.compare_ticket --no-session
python -X utf8 -m examples.compare_ticket --no-session --no-direct --no-replay-safe --samples 5
```

`--no-session` 单独测量 Easy Agent 每次打开和关闭连接的成本。最后一条命令复现旧脚本的两阶段登记、逐次确认和资料图构建方式，LangGraph 仍用原来的批量连接。
