# Easy Agent 使用指南

本指南实现一个客服工单流程。客户反映包裹多日未更新并申请退款，程序先从客户描述和跟进记录里提取事实与待确认项，再按工单类别生成草稿，人工批准后返回可发送标记。物流查询复用同一套流程。

## 准备工单与模型账户

在仓库根目录用 Python 3.10 或以上版本执行 `python -m pip install -e .`。在仓库外的 `../model.env` 中填写 `LLM_MODEL_ID`、`LLM_BASE_URL` 和 `LLM_API_KEY`，示例通过内置的 DeepSeek 非流式适配器调用模型。

从准备数据到暂停审批的 Python 代码按顺序可以组成一个脚本。仓库里的[完整示例](examples/ticket_review.py)还提供启动和重开命令。

```python
from pathlib import Path

from easy_agent import Graph, HubNode, Info, Node, RunStore, Tool

ENV_FILE = Path("../model.env")
WORK_DIR = Path(".easy_agent/ticket_review")
LOG_DIR = WORK_DIR / "logs"

TICKET = {
    "ticket_id": "S-1042",
    "category": "refund",
    "message": "包裹三天没有更新，我想申请退款。",
}
HISTORY = "周二显示已出库，周五仍无配送更新，客户尚未提供订单号。"
```

节点间传递 `Info`，它把业务数据和来源记录一起保存。用 `Info("客户描述")` 封装文本，用 `Info({"category": "refund"})` 封装字典，分别通过 `.text` 和 `.get("category")` 取值。`.data` 返回只读数据，字典键使用字符串，修改业务数据时构造新的 `Info`。

## 定义节点

### 用 Python 校验和筛选数据

继承 `Node` 并实现 `process(info)`，这里的 `info` 是完整的 `Info` 对象，方法可以用 `def` 或 `async def`，返回值也必须是 `Info`。`input_schema=dict` 和 `output_schema=dict` 检查输入和输出的数据类型，工单必填字段与取值约束由 `ValidateTicket` 校验。

```python
class Keep(Node):
    def process(self, info):
        return info


class ValidateTicket(Node):
    def process(self, info):
        if info.get("category") not in ("shipping", "refund"):
            raise ValueError("工单分类须为 shipping 或 refund")
        for key in ("ticket_id", "message", "facts", "missing"):
            value = info.get(key)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{key} 须为非空文本")
        return info


class SelectEvidence(Node):
    def process(self, info):
        return Info({"facts": info.get("facts"), "missing": info.get("missing")})


intake = ValidateTicket(input_schema=dict, output_schema=dict)
select_evidence = SelectEvidence(input_schema=dict, output_schema=dict)
```

`Keep` 原样传递输入。资料整理图的 `customer` 和 `history` 分别接收两份原文，`facts` 和 `missing` 分别接住整理结果，退款子图另用一个 `Keep` 接收整份工单。

### 用 HubNode 整理两份文本

```python
customer, history = Keep(), Keep()
facts, missing = Keep(), Keep()
refund_entry = Keep()

hub = HubNode(
    input_count=2,
    output_count=2,
    input_keys=["customer", "history"],
    rules=[
        "提取客户陈述和已核实的处理事实。",
        "列出回复前仍需确认的资料。",
    ],
    max_output_tokens=384,
)
```

`HubNode` 等输入到齐后，用一次模型调用处理两份资料，`max_output_tokens=384` 限制整份响应，框架从中解析出两个非空文本。`input_count` 等于 `input_keys` 的长度，输入端口用 `hub.inputs["customer"]` 这样的键引用。`output_count` 等于 `rules` 的长度，`hub.outputs[0]` 对应第一条提取事实的规则，`hub.outputs[1]` 对应第二条列待确认项的规则。

### 定义客服规则工具

物流草稿把 `policy_for` 作为模型可调用的函数，退款子图则把 `LoadPolicy` 当作固定执行的节点。两者读取同一份规则。

```python
POLICIES = {
    "shipping": "先核对订单号和物流记录，确认后再告知预计到达时间。",
    "refund": "先核对订单号、配送状态和退款资格，再告知可用的处理办法。",
}


def policy_for(kind: str) -> str:
    """Read the support policy for shipping or refund."""
    return POLICIES[kind]


class LoadPolicy(Tool):
    def process(self, info):
        return Info(policy_for(info.get("category")))


load_policy = LoadPolicy(
    tool_name="load_policy",
    description="读取本地客服规则",
    side_effect=False,
    required_permissions={"policy:read"},
    input_schema=dict,
    output_schema=str,
)
```

函数工具的参数写类型标注，框架据此生成模型可调用的描述，返回值使用 JSON 兼容数据。`Tool` 同样通过 `process(info)` 接收和返回 `Info`，用 `tool_name` 指定授权及日志中使用的名称，用 `description` 说明用途。当前工具须为 `side_effect=False`，声明的 `required_permissions` 由顶层图授权。

### 用自然语言定义草稿节点

```python
shipping = Node(
    "先用 policy_for 查询 shipping 规则，再根据工单资料写物流回复草稿。",
    tools=[policy_for],
    input_schema=dict,
    output_schema=str,
)

refund_draft = Node(
    "结合 refund.policy 的退款规则和 refund.evidence 的资料写回复草稿。"
    "说明待核实项，保留退款资格待确认的状态。",
    input_schema=dict,
    output_schema=str,
    temperature=0.2,
    max_output_tokens=256,
)
```

`Node("任务说明")` 自动把自然语言拼进系统提示，运行时的工单单独作为用户消息传入。需要自写系统提示时可用 `Node(prompt="按客服模板起草回复。", role="客服草拟员")`，`task` 与 `prompt` 二选一，`role` 会加在提示开头。

`tools=[policy_for]` 向物流模型开放查询函数，模型发起符合授权和参数约束的请求后，框架执行函数并把结果回填给模型。两个草稿节点都接收字典并返回文本，退款节点读取的 `refund.policy`、`refund.evidence` 来自下一节的两条汇入边。退款节点单独设置 `temperature=0.2` 和 `max_output_tokens=256`，用于覆盖处理图的模型默认值。

### 定义审批及最终输出

```python
review = Node(approval_permission="ticket:approve", approval_expires_in=3600)


class Finalize(Node):
    def process(self, info):
        decision = info.get("decision")
        return Info({
            "decision": decision,
            "draft": info.get("input"),
            "ready_to_send": decision == "approved",
        })


finish = Finalize(input_schema=dict, output_schema=dict)
```

审批节点接收草稿，等有 `ticket:approve` 权限的人确认，等待时限为 `3600` 秒。恢复时它返回字典，`decision` 取值为 `approved`、`rejected` 或 `expired`，`input` 是原草稿。`Finalize` 把决定和草稿交给业务应用，只有批准时才将 `ready_to_send` 置为真。

## 把节点组织成图

```mermaid
flowchart TD
    customer -->|customer| hub
    history -->|history| hub
    hub -->|输出 0| facts
    hub -->|输出 1| missing
    facts -.-> ticket_data[应用组装工单]
    missing -.-> ticket_data
    ticket_data -.-> intake
    intake -->|shipping| shipping
    intake -->|refund| refund[refund 子图]
    shipping --> review
    refund --> review
    review --> finish
```

### 资料整理图有两个入口和两个出口

```python
materials = Graph(
    name="ticket_materials",
    env_file=ENV_FILE,
    execution="async",
    max_concurrency=2,
    timeout=30,
    max_attempts=1,
    log_dir=LOG_DIR,
)

materials.involve(
    nodes=[customer, history, hub, facts, missing],
    relations=[
        (customer, hub.inputs["customer"]),
        (history, hub.inputs["history"]),
        (hub.outputs[0], facts),
        (hub.outputs[1], missing),
    ],
    start=[customer, history],
    end=[facts, missing],
)
```

`Graph.involve()` 在空图上一次注册 `nodes`、连接 `relations` 并声明边界。每条普通边写成 `(来源节点, 目标节点)`，连接 Hub 时写明端口且各端口接一次。`start` 决定输入列表的顺序，`end` 决定返回列表的顺序，所以调用时先给客户描述、再给跟进记录，取结果时先取事实、再取待确认项。

`HubNode` 适用于固定无环连线。这里把整理图独立运行，拿到的两份结果再由应用装入处理图的工单。

### 退款子图先分发工单，再汇入草稿

```python
refund = Graph(name="refund", log_dir=LOG_DIR)
refund.ticket = refund_entry
refund.policy = load_policy
refund.evidence = select_evidence
refund.draft = refund_draft

refund.ticket.send_to(refund.policy, refund.evidence)
refund.policy.send_to(refund.draft)
refund.evidence.send_to(refund.draft)
```

将节点赋给图的属性即可为节点命名，`send_to(*targets)` 将同一份工单交给所有目标。草稿节点等规则和资料两路都到齐后收到一个字典，键为子图中的完整节点名 `refund.policy` 和 `refund.evidence`，对应值分别是规则文本和 `{"facts": ..., "missing": ...}`。

这里的唯一入口是 `refund.ticket`，唯一出口是 `refund.draft`，可由连线推断。子图嵌入后，外部只连接 `refund`，实际进入它的入口、从它的出口取得草稿，调度、权限与预算由顶层图管理。

### 处理图按类别选路，并把草稿交给审批

```python
workflow = Graph(
    name="ticket_review",
    revision="1",
    env_file=ENV_FILE,
    provider="deepseek",
    timeout=30,
    max_attempts=2,
    temperature=0,
    max_output_tokens=384,
    log_dir=LOG_DIR,
    allowed_tools={"policy_for", "load_policy"},
    allowed_permissions={"policy:read"},
)

workflow.involve(
    nodes=[intake, shipping, refund, review, finish],
    relations=[(shipping, review), (refund, review)],
    start=[intake],
    end=[finish],
    routes={
        intake: {
            "field": "category",
            "cases": {"shipping": shipping, "refund": refund},
        },
        review: {
            "field": "decision",
            "cases": {"approved": finish, "rejected": finish, "expired": finish},
        },
    },
)
```

`routes` 从指定节点的输出字典读取 `field`，按 `cases` 选择一个下游，分支键须为同一类型的字符串、整数、浮点数或布尔值。未命中的同类型值可用 `default` 指定去向，缺字段、类型不符或没有匹配且无默认目标会触发 `RoutingError`。物流或退款每次只运行一路，`review` 接到选中路径的草稿，三个审批结果都经 `finish` 返回。

`allowed_tools` 开放两个规则工具，`allowed_permissions` 授权 `LoadPolicy` 声明的 `policy:read`。审批权限 `ticket:approve` 由提交审批的人持有。

### 图级默认值与节点覆盖

| 配置 | 本项目怎么用 |
| --- | --- |
| `env_file`、`provider`、`model`、`base_url`、`api_key_env` | 给图指定账户文件和适配器，模型与地址依次取显式参数、进程环境、账户文件、库默认值。需要单独的模型账户时，给对应的 `Node` 指定自己的 `env_file`，该文件和节点参数需提供完整的模型、地址和密钥。`api_key_env="LLM_API_KEY"` 填的是变量名。 |
| `execution`、`max_concurrency`、`max_parallelism` | 资料图设 `execution="async", max_concurrency=2`，两个入口可以并行，处理图使用默认 `"sequential"`。`Node(max_parallelism=1)` 限制单个节点在一次运行中的并发尝试数。SQLite 续跑也遵循这两个上限。 |
| `schedule` | 根图默认用 `"fifo"` 按就绪顺序执行。异步无环根图可设 `"critical_path"`，并发槽不足时优先启动剩余路径较长的节点，输出顺序由 `end` 决定。 |
| `replay_safe` | 只给可用相同输入重复计算的同步节点设 `True`，例如只校验或格式化字典的节点。顺序持久化图可合并这些节点的检查点，进程中断后会重算尚未提交的批次。读写外部状态、调用服务或有副作用的节点使用默认 `False`。 |
| `timeout`、`max_attempts`、`retry` | `timeout=30` 指每次尝试的时限，`max_attempts=2` 包含首次尝试，遇到适配器识别的瞬态故障可再试一次。旧参数 `retry=1` 与之等价，两者择一。同步回调超时后弃用结果，已启动的线程可能继续运行至退出。 |
| `temperature`、`max_output_tokens`、`input_token_budget` | 处理图设 `0` 和 `384`，退款草稿节点以 `0.2` 和 `256` 覆盖，模型发起工具调用后的续轮共用本次尝试的输出额度。内置适配器的 `input_token_budget` 当前保留默认值 `None`。 |

## 运行工单，暂停等待审批

```python
facts_info, missing_info = materials.run(
    [Info(TICKET["message"]), Info(HISTORY)],
    max_steps=5,
    max_model_requests=1,
    max_tool_calls=0,
)

ticket = Info(
    {**TICKET, "facts": facts_info.text, "missing": missing_info.text},
    schema_id="support.ticket",
    schema_version="1",
    labels={"ticket_id": TICKET["ticket_id"], "materials_run_id": facts_info.run_id},
)

store = RunStore(WORK_DIR / "runs.sqlite3")
state = workflow.run(
    [ticket],
    store=store,
    max_steps=12,
    max_model_requests=3,
    max_tool_calls=2,
)
run_id = state.run_id
print(run_id, state.status)
if state.approval is not None:
    print(state.approval.info.text)
```

`run(inputs)` 执行资料图并返回 `list[Info]`，已有事件循环时用 `await materials.arun(...)`，可用 `max_concurrency=2` 覆盖本次运行的并发上限。把两个输出的文本写回工单，`schema_id` 与 `schema_version` 标识工单的结构版本，`labels` 记录工单号和资料图的运行 ID。

`max_steps` 计节点尝试，整理图的五步对应四个 `Keep` 和一个 `HubNode`。`max_model_requests` 计模型请求，包括工具回填后的续轮，`max_tool_calls` 计实际工具执行。已开始的动作及重试都计入额度，处理图与子图共用额度，模型和工具额度可设 `0` 禁用或设 `None` 不限。

`RunStore` 把运行存入 SQLite。`run(inputs, store=store)` 一次登记并推进，返回含 `run_id` 和 `status` 的 `RunStatus`。若调度器需要先登记再执行，用 `start_run` 取得 ID，随后调用 `resume_run`。

在已有事件循环中，用 `await workflow.arun(inputs, store=store)` 启动，用 `await workflow.aresume_run(run_id, store=store)` 续跑，提交由写入线程完成。草稿待审时返回 `WAITING_APPROVAL`，可退出进程再续跑。同一线程内连续处理多份工单时，把调用放进 `with store.session():` 复用连接，批次结束就关闭会话。

`RunStore(path)` 默认使用 JSON，能读取旧库。在项目根目录执行 `python -m pip install -e ".[fast]"`，即可用 `RunStore(path, codec="msgpack")` 对新写入的 Info 和审计事件使用 MessagePack。读取含 MessagePack 的数据库也需要安装这个扩展。

要直接试跑仓库示例，在根目录执行下列命令，交互会话会保留 `workflow`、`store` 和 `run_id`。

```bash
python -i examples/ticket_review.py
```

默认处理退款工单，改用 `python -i examples/ticket_review.py --category shipping` 可试物流工具分支。

## 提交审批，继续原运行

在原交互会话运行下方代码。若通过仓库示例启动工单，退出后可用 `python -i examples/ticket_review.py 运行ID` 重开。恢复须使用同一个 SQLite 文件、图的 `name` 与 `revision`、图定义和有效配置。

```python
from easy_agent import ApprovalDecision

pending = store.get_run(run_id).approval
assert pending is not None, "该工单当前没有待审批草稿"
print(pending.info.text)

decision = ApprovalDecision(
    approval_id=pending.approval_id,
    digest=pending.digest,
    decision="approved",
    reviewer="demo_operator",
    permissions={"ticket:approve"},
)
result = workflow.resume_run(run_id, store=store, decision=decision)
print(result.status)
print(result.outputs[0].data if result.outputs else result.error_type)
```

`ApprovalRequest` 提供待审草稿、审批 ID、内容摘要和到期时间，`ApprovalDecision` 把决定绑定到该草稿。可传 `approved` 或 `rejected`，正式应用从已认证的身份获取 `reviewer` 和 `permissions`，重复提交同一决定只生效一次。到期后省略 `decision` 调用 `resume_run` 走 `expired` 分支，异步应用使用 `await workflow.aresume_run(...)`。

`store.get_run(run_id)` 返回 `RunStatus`，可查看 `status`、`approval`、已用 `budgets` 和有序的 `outputs`。批准后输出形如 `{"decision": "approved", "draft": "…", "ready_to_send": True}`，拒绝或过期同样结束流程，可发送标记为假。执行失败读 `error_type`，恢复时发现有已领取而未提交的节点尝试会得到 `INTERRUPTED`，此时用 `active_node` 定位节点。

## 从检查点重放或分叉

`store.history(run_id)` 从新到旧返回已提交的 `RunCheckpoint`。用 `next_nodes` 找到要重新执行的节点，`budgets` 显示当时已用额度，`checkpoint_id` 用来选定历史位置。

```python
point = next(item for item in store.history(run_id) if item.status == "WAITING_APPROVAL")
branch = workflow.fork_run(
    run_id, point.checkpoint_id, store=store,
    new_input=Info("请提供订单号，客服会核对配送记录后答复。"),
    advance=True,
)
print(branch.status, branch.approval.info.text)
```

`fork_run(..., advance=True)` 同步登记并推进，返回含新运行 ID 的 `RunStatus`，分支沿用原图版本和检查点的预算。需要稍后执行时，用 `fork_run(...)` 取得新运行 ID，再调用 `resume_run` 或 `await aresume_run`。省略 `new_input` 会原样重放后续步骤，替换输入须选择只有一个待执行节点且尚无审批决定的点，待审时生成新审批请求。

## 查运行记录与调整流程

先用处理图的运行 ID 找到工单及其审批日志，再用工单标签追到资料图的模型请求。下方 `materials` 是上面定义的资料图，在仓库示例的交互会话中可先执行 `materials = build_materials_graph()`。

```python
event = store.logs(run_id=run_id, event_type="InfoConsumed", limit=1)[0]
saved_ticket = store.get_info(run_id, event["info_ids"][0])
material_run_id = saved_ticket.labels["materials_run_id"]

print(saved_ticket.to_dict(include_data=False))
print(store.logs(run_id=run_id, category="audit", limit=10))
print(materials.logs(
    run_id=material_run_id, category="model", event_type="ModelRequestFinished",
))
```

`Info.to_dict(include_data=False)` 只导出元数据，可用 `run_id`、`parent_ids`、`producer_node_id` 和 `content_hash` 追踪来源。资料图的日志写入 `log_dir`，用 `Graph.audit(run_id=...)` 查审计事件，用实际运行图上的 `Node.logs(run_id=...)` 查某个节点。日志还可按 `event_type`、`node_execution_id` 过滤，使用 `offset`、`limit` 分页。

改图前可用 `workflow.validate()` 检查结构，查 `workflow.relations` 看连线，查 `workflow.to_dict()["nodes"]` 看节点定义。想确认校验节点的分流目标，可用 `workflow.start[0].downstreams()`。

下面在示例终端构建版本 `2`，替换物流节点供新工单使用。`node_2` 是 `involve` 登记的第二个节点，`replace_node(..., migrate_edges=True)` 迁移连线，退出 `edit()` 时自动校验，失败会回滚。

```python
revised = build_ticket_graph(revision="2")
with revised.edit():
    revised.replace_node("node_2", Node(
        "用 policy_for 查询 shipping 规则，再写一句话物流回复。",
        tools=[policy_for],
        input_schema=dict,
        output_schema=str,
    ), migrate_edges=True)
```

| 调整 | 接口 |
| --- | --- |
| 改普通边 | 在已挂名的退款子图上，用 `refund.ticket.set_downstreams([refund.policy, refund.evidence])` 设置完整下游列表，用 `remove_downstream(target)` 移除一条边。 |
| 声明等待来源 | 装入父图前，用 `refund.draft.receive(mode="all", sources=[refund.policy, refund.evidence])` 显式声明两路来源，用 `set_receive` 修改、`clear_receive` 清除。 |
| 改条件边 | 对已注册的节点用 `route(field=..., cases=..., default=...)` 声明条件边，用 `set_route` 修改、`clear_route` 清除。单路有界反馈图显式设 `graph.start` 和 `graph.max_steps`，可将 `graph.END` 作为条件出口。 |

`EasyAgentError` 可带 `run_id` 定位运行。`GraphValidationError` 检查结构，`PermissionDeniedError` 检查授权，`ExecutionLimitError` 检查额度，`NodeTimeoutError` 检查尝试时限。

可通过 `Graph.involve()` 装入用 `Component` 声明的单入单出节点组。[当前边界与未决事项](docs/issues.md)
