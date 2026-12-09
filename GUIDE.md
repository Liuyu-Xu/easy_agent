# Easy Agent 使用说明书

本说明书系统介绍如何使用 Easy Agent 编写简单、轻便、安全的 Agent 工作流，涵盖**全部公开 API、参数说明、图示解构与 4 个完整实战案例**。

> 想了解架构理念、与 LangGraph 的深度对比及实测性能数据，请参见 **[README.md](README.md)**。

---

## 目录

- [1. 安装与模型账户配置](#1-安装与模型账户配置)
- [2. 核心概念全景图](#2-核心概念全景图)
- [3. Info：不可变信息载体与血缘追踪](#3-info不可变信息载体与血缘追踪)
- [4. 定义节点：五类开箱即用的执行单元](#4-定义节点五类开箱即用的执行单元)
  - [4.1 Node：自然语言模型节点 / 函数回调节点 / 审批节点](#41-node自然语言模型节点--函数回调节点--审批节点)
  - [4.2 Tool 与函数工具：受控的外部查询能力](#42-tool-与函数工具受控的外部查询能力)
  - [4.3 HubNode：自然语言多通道枢纽节点（含二次检验）](#43-hubnode自然语言多通道枢纽节点含二次检验)
  - [4.4 MapNode：有界并行列表映射节点](#44-mapnode有界并行列表映射节点)
  - [4.5 GraphNode（Graph.as_node）与 Component：一步图转节点](#45-graphnodegraphas_node与-component一步图转节点)
- [5. Graph：编排、路由、校验与原子编辑](#5-graph编排路由校验与原子编辑)
  - [5.1 Graph 配置参数总览](#51-graph-配置参数总览)
  - [5.2 三种建图方式与常见拓扑](#52-三种建图方式与常见拓扑)
  - [5.3 节点连线、路由与汇合 API](#53-节点连线路由与汇合-api)
  - [5.4 校验、自省与原子事务编辑](#54-校验自省与原子事务编辑)
- [6. 运行、预算控制、流式输出与性能加速](#6-运行预算控制流式输出与性能加速)
  - [6.1 同步 / 异步运行与调用预算](#61-同步--异步运行与调用预算)
  - [6.2 流式输出（stream / astream）](#62-流式输出stream--astream)
  - [6.3 连接复用会话（model_session）与计划编译（compile）](#63-连接复用会话model_session与计划编译compile)
- [7. 持久化、人工审批、历史重放与改稿分叉](#7-持久化人工审批历史重放与改稿分叉)
  - [7.1 RunStore 配置与批量会话](#71-runstore-配置与批量会话)
  - [7.2 持久化运行与人工审批闭环](#72-持久化运行与人工审批闭环)
  - [7.3 检查点历史、原样重放与改稿分叉](#73-检查点历史原样重放与改稿分叉)
- [8. 日志审计与异常体系](#8-日志审计与异常体系)
  - [8.1 日志与审计查询](#81-日志与审计查询)
  - [8.2 异常继承树与安全错误处理](#82-异常继承树与安全错误处理)
- [9. 实战 Agent 工作流完整案例](#9-实战-agent-工作流完整案例)
  - [案例一：多源情报并行分析与流式报告生成 Agent](#案例一多源情报并行分析与流式报告生成-agent)
  - [案例二：带工具调用、嵌套子图与人工审批的客服工单 Agent](#案例二带工具调用嵌套子图与人工审批的客服工单-agent)
  - [案例三：带结构化质检与反思循环的自动写作迭代 Agent](#案例三带结构化质检与反思循环的自动写作迭代-agent)
  - [案例四：高吞吐本地编译与持久化批处理流水线](#案例四高吞吐本地编译与持久化批处理流水线)

---

## 1. 安装与模型账户配置

### 1.1 安装

需要 **Python 3.10+**。

```bash
# 基础安装（核心依赖仅 httpx + python-dotenv）
python -m pip install -e .

# 可选加速：安装 ormsgpack 以启用 RunStore(codec="msgpack")
python -m pip install -e ".[fast]"

# 可选校验：安装 pydantic>=2 以支持 Pydantic v2 模型作为 input_schema / output_schema
python -m pip install pydantic
```

### 1.2 模型账户配置规则

出于安全考虑，**API Key 绝不允许以明文参数传入代码**，必须通过环境变量或显式 `env_file` 文件读取。框架支持两套环境变量命名（二选一，不可混用）：

| 含义 | 标准命名（`EASY_AGENT_*`） | 兼容命名（`LLM_*`） |
| --- | --- | --- |
| 适配器类型 | `EASY_AGENT_PROVIDER` | `EASY_AGENT_PROVIDER` |
| 模型名 | `EASY_AGENT_MODEL` | `LLM_MODEL_ID` |
| 接口地址 | `EASY_AGENT_BASE_URL` | `LLM_BASE_URL` |
| API 密钥 | `EASY_AGENT_API_KEY` | `LLM_API_KEY` |

推荐在仓库目录外创建独立的账户文件（例如 `../model.env`）：

```env
LLM_MODEL_ID=deepseek-chat
LLM_BASE_URL=https://api.deepseek.com
LLM_API_KEY=sk-xxxxxxxx
```

- **支持的 `provider`**：
  - `"deepseek"`（默认，发送 `thinking={"type": "disabled"}` 与 JSON 对象约束）；
  - `"openai_compatible"`（标准 OpenAI Chat Completions 协议，结构化输出使用 `response_format={"type": "json_schema", ...}`）。
- **生效优先级**：`节点显式参数` > `子图显式参数` > `根图显式参数` > `进程环境变量` > `env_file` > `库默认值`。
- **独立账户隔离**：给单个 `Node(env_file=...)` 或子图 `Graph(env_file=...)` 单独指定 `env_file` 时，会开启**完全隔离的账户作用域**——不读取进程环境变量、不继承父图账户字段，且必须提供完整的 `model`、`base_url` 与密钥，绝不会把子账户密钥错发往父图端点。
- **代理与网络边界**：默认忽略系统代理（`trust_env=False`），仅允许 HTTPS 地址（HTTP 仅限 `localhost` / `127.0.0.1` / `::1` 本地测试）；确需代理时在 `Graph(trust_env=True)` 显式开启。

---

## 2. 核心概念全景图

Easy Agent 只有 **6 个核心概念**，全部从顶层包导入：

```python
from easy_agent import (
    # 核心编排与数据
    Info, Graph, GraphNode, Component,
    # 节点类型
    Node, Tool, HubNode, MapNode,
    # 持久化与审批
    RunStore, RunStatus, RunCheckpoint, ApprovalRequest, ApprovalDecision,
    # 异常体系
    EasyAgentError, GraphValidationError, OwnershipError, InfoError,
    RoutingError, ResultError, NodeExecutionError, NodeTimeoutError,
    ExecutionLimitError, ConfigurationError, PermissionDeniedError,
    LoggingError, UnsupportedFeatureError,
)
```

```mermaid
flowchart LR
    In["用户输入\n[Info(...), ...]"] --> Start["Graph.start\n有序入口列表"]
    Start --> N1["Node / Tool\n模型 · 函数 · 审批"]
    Start --> H["HubNode\n多通道自然语言枢纽"]
    N1 --> M["MapNode\n有界并行列表映射"]
    H -->|命名/索引端口| GN["GraphNode\nGraph.as_node() 封装子图"]
    M --> End["Graph.end\n有序出口列表"]
    GN --> End
    End --> Out["返回结果\n[Info(...), ...] 或 RunStatus"]
    GN -.事务检查点 / 审批 / 审计.-> Store["RunStore (SQLite)"]
```

---

## 3. Info：不可变信息载体与血缘追踪

节点之间传递的一切数据都封装在 `Info` 中。`Info` 递归冻结业务数据（支持 JSON 兼容类型：`str`、`int`、`float`（须有限值）、`bool`、`None`、`list`/`tuple`、`dict`（键须为 UTF-8 字符串）），确保多分支并行消费同一份数据时绝对线程安全。

### 构造与读取

```python
from easy_agent import Info

# 1. 封装文本
msg = Info("包裹三天未更新，申请退款。")
print(msg.text)          # "包裹三天未更新，申请退款。"
print(msg.data)          # "包裹三天未更新，申请退款。"

# 2. 封装字典 + 业务元标签（用于结构版本标记与跨图追踪）
ticket = Info(
    {"ticket_id": "S-1042", "category": "refund", "items": [1, 2]},
    schema_id="support.ticket",
    schema_version="1",
    labels={"tenant": "cn-east", "source": "web"},
)
print(ticket.get("category"))          # "refund"
print(ticket.get("missing", "N/A"))    # "N/A"
print(ticket.data["items"])            # (1, 2) —— 不可变元组
print(ticket.labels["tenant"])         # "cn-east"
```

### 血缘属性与导出

| 属性 / 方法 | 说明 |
| --- | --- |
| `.data` | 只读业务载荷（字典为 `FrozenDict`，列表为 `tuple`） |
| `.text` | 仅当载荷为 `str` 时返回文本，否则抛 `InfoError` |
| `.get(key, default=None)` | 仅当载荷为字典时按键读取，否则抛 `InfoError` |
| `.id` / `.content_hash` | 唯一标识 UUID / 规范化 JSON 的 SHA-256 摘要（用于审批防篡改） |
| `.parent_ids` / `.origin_kind` | 上游 `Info` ID 元组 / 来源类别（`user`、`node_output`、`join`、`hub_output`、`fork_input`、`graph_output`） |
| `.run_id` / `.producer_node_id` / `.producer_execution_id` | 产出该 `Info` 的运行 ID、节点 ID 与尝试 ID |
| `.schema_id` / `.schema_version` / `.labels` / `.created_at` | 可选业务结构标签与 UTC 创建时间 |
| `.to_dict(include_data=True)` | 导出普通 Python 字典；设 `include_data=False` 仅导出脱敏元数据 |

```python
# 仅导出元数据做日志审计（不泄露业务正文）
meta = ticket.to_dict(include_data=False)
print(meta["content_hash"], meta["parent_ids"], meta["origin_kind"])
```

---

## 4. 定义节点：五类开箱即用的执行单元

```mermaid
flowchart TD
    Base["核心节点体系（日常搭建可零子类继承）"]
    Base --> N1["Node('自然语言任务')\n内置 LLM 对话 / 工具续轮 / 结构化输出"]
    Base --> N2["Node(process=fn)\n同步或异步 Python 函数逻辑"]
    Base --> N3["Node(approval_permission='...')\n持久化人工审批暂停点"]
    Base --> T["Tool(process=fn, tool_name='...')\n受白名单与权限约束的显式工具"]
    Base --> H["HubNode(input_count, output_count, input_keys, rules)\n多输入汇合 + 自然语言多通道拆分"]
    Base --> M["MapNode(mapper, max_concurrency=4)\n列表元素有界并行映射"]
    Base --> G["sub_graph.as_node() → GraphNode\n任意合法 Graph 一步转为节点"]
```

### 4.1 Node：自然语言模型节点 / 函数回调节点 / 审批节点

#### (1) 自然语言 LLM 节点（最常用）

直接传入任务描述字符串 `task`（自动拼装系统提示，输入 `Info` 单独作为用户消息发送），或自定义 `prompt` 与 `role`（`task` 与 `prompt` 二选一）：

```python
from pydantic import BaseModel, ConfigDict
from easy_agent import Node

# 极简自然语言节点
summarizer = Node(
    "将客户反馈压缩为 50 字以内的核心要点。",
    name="summarizer",
    temperature=0.1,
    max_output_tokens=256,
    timeout=30,
    max_attempts=2,          # 总尝试次数（含首次）
)

# 自定义系统提示词 + 角色 + JSON 对象结构化输出
classifier = Node(
    prompt="根据输入内容判断工单分类，只输出包含 category 字段的 JSON。",
    role="资深客服分诊专家",
    input_schema=str,
    output_schema=dict,      # 强制要求模型返回 JSON 对象并本地校验
)

# 使用 Pydantic v2 强类型结构化输出
class ReviewVerdict(BaseModel):
    model_config = ConfigDict(extra="forbid")
    passed: bool
    score: int
    reason: str

reviewer = Node(
    "审查输入草稿是否准确、礼貌，返回评审结果。",
    output_schema=ReviewVerdict,   # 自动导出 JSON Schema 约束并在本地严格校验
    provider="openai_compatible",  # 可按节点覆盖 provider / model / base_url / env_file
)
```

> **Schema 校验规则**：`input_schema` / `output_schema` 支持 `str`、`int`、`float`（接受 `int`/`float`，拒绝 `bool`）、`bool`、`list`、`dict` 以及 Pydantic v2 模型类。校验严格计入当前尝试的 `timeout`。

#### (2) 函数回调节点（零子类继承）

把接收单个 `Info` 并返回 `Info` 的普通同步函数、`async def` 异步函数或可调用对象传给 `Node(process=...)`：

```python
from easy_agent import Info, Node

def validate_ticket(info: Info) -> Info:
    if info.get("category") not in ("shipping", "refund"):
        raise ValueError("不支持的工单类别")
    return info

# replay_safe=True 声明为无副作用纯计算，允许顺序持久化合并检查点与原生直调加速
intake = Node(
    process=validate_ticket,
    name="intake",
    input_schema=dict,
    output_schema=dict,
    replay_safe=True,
)

# 也支持异步函数
async def enrich_async(info: Info) -> Info:
    return Info({**info.data, "enriched": True})

enricher = Node(process=enrich_async)
```

> `process` 与 `task`、`prompt`、`role`、`tools`、`approval_permission` 互斥；构造期立即校验是否可调用且接受单个位置参数。

#### (3) 人工审批节点

```python
review_gate = Node(
    approval_permission="ticket:approve",  # 审批人必须持有的权限名
    approval_expires_in=3600,              # 可选：超时秒数（到期后 resume_run 走 expired 分支）
    name="review_gate",
)
```

审批节点须运行在持久化入口（传入 `RunStore`），且必须声明 `field="decision"`、包含 `approved`、`rejected`、`expired` 三个键的路由。恢复时向下游输出 `Info({"decision": "...", "input": <原待审数据>})`。

#### (4) 自定义子类节点（需要维护私有状态时使用）

当节点内部需要预加载只读权重或 GPU 张量时，可继承 `Node` 并实现 `process(self, info)`。

```python
class PrefixNode(Node):
    def __init__(self, prefix: str, **kwargs):
        super().__init__(**kwargs)
        self.prefix = prefix

    def process(self, info: Info) -> Info:
        return Info(f"{self.prefix}{info.text}")
```

---

### 4.2 Tool 与函数工具：受控的外部查询能力

Easy Agent 支持两种工具形态，**均须在顶层 `Graph` 的 `allowed_tools` 与 `allowed_permissions` 白名单中显式授权**，且当前只允许 `side_effect=False` 的无副作用工具。

#### 形态 A：供 LLM 节点内部自主调用的 Python 函数工具

只需编写带类型标注（支持 `str`、`int`、`float`、`bool`、`list`、`dict` 及 `Optional`/`| None`）与文档字符串的普通函数（同步或异步），挂入 `Node(tools=[...])`：

```python
def query_policy(category: str, region: str | None = None) -> str:
    """按工单类别与地区查询客服处理规范。"""
    return f"[{region or '全国'}] {category} 规范：先核对订单号再答复。"

agent_node = Node(
    "先调用 query_policy 查询规则，再结合工单撰写答复。",
    tools=[query_policy],
    input_schema=dict,
    output_schema=str,
)
```

- 异步图在一轮模型响应中收到多个工具调用时，先批量预留合法调用额度，在 `max_concurrency` 内并发执行，并严格按模型请求的原始顺序回填结果。
- 工具执行抛出的业务异常会被隔离并以固定格式回填给模型，不泄露敏感信息，也不影响额度/超时/日志异常的强终止语义。

#### 形态 B：显式 `Tool` 实例（既可作为图上固定步骤，也可作为 LLM 内部工具）

```python
from easy_agent import Info, Tool

def read_policy(info: Info) -> Info:
    return Info(query_policy(info.get("category")))

load_policy = Tool(
    process=read_policy,
    tool_name="load_policy",
    description="读取本地客服规范",
    side_effect=False,
    required_permissions={"policy:read"},
    input_schema=dict,
    output_schema=str,
)
```

> 同一个 `Tool` 实例不能同时既注册为图节点、又挂在另一个节点的 `tools=[...]` 中。

---

### 4.3 HubNode：自然语言多通道枢纽节点（含二次检验）

`HubNode` 用于在一次 LLM 调用中汇聚多份命名输入，并按自然语言描述同时产出多路独立文本 `Info`。

```mermaid
flowchart LR
    In1["入口 0: customer"] -->|"hub.inputs['customer']"| Hub["HubNode\n(一次模型调用 + 防注入 JSON 契约)"]
    In2["入口 1: history"] -->|"hub.inputs['history']"| Hub
    Hub -->|"hub.outputs['facts']"| Out1["出口 0: 事实摘要 Info"]
    Hub -->|"hub.outputs['missing']"| Out2["出口 1: 待确认项 Info"]
```

```python
from easy_agent import Graph, HubNode, Info

# 1. 推荐写法：命名输出通道（保留 input_count / output_count 二次计数检验！）
hub = HubNode(
    input_count=2,                       # 二次检验：必须等于 len(input_keys)
    output_count=2,                      # 二次检验：必须等于 len(rules)
    input_keys=["customer", "history"],
    rules={
        "facts": "提取客户陈述和已核实的客观处理事实。",
        "missing": "列出答复客户前仍需补充确认的信息。",
    },
    max_output_tokens=384,
)

# 2. 直接用 HubNode 端口作为图的 start / end，零透传占位节点！
materials = Graph(name="materials", env_file="../model.env")
materials.involve(
    nodes={"hub": hub},
    relations=[],
    start=[hub.inputs["customer"], hub.inputs["history"]],
    end=[hub.outputs["facts"], hub.outputs["missing"]],
)

facts_info, missing_info = materials.run([
    Info("包裹三天没更新，我想退款。"),
    Info("周二出库，目前未提供订单号。"),
])
print(facts_info.text)
print(missing_info.text)
```

**关键用法与二次检验约束**：
- **兼容索引模式**：`rules` 也可传 `list[str]`（如 `rules=["描述0", "描述1"]`），输出端通过 `hub.outputs[0]`、`hub.outputs[1]` 访问（模型 JSON 键为 `out_0`、`out_1`）。
- **端口完备性检验**：每个输入端口在「内部入边 ∪ `start`」中恰好绑定 1 次，每个输出端口在「内部出边 ∪ `end`」中恰好绑定 1 次，支持混合边界（如 `start=[preprocess, hub.inputs["history"]]`）。
- **只读自省与更新规则**：支持 `.input_count`、`.output_count`、`.input_keys`、`.output_keys`、`.rules`；运行时禁止修改，空闲时可用 `hub.rules = {"facts": "...", "missing": "..."}` 仅修改自然语言描述（保持端口名与数量不变）。
- **适用范围**：`HubNode` 所在图须为固定无条件 DAG；单入单出的 Hub 子图可通过 `Graph.as_node()` 接入父图条件分支。

---

### 4.4 MapNode：有界并行列表映射节点

`MapNode` 接收列表型 `Info`（`input_schema=list`），以受控并发对每个元素调用同步或异步映射函数（接收 `Info`、返回 `Info`），最终按原始顺序汇总为列表 `Info`（`output_schema=list`）：

```python
import asyncio
from easy_agent import Graph, Info, MapNode

async def score_item(info: Info) -> Info:
    await asyncio.sleep(0.01)
    return Info({"text": info.text, "length": len(info.text)})

mapper = MapNode(score_item, max_concurrency=4, name="score_items", timeout=10)
graph = Graph.chain(mapper, execution="async", max_concurrency=4)

(out,) = graph.run([Info(["条目A", "更长的条目B", "C"])])
print(out.data)
# ({'text': '条目A', 'length': 3}, {'text': '更长的条目B', 'length': 5}, {'text': 'C', 'length': 1})
```

- 实际并发度受 `min(MapNode.max_concurrency, Graph.max_concurrency)` 双重约束。
- `MapNode` 的受管字段（`input_schema`、`output_schema`、`prompt`、`role`、`tools`、`process`）构造后不可篡改。

---

### 4.5 GraphNode（Graph.as_node）与 Component：一步图转节点

#### (1) `graph.as_node(...)` → `GraphNode`（推荐）

任意合法的独立 `Graph`（单入单出或多入多出、含内部 `HubNode`/路由/审批/有界循环）都可以先单独测试，再调用 `as_node()` **一步冻结并转为标准 `Node`**，自动识别并检验输入输出通道：

```mermaid
flowchart LR
    subgraph Sub["独立子图 materials (2 入 2 出)"]
        H["HubNode\ncustomer, history → facts, missing"]
    end

    Sub -->|"materials.as_node(\ninput_count=2, output_count=2)"| GN["GraphNode\n.inputs['customer'|'history']\n.outputs['facts'|'missing']"]

    subgraph Parent["父图 workflow"]
        P1["上游节点 / 父图入口"] --> GN
        GN -->|"facts"| P2["草稿节点"]
        GN -->|"missing"| P3["补采节点"]
    end
```

```python
from easy_agent import Graph, HubNode, Info, Node

# 1. 构造单入单出子图并先独立验证
refund = Graph(name="refund", temperature=0.2)
refund.intake = Node(process=lambda i: i)
refund.policy = Node(process=lambda i: Info("核对订单号与退款资格"))
refund.summary = Node(process=lambda i: Info(i.get("ticket_id")))
refund.draft = Node(process=lambda i: Info(f"{i.get('summary')}: {i.get('policy')}"))
refund.intake.send_to(refund.policy, refund.summary)
refund.policy.send_to(refund.draft)
refund.summary.send_to(refund.draft)

# 转换前可先独立跑测试
assert refund.run([Info({"ticket_id": "S-1"})])[0].text == "S-1: 核对订单号与退款资格"

# 2. 一步转为 GraphNode（自动识别通道 + 可选数量/名称二次检验，转换后源图冻结托管）
refund_node = refund.as_node(input_count=1, output_count=1)
print(refund_node.input_keys, refund_node.output_keys)  # ('intake',) ('draft',)

# 3. 像普通 Node 一样接入父图（支持属性赋值、send_to、route、receive、Graph.chain、replace_node）
parent = Graph(name="main")
parent.intake = Node(process=lambda i: i)
parent.refund = refund_node
parent.finish = Node(process=lambda i: Info({"reply": i.text}))
parent.intake.send_to(parent.refund)
parent.refund.send_to(parent.finish)

print(parent.run([Info({"ticket_id": "S-1042"})])[0].data)
```

**多入多出 `GraphNode` 与通道重命名**：

```python
# 多通道子图转 GraphNode，支持用 input_keys / output_keys 重命名对外通道
multi_node = materials.as_node(
    name="extract",
    input_count=2,
    output_count=2,
    input_keys=["msg", "log"],
    output_keys=["facts", "gaps"],
)

# 在父图中使用与 HubNode 完全一致的端口语法
flow = Graph(env_file="../model.env")
draft_node = Node("根据事实起草回复")
alert_node = Node(process=lambda i: Info(f"待补充：{i.text}"))
flow.involve(
    nodes={"extract": multi_node, "draft": draft_node, "alert": alert_node},
    relations=[
        (multi_node.outputs["facts"], draft_node),
        (multi_node.outputs["gaps"], alert_node),
    ],
    start=[multi_node.inputs["msg"], multi_node.inputs["log"]],
    end=[draft_node, alert_node],
)
```

**`GraphNode` 核心特性一览**：
- **自动识别规则**：按源图有序 `start`/`end` 推断通道名（端口取端口名，多端口重名自动消歧为 `节点名.端口名`；无显式 `end` 的 `Graph.END` 多出口图推断为单通道 `"output"`）。
- **失败不冻结**：检验失败（空图、缺边界、数量不符、子图白名单越权、运行/编辑中）原图保持未冻结状态。
- **嵌套一体化**：编译期递归展开进父图计划，子图内的审批、SQLite 检查点、预算、并发、流式输出、独立 `env_file` 账户与子图显式 `timeout` 全程贯通。
- **聚合日志查询**：`refund_node.logs(run_id=..., store=store, category="node")` 直接聚合查询该子图内全部叶子节点的日志。

#### (2) `Component`（轻量静态节点组）

适合打包一组尚未绑定到任何图的单入单出新鲜节点，装入父图 `involve()`：

```python
from easy_agent import Component, Graph, Info, Node

a = Node(process=lambda i: Info(i.text.strip()))
b = Node(process=lambda i: Info(i.text.upper()))
normalize = Component("normalize", nodes={"strip": a, "upper": b}, relations=[(a, b)], start=a, end=b)

g = Graph.chain(normalize, Node(process=lambda i: Info(f"[{i.text}]")))
print(g.run([Info("  hello  ")])[0].text)  # "[HELLO]"
```

---

## 5. Graph：编排、路由、校验与原子编辑

### 5.1 Graph 配置参数总览

```python
graph = Graph(
    name="ticket_review",             # 工作流名称（持久化设 revision 时必填）
    revision="1",                     # 版本标识（启用 RunStore 持久化时必填）
    env_file="../model.env",          # 模型账户文件路径
    execution="sequential",           # "sequential"（默认）或 "async"
    provider="deepseek",              # "deepseek" 或 "openai_compatible"
    model=None,                       # 显式覆盖模型名
    base_url=None,                    # 显式覆盖接口地址
    api_key_env="LLM_API_KEY",        # 可选：显式指定密钥环境变量名（未指定时自动按 EASY_AGENT_API_KEY / LLM_API_KEY 匹配）
    temperature=0,                    # 默认温度（0～2）
    max_output_tokens=10000,          # 单次尝试最大输出 Token
    timeout=180.0,                    # 单次节点尝试默认超时秒数
    max_attempts=3,                   # 单次节点总尝试次数（含重试）
    max_concurrency=1,                # 异步最大并发节点槽位
    schedule="fifo",                  # "fifo" 或 "critical_path"（仅 async 无环图）
    log_dir=".easy_agent/logs",       # JSONL 日志目录
    audit="jsonl",                    # "jsonl"（默认）| "memory"（最近 16 次，每次 2048 条）| "off"
    inline_replay_safe=False,         # True 时允许同步顺序入口直调无显式 timeout 的 replay_safe 节点
    trust_env=False,                  # 是否允许读取系统 HTTP 代理环境变量
    allowed_tools={"query_policy"},   # 工具白名单
    allowed_permissions={"policy:read"},  # 权限白名单
)
```

### 5.2 三种建图方式与常见拓扑

```mermaid
flowchart LR
    subgraph M1["方式 1：线性快建 Graph.chain"]
        C1["n1"] --> C2["n2"] --> C3["n3"]
    end

    subgraph M2["方式 2：属性挂载 + send_to / route"]
        R1["intake"] -->|shipping| R2["shipping"]
        R1 -->|refund| R3["refund"]
        R2 --> R4["finish"]
        R3 --> R4
    end

    subgraph M3["方式 3：involve 原子装配（多入多出 / 端口）"]
        I1["in_a"] --> P["Hub / GraphNode"]
        I2["in_b"] --> P
        P --> O1["out_1"]
        P --> O2["out_2"]
    end
```

```python
from easy_agent import Graph, Info, Node

# 方式 1：线性流水线一步创建
linear = Graph.chain(
    Node(process=lambda i: Info(i.text.strip()), name="trim"),
    Node(process=lambda i: Info(i.text.upper()), name="upper"),
)

# 方式 2：属性挂载 + 条件路由 + 有界反馈循环（使用 graph.END 退出）
loop = Graph(name="counter")
loop.inc = Node(process=lambda i: Info({"n": i.get("n") + 1}))
loop.start = [loop.inc]
loop.max_steps = 5                                  # 含循环的图必须显式设 max_steps
loop.inc.route(field="n", cases={3: loop.END}, default=loop.inc)
print(loop.run([Info({"n": 0})])[0].get("n"))       # 3

# 方式 3：involve 原子装配（支持列表或命名映射 nodes={"名": 节点}）
a = Node(process=lambda i: Info(i.data + 1))
b = Node(process=lambda i: Info(i.data * 2))
merge = Node(process=lambda i: Info(i.get("left") + i.get("right")))
dag = Graph(execution="async", max_concurrency=2)
dag.involve(
    nodes={"left": a, "right": b, "merge": merge},
    relations=[(a, merge), (b, merge)],
    start=[a, b],
    end=[merge],
)
print(dag.run([Info(10), Info(5)])[0].data)         # 21
```

### 5.3 节点连线、路由与汇合 API

| 接口 | 用途说明 |
| --- | --- |
| `node.send_to(*targets)` | 追加普通下游（传多个目标即并行广播） |
| `node.set_downstreams([t1, t2])` / `node.remove_downstream(t)` | 整体替换或移除普通下游 |
| `node.downstreams()` | 返回当前节点全部下游声明的只读快照 |
| `node.route(field="k", cases={...}, default=...)` | 按输出字典精确字段值单选路由；目标支持同图节点或 `graph.END`；键须同类型（`str`/`int`/`float`/`bool`） |
| `node.set_route(...)` / `node.clear_route()` | 覆盖或清除条件路由 |
| `node.receive(mode="all", sources=[n1, n2])` | 显式声明全量汇合来源（汇合后收到 `Info({"n1": ..., "n2": ...})`） |
| `node.set_receive(...)` / `node.clear_receive()` | 修改或清除汇合声明 |

> **隐式汇合 vs 显式汇合**：在条件图里，若多条**静态互斥**分支汇入同一节点且未写 `receive`，框架自动解包活跃分支的原 `Info`；若显式写了 `receive(mode="all", sources=[...])`，则始终保持 `{来源名: 数据}` 字典格式。

### 5.4 校验、自省与原子事务编辑

```python
graph.validate()                 # 提前执行完整结构与配置校验（不实际调用业务函数或模型）
print(graph.relations)           # 只读拓扑映射：{源节点名: {目标名: (边详情, ...)}}
print(graph.start, graph.end)    # 查看当前声明的入口与出口列表
definition = graph.to_dict()     # 导出脱敏结构定义（绝不包含 API Key）

# 原子事务编辑：退出 with 块时自动 validate()，任何异常都会完整回滚图与所有节点定义
with graph.edit():
    new_node = Node(process=lambda i: Info(i.text + "!"))
    graph.replace_node("upper", new_node, migrate_edges=True)
```

---

## 6. 运行、预算控制、流式输出与性能加速

### 6.1 同步 / 异步运行与调用预算

```python
# 同步运行（graph(inputs) 与 graph.run(inputs) 等价）
outputs = graph.run(
    [Info("输入内容")],
    max_steps=12,           # 最多允许的节点尝试总数
    max_concurrency=4,      # 覆盖本次运行的异步并发槽位
    max_model_requests=3,   # 最多允许的 LLM 请求数（含工具续轮与重试）
    max_tool_calls=2,       # 最多允许的工具执行次数
)

# 已有异步事件循环时必须使用 arun
outputs = await graph.arun([Info("输入内容")], max_steps=12)
```

- 预算在外部调用前即预留；设为 `0` 表示禁止对应动作，设为 `None` 表示不限；超限立即抛 `ExecutionLimitError`。

### 6.2 流式输出（stream / astream）

支持同步迭代 `graph.stream(...)` 与异步迭代 `graph.astream(...)`，三种模式：
- `mode="node"`：仅推送节点生命周期事件（`NodeAttemptStarted`、`NodeSucceeded`、`NodeFailed`、`NodeTimedOut`、`NodeAttemptFailed` 及持久化 `ApprovalRequested`），模型走普通响应；
- `mode="token"`：启用 Chat Completions SSE，实时推送模型文本增量；
- `mode="both"`：同时推送节点进度与模型文本增量。

所有模式最后均产出一条 `type="result"` 事件（其 `result` 与 `run()` 返回值一致）。文本增量仅用于即时展示，完整校验通过后才向后续节点交付 `Info`：

```python
# 异步流式消费
async for event in graph.astream([Info("介绍快速排序")], mode="both"):
    if event["type"] == "node":
        print(f"\n[节点事件] {event['event_type']}")
    elif event["type"] == "token":
        print(event["text"], end="", flush=True)
    elif event["type"] == "result":
        final_outputs = event["result"]

# 同步流式消费（提前退出时建议用 contextlib.closing 关闭）
from contextlib import closing
with closing(graph.stream([Info("介绍快速排序")], mode="token")) as stream:
    for event in stream:
        if event["type"] == "token":
            print(event["text"], end="", flush=True)
```

### 6.3 连接复用会话（model_session）与计划编译（compile）

```python
# 1. 模型连接池会话：多次 run / resume_run / stream 共享同一 HTTP 客户端与事件循环
with graph.model_session():
    r1 = graph.run([Info("第一条")])
    r2 = graph.run([Info("第二条")])
    for ev in graph.stream([Info("第三条")], mode="token"):
        ...

# 异步模型会话
async with graph.model_session():
    r1 = await graph.arun([Info("第一条")])
    r2 = await graph.arun([Info("第二条")])

# 2. 内存计划预编译：固定图定义与账户，省去每次 run 的重复编译开销（适用于非审批内存图）
fast_graph = Graph(audit="off", inline_replay_safe=True)
fast_graph.calc = Node(process=lambda i: Info(i.data * 2), replay_safe=True)
compiled = fast_graph.compile(max_steps=4)

print(compiled.run([Info(21)])[0].data)       # 42
print(compiled([Info(100)])[0].data)          # 200
# 异步：await compiled.arun([Info(21)])
# 注意：修改图结构或共享工具声明后需重新调用 compile()
```

模型会话最多缓存 16 个客户端。达到上限时优先回收最久未使用的空闲客户端，全部在用时为本次请求创建临时客户端。已编译图保留编译时的账户配置，变更函数工具的签名、参数默认值、标注或文档后须重新编译。

`inline_replay_safe=True` 用于同步顺序执行，支持包含模型节点的混合图。内联节点返回后仍检查尝试期限。`await graph.arun()` 在调用方的事件循环上通过工作线程执行同步节点，以保留超时和取消能力。显式设置图超时或 `execution="async"` 时须关闭内联。

`schedule="critical_path"` 按后续路径估计成本安排就绪节点。内置模型、工具、普通节点和子图透传节点的权重分别为 8、3、1 和 0，同优先级保持队列顺序。

---

## 7. 持久化、人工审批、历史重放与改稿分叉

持久化运行要求根图声明 **`name`** 与 **`revision`**，所有检查点、审批状态、Info 血缘与审计日志事务化保存在本地 SQLite 文件中。

```mermaid
stateDiagram-v2
    [*] --> READY : start_run() 登记
    READY --> RUNNING : resume_run() / run(store=)
    [*] --> RUNNING : run(inputs, store=store) 直跑
    RUNNING --> WAITING_APPROVAL : 到达审批节点
    WAITING_APPROVAL --> RUNNING : resume_run(decision=ApprovalDecision) 或到期
    RUNNING --> SUCCEEDED : 全部出口完成
    RUNNING --> FAILED : 节点失败 / 预算超限 / 超时
    RUNNING --> INTERRUPTED : 进程意外中断(含未提交在途尝试)
    READY --> READY : fork_run() 创建独立分支
    WAITING_APPROVAL --> READY : fork_run(new_input=...) 改稿分支
```

### 7.1 RunStore 配置与批量会话

```python
from easy_agent import RunStore

# 默认高耐久模式（JSON + FULL 同步，兼容旧库）
store = RunStore(".easy_agent/runs.sqlite3")

# 高性能大宽图模式（需安装 optional extra: pip install -e ".[fast]"）
fast_store = RunStore(
    ".easy_agent/fast.sqlite3",
    codec="msgpack",                       # "json" 或 "msgpack"（库内可混读）
    sync_mode="full",                      # "full"（默认）或 "normal"（更低延迟，仅限允许断电丢末次提交场景）
    busy_timeout_ms=5000,                  # SQLite 锁等待毫秒数
    snapshot_compression_threshold=4096,   # 检查点编码达到 4 KiB 时尝试压缩
    info_compression_threshold=4096,       # 单条 Info 编码达到 4 KiB 时尝试压缩
)

# 同步批量运行，共享 SQLite 写入资源和 HTTP 客户端
with fast_store.session(), graph.model_session():
    result = graph.run([Info("第一条")], store=fast_store)

# 异步批量运行，async with fast_store 等价于 fast_store.asession()
async with fast_store.asession(), graph.model_session():
    result = await graph.arun([Info("第二条")], store=fast_store)
```

压缩阈值以编码后的字节数计算。达到阈值后使用一级 zlib，体积至少减少 15% 时才保存压缩数据。两项阈值均默认关闭。批量检查点保留首尾完整状态，可在中间选用更小的增量帧，最多连续回放 31 帧。本版本可读取原有完整快照、增量帧和压缩记录。

### 7.2 持久化运行与人工审批闭环

```python
from easy_agent import ApprovalDecision, Graph, Info, Node, RunStore

workflow = Graph(name="demo_approval", revision="1")
workflow.draft = Node(process=lambda i: Info(f"拟回复：{i.text}"), replay_safe=True)
workflow.gate = Node(approval_permission="ticket:approve", approval_expires_in=3600)
workflow.done = Node(process=lambda i: Info({
    "decision": i.get("decision"),
    "draft": i.get("input"),
    "ready_to_send": i.get("decision") == "approved",
}))
workflow.draft.send_to(workflow.gate)
workflow.gate.route(
    field="decision",
    cases={"approved": workflow.done, "rejected": workflow.done, "expired": workflow.done},
)
workflow.end = [workflow.done]

with RunStore(".easy_agent/approval.sqlite3") as store:
    # 方式 A：一步登记并推进到暂停/终态（推荐）
    status = workflow.run([Info("申请退款")], store=store)
    run_id = status.run_id
    # 方式 B：两阶段（先登记拿 run_id，再交给其他进程推进）
    # run_id = workflow.start_run([Info("申请退款")], store=store)
    # status = workflow.resume_run(run_id, store=store)

    print(status.status)               # "WAITING_APPROVAL"
    print(status.approval.node_path)   # "gate"
    print(status.approval.info.text)   # "拟回复：申请退款"

    # 跨进程或稍后从数据库读取待审状态并提交审批回执
    pending = store.get_run(run_id).approval
    decision = ApprovalDecision(
        approval_id=pending.approval_id,
        digest=pending.digest,                 # 强制校验草稿摘要，防审批错对象
        decision="approved",                   # "approved" 或 "rejected"
        reviewer="operator_alice",
        permissions={"ticket:approve"},        # 必须包含节点声明的 approval_permission
    )
    final = workflow.resume_run(run_id, store=store, decision=decision)
    print(final.status, final.outputs[0].data)
    print("已用预算：", dict(final.budgets))
```

- 异步入口分别为 `await workflow.arun(..., store=store)`、`await workflow.aresume_run(run_id, store=store, decision=...)`。
- `RunStatus` 字段：`.run_id`、`.status`（`READY`/`RUNNING`/`WAITING_APPROVAL`/`SUCCEEDED`/`FAILED`/`CANCELLED`/`INTERRUPTED`）、`.budgets`（只读映射）、`.outputs`（`tuple[Info, ...]`）、`.approval`（`ApprovalRequest | None`）、`.error_type`、`.active_node`（中断时定位在途节点）。

### 7.3 检查点历史、原样重放与改稿分叉

```python
with RunStore(".easy_agent/approval.sqlite3") as store:
    # 1. 查看检查点历史（从新到旧排列）
    history = store.history(run_id)
    for cp in history:
        print(cp.checkpoint_id, cp.status, cp.next_nodes, dict(cp.budgets))

    # 2. 原样重放：从待执行 done 之前开一条独立运行（不破坏原运行记录）
    before_done = next(cp for cp in history if cp.next_nodes == ("done",))
    replayed = workflow.fork_run(run_id, before_done.checkpoint_id, store=store, advance=True)
    print("重放结果：", replayed.outputs[0].data)

    # 3. 改稿分叉：在待审检查点替换草稿文本，生成新 run_id 与全新审批请求
    before_gate = next(cp for cp in history if cp.status == "WAITING_APPROVAL")
    branched = workflow.fork_run(
        run_id, before_gate.checkpoint_id, store=store,
        new_input=Info("请先提供订单号，我们将优先为您核实退款。"),
        advance=True,   # False 时仅登记并返回 branch_id，后续由 resume_run 推进
    )
    print("新分支待审：", branched.run_id, branched.approval.info.text)

    # 4. 按 ID 取回任意历史 Info（用于溯源）
    saved_info = store.get_info(run_id, final.outputs[0].parent_ids[0])
```

- 异步分叉：`await workflow.afork_run(run_id, checkpoint_id, store=store, new_input=..., advance=...)`。

---

## 8. 日志审计与异常体系

### 8.1 日志与审计查询

`audit="memory"` 保留最近 16 次已完成运行，每次最多保存最新 2048 条事件。较早事件会被淘汰。未应用筛选且从头查询时，可用首条事件的 `commit_sequence` 判断运行内是否发生过截断。

事件按 4 个类别记录：`"graph"`（图启动/投递/汇合/发布/完成）、`"node"`（节点尝试/成功/失败/超时）、`"model"`（模型请求/Token 用量/工具轮次）、`"audit"`（凭据解析、权限拒绝、审批请求与决定、分叉记录）。

```python
# 1. 查询图级事件（默认 category="graph"）
graph_events = graph.logs(run_id=run_id)

# 2. 查询某节点的节点事件（传入 node 时默认 category="node"，等价于 node.logs()）
node_events = graph.logs(node=graph.summary)
same_events = graph.summary.logs()

# 3. 查询某节点的全部类别事件，或筛选模型/工具/审计事件
all_node_events = graph.logs(node=graph.summary, category=None, offset=0, limit=50)
model_events = graph.logs(node=graph.summary, category="model", event_type="ModelRequestFinished")
audit_events = graph.audit(run_id=run_id)

# 4. 查询 GraphNode 内所有叶子节点的聚合日志（支持内存、JSONL 与 SQLite）
sub_events = parent.refund.logs(run_id=run_id, store=store, category="node")

# 5. 直接从 RunStore 查询持久化日志
stored_events = store.logs(run_id=run_id, category="audit", event_type="ApprovalResolved", limit=20)
```

### 8.2 异常继承树与安全错误处理

所有框架异常均继承自 `EasyAgentError`（携带 `.run_id` 属性，且经过安全边界过滤，绝不泄露底层密钥或原始未脱敏凭据）：

```mermaid
flowchart TD
    Root["EasyAgentError (含 .run_id)"]
    Root --> GV["GraphValidationError\n结构/端口/锁/编辑冲突"]
    GV --> Own["OwnershipError\n跨图归属/保留名/冻结子图误用"]
    Root --> IE["InfoError\n非法载荷/Schema 校验失败"]
    Root --> RE["RoutingError\n路由缺字段/类型不符/无匹配分支"]
    Root --> ResE["ResultError\n出口缺失/无效 run_id/审批或分叉冲突"]
    Root --> NE["NodeExecutionError\n节点回调或模型响应失败"]
    NE --> NT["NodeTimeoutError\n单次尝试超时"]
    Root --> EL["ExecutionLimitError\n步数/模型请求/工具调用超额"]
    Root --> CE["ConfigurationError\n账户/env_file/版本/指纹不匹配"]
    Root --> PD["PermissionDeniedError\n未授权工具/未授权权限/无审批权"]
    Root --> LE["LoggingError\n日志或 SQLite 读写失败"]
    Root --> UF["UnsupportedFeatureError\n当前版本明确不支持的特性组合"]
```

```python
from easy_agent import EasyAgentError, ExecutionLimitError, NodeTimeoutError, PermissionDeniedError

try:
    result = graph.run([Info("输入")], max_model_requests=2)
except PermissionDeniedError as exc:
    print("权限不足：", exc)
except ExecutionLimitError as exc:
    print("超出预算限额：", exc, "run_id=", exc.run_id)
except NodeTimeoutError as exc:
    print("节点执行超时：", exc)
except EasyAgentError as exc:
    print("框架运行失败：", type(exc).__name__, exc.run_id)
```

---

## 9. 实战 Agent 工作流完整案例

以下 4 个完整示例覆盖了最常见的真实业务场景，均采用**零子类继承**风格编写。

---

### 案例一：多源情报并行分析与流式报告生成 Agent

**场景**：同时输入「用户反馈」与「系统日志」，先用 `HubNode` 一次模型调用并行拆出事实摘要与待查线索，再把线索拆分为多条子项交由 `MapNode` 并发评估，封装为子图节点后流式输出最终简报。

```mermaid
flowchart LR
    In1["用户反馈"] -->|"hub.inputs['feedback']"| Hub["HubNode 情报分拣"]
    In2["系统日志"] -->|"hub.inputs['syslog']"| Hub
    Hub -->|"facts"| Report["流式生成最终报告"]
    Hub -->|"clues"| Split["拆分为线索列表"]
    Split --> Map["MapNode 并发评估各线索"]
    Map --> Report
    Report --> Out["最终诊断简报"]
```

```python
from pathlib import Path
from easy_agent import Graph, HubNode, Info, MapNode, Node

ENV_FILE = Path("../model.env")

# 1. 构建多输入多输出情报分拣子图（直接用 HubNode 端口作边界）
triage_hub = HubNode(
    input_count=2,
    output_count=2,
    input_keys=["feedback", "syslog"],
    rules={
        "facts": "概括用户遇到的现象和系统日志中的关键错误。",
        "clues": "列出最多 3 条需要进一步排查的独立线索，每行一条。",
    },
    max_output_tokens=384,
)
triage_graph = Graph(name="triage")
triage_graph.involve(
    nodes={"hub": triage_hub},
    relations=[],
    start=[triage_hub.inputs["feedback"], triage_hub.inputs["syslog"]],
    end=[triage_hub.outputs["facts"], triage_hub.outputs["clues"]],
)
triage_node = triage_graph.as_node(input_count=2, output_count=2)

# 2. 将多行线索拆成列表并交由 MapNode 有界并发打分
split_clues = Node(
    process=lambda info: Info([line.strip("-• ") for line in info.text.splitlines() if line.strip()]),
    name="split_clues",
    output_schema=list,
)
eval_clue = MapNode(
    lambda item: Info({"clue": item.text, "priority": "P0" if "超时" in item.text or "500" in item.text else "P1"}),
    max_concurrency=3,
    name="eval_clue",
)

# 3. 汇聚事实与线索评估，流式撰写最终诊断报告
write_report = Node(
    "结合 triage 的事实摘要和 eval_clue 的线索优先级列表，写一份简洁的故障排查报告。",
    name="write_report",
    input_schema=dict,
    output_schema=str,
    max_output_tokens=512,
)

# 4. 装配主图并开启 model_session + 实时流式输出
workflow = Graph(name="incident_report", env_file=ENV_FILE, execution="async", max_concurrency=4)
workflow.involve(
    nodes={"triage": triage_node, "split": split_clues, "eval_clue": eval_clue, "report": write_report},
    relations=[
        (triage_node.outputs["facts"], write_report),
        (triage_node.outputs["clues"], split_clues),
        (split_clues, eval_clue),
        (eval_clue, write_report),
    ],
    start=[triage_node.inputs["feedback"], triage_node.inputs["syslog"]],
    end=[write_report],
)

with workflow.model_session():
    for event in workflow.stream(
        [Info("结算页面点击提交后一直转圈报错"), Info("20:10:02 POST /pay 504 Gateway Timeout")],
        mode="both",
        max_model_requests=2,
    ):
        if event["type"] == "node":
            print(f"\n[{event['event_type']}]")
        elif event["type"] == "token":
            print(event["text"], end="", flush=True)
        elif event["type"] == "result":
            print("\n\n完成，内容哈希：", event["result"][0].content_hash[:12])
```

---

### 案例二：带工具调用、嵌套子图与人工审批的客服工单 Agent

**场景**：客服工单端到端闭环——先用命名 `HubNode` 提取事实与缺失项 → 校验分类并按 `shipping`/`refund` 路由 → 物流调用函数工具写草稿，退款走独立子图查规则并写草稿 → 暂停等待人工审批 → 批准续跑并演示历史改稿分叉。

```mermaid
flowchart TD
    M1["客户消息"] -->|customer| Hub["HubNode 整理资料"]
    M2["历史记录"] -->|history| Hub
    Hub -->|facts| Ticket["组装工单 Info"]
    Hub -->|missing| Ticket
    Ticket --> Intake["intake 校验与分流"]
    Intake -->|shipping| Ship["shipping LLM + policy_for 工具"]
    Intake -->|refund| Ref["refund_step (GraphNode)\n规则 Tool + 证据抽取 → 退款草稿"]
    Ship --> Gate["review 人工审批暂停"]
    Ref --> Gate
    Gate -->|approved / rejected / expired| Finish["finish 生成可发送结果"]
```

```python
from pathlib import Path
from easy_agent import ApprovalDecision, Graph, HubNode, Info, Node, RunStore, Tool

ENV_FILE = Path("../model.env")
STORE_PATH = Path(".easy_agent/ticket_demo/runs.sqlite3")

POLICIES = {
    "shipping": "先核对订单号和物流轨迹，确认后再告知预计到达时间。",
    "refund": "先核对订单号、配送状态和退款资格，再告知处理方式。",
}

def policy_for(kind: str) -> str:
    """查询 shipping 或 refund 的客服规范。"""
    return POLICIES[kind]

# 1. 资料整理图（HubNode 直接作边界）
hub = HubNode(
    input_count=2, output_count=2,
    input_keys=["customer", "history"],
    rules={"facts": "提取已核实事实。", "missing": "列出待确认资料。"},
    max_output_tokens=384,
)
materials = Graph(name="materials", env_file=ENV_FILE, timeout=30, max_attempts=1)
materials.involve(
    nodes={"hub": hub}, relations=[],
    start=[hub.inputs["customer"], hub.inputs["history"]],
    end=[hub.outputs["facts"], hub.outputs["missing"]],
)

# 2. 退款子图 → 一步转为 GraphNode
refund = Graph(name="refund")
refund.ticket = Node(process=lambda i: i)
refund.policy = Tool(
    process=lambda i: Info(policy_for(i.get("category"))),
    tool_name="load_policy", description="读取本地退款规则",
    required_permissions={"policy:read"}, input_schema=dict, output_schema=str,
)
refund.evidence = Node(
    process=lambda i: Info({"facts": i.get("facts"), "missing": i.get("missing")}),
    input_schema=dict, output_schema=dict, replay_safe=True,
)
refund.draft = Node(
    "结合 policy 的退款规则和 evidence 的资料写回复草稿，明确列出待确认项。",
    input_schema=dict, output_schema=str, temperature=0.2, max_output_tokens=256,
)
refund.ticket.send_to(refund.policy, refund.evidence)
refund.policy.send_to(refund.draft)
refund.evidence.send_to(refund.draft)
refund_step = refund.as_node(input_count=1, output_count=1)

# 3. 装配主审批工作流
def validate_ticket(info: Info) -> Info:
    if info.get("category") not in ("shipping", "refund"):
        raise ValueError("工单分类非法")
    return info

intake = Node(process=validate_ticket, input_schema=dict, output_schema=dict, replay_safe=True)
shipping = Node(
    "先用 policy_for 查询 shipping 规则，再写物流回复草稿。",
    tools=[policy_for], input_schema=dict, output_schema=str,
)
review = Node(approval_permission="ticket:approve", approval_expires_in=3600)
finish = Node(
    process=lambda i: Info({
        "decision": i.get("decision"),
        "draft": i.get("input"),
        "ready_to_send": i.get("decision") == "approved",
    }),
    input_schema=dict, output_schema=dict, replay_safe=True,
)

workflow = Graph(
    name="ticket_review", revision="1", env_file=ENV_FILE,
    timeout=30, max_attempts=2, temperature=0, max_output_tokens=384,
    allowed_tools={"policy_for", "load_policy"},
    allowed_permissions={"policy:read"},
)
workflow.involve(
    nodes={"intake": intake, "shipping": shipping, "refund": refund_step, "review": review, "finish": finish},
    relations=[(shipping, review), (refund_step, review)],
    start=[intake], end=[finish],
    routes={
        intake: {"field": "category", "cases": {"shipping": shipping, "refund": refund_step}},
        review: {"field": "decision", "cases": {"approved": finish, "rejected": finish, "expired": finish}},
    },
)

# 4. 运行、审批与改稿分叉
facts, missing = materials.run([Info("包裹三天没更新，想退款。"), Info("周二出库，未提供订单号。")], max_model_requests=1)
ticket = Info(
    {"ticket_id": "S-1042", "category": "refund", "facts": facts.text, "missing": missing.text},
    schema_id="support.ticket", schema_version="1",
    labels={"materials_run_id": facts.run_id},
)

with RunStore(STORE_PATH) as store:
    # 推进至人工审批暂停
    waiting = workflow.run([ticket], store=store, max_steps=12, max_model_requests=3, max_tool_calls=2)
    print("待审批草稿：", waiting.approval.info.text)

    # 提交批准决定并拿最终结果
    decision = ApprovalDecision(
        waiting.approval.approval_id, waiting.approval.digest,
        "approved", "demo_operator", {"ticket:approve"},
    )
    done = workflow.resume_run(waiting.run_id, store=store, decision=decision)
    print("最终输出：", dict(done.outputs[0].data))

    # 基于待审历史点改稿分叉（独立 run_id 与审批 ID）
    point = next(cp for cp in store.history(waiting.run_id) if cp.status == "WAITING_APPROVAL")
    branch = workflow.fork_run(
        waiting.run_id, point.checkpoint_id, store=store,
        new_input=Info("请提供订单号，我们将第一时间核对物流与退款资格。"),
        advance=True,
    )
    print("改稿分支状态：", branch.status, branch.approval.info.text)
    # 聚合查询退款子图内的叶子节点日志
    print("退款子图执行记录：", len(refund_step.logs(run_id=waiting.run_id, store=store)))
```

---

### 案例三：带结构化质检与反思循环的自动写作迭代 Agent

**场景**：撰稿模型生成初稿 → 质检子图（使用**独立 `env_file` 的另一评审模型** + Pydantic v2 强类型输出）打分并给出修改意见 → 若不通过则自动回传撰稿节点修订，直至通过或达到 `max_steps` / `max_model_requests` 上限。

```mermaid
flowchart LR
    In["写作需求"] --> Writer["writer 撰稿/修订"]
    Writer --> Critic["critic_sub (GraphNode)\n独立评审账户 + Pydantic 结构化评分"]
    Critic -->|passed = True| END(("Graph.END 发布成稿"))
    Critic -->|passed = False| Writer
```

```python
from pathlib import Path
from pydantic import BaseModel, ConfigDict
from easy_agent import Graph, Info, Node

class CritiqueResult(BaseModel):
    model_config = ConfigDict(extra="forbid")
    passed: bool
    draft: str
    feedback: str

# 1. 评审子图：使用独立模型账户（例如更强的评审模型），与主图账户严格隔离
critic_graph = Graph(name="critic", env_file=Path("../reviewer_model.env"), temperature=0)
critic_graph.judge = Node(
    "审查输入文案是否结构清晰、无夸大宣传。若合格设 passed=true，否则在 feedback 中给出具体修改意见，并原样保留 draft。",
    output_schema=CritiqueResult,
    max_output_tokens=512,
)
critic_node = critic_graph.as_node(input_count=1, output_count=1)

# 2. 主图：有界反思循环
editor = Graph(name="iterative_writer", env_file=Path("../writer_model.env"))
editor.writer = Node(
    "根据输入需求撰写产品介绍；若输入中包含上一版 draft 和 feedback，请严格按 feedback 修订。",
    temperature=0.5,
    max_output_tokens=512,
)
editor.critic = critic_node
editor.start = [editor.writer]
editor.max_steps = 6                  # 最多循环 3 轮（撰稿 + 评审 = 2 步/轮）

editor.writer.send_to(editor.critic)
editor.critic.route(
    field="passed",
    cases={True: editor.END, False: editor.writer},
)

with editor.model_session():
    (final,) = editor.run(
        [Info("为一款轻量级 Python Agent 框架写一段 120 字的发布简介。")],
        max_model_requests=6,         # 预算硬上限，绝不无限循环烧 Token
    )
    print("成稿：", final.get("draft"))
```

---

### 案例四：高吞吐本地编译与持久化批处理流水线

**场景**：无模型依赖（或离线模拟）的高频规则引擎 / 数据处理图，演示如何开启极致轻便性能组合（**纯内存零事件循环直调编译** + **SQLite MessagePack 压缩批处理会话**）。

```mermaid
flowchart LR
    In["批量订单 Info"] --> Parse["parse 校验清洗\n(replay_safe=True)"]
    Parse --> Risk["risk 规则评分\n(replay_safe=True)"]
    Parse --> Fee["fee 费率计算\n(replay_safe=True)"]
    Risk --> Decide["decide 汇总决策\n(replay_safe=True)"]
    Fee --> Decide
    Decide --> Out["决策结果"]
```

```python
from easy_agent import Graph, Info, Node, RunStore

def build_scoring_graph(*, execution="sequential", audit="off", inline=True):
    g = Graph(
        name="order_scoring", revision="1",
        execution=execution,
        max_concurrency=2 if execution == "async" else 1,
        schedule="critical_path" if execution == "async" else "fifo",
        audit=audit,
        inline_replay_safe=inline and execution == "sequential",
    )
    g.parse = Node(
        process=lambda i: Info({**i.data, "amount": float(i.get("amount"))}),
        input_schema=dict, output_schema=dict, replay_safe=True,
    )
    g.risk = Node(
        process=lambda i: Info("HIGH" if i.get("amount") > 10000 else "LOW"),
        replay_safe=True,
    )
    g.fee = Node(
        process=lambda i: Info(round(i.get("amount") * 0.006, 2)),
        replay_safe=True,
    )
    g.decide = Node(
        process=lambda i: Info({
            "risk": i.get("risk"),
            "fee": i.get("fee"),
            "auto_pass": i.get("risk") == "LOW",
        }),
        replay_safe=True,
    )
    g.parse.send_to(g.risk, g.fee)
    g.risk.send_to(g.decide)
    g.fee.send_to(g.decide)
    return g

# 模式 A：内存极速编译执行（免重复编译、免事件循环、零磁盘 I/O）
fast_graph = build_scoring_graph(execution="sequential", audit="off", inline=True)
compiled = fast_graph.compile(max_steps=10)
for order in ({"id": 1, "amount": 200}, {"id": 2, "amount": 50000}):
    print("内存结果：", dict(compiled.run([Info(order)])[0].data))

# 模式 B：持久化批量执行（复用 SQLite 连接 + MessagePack + 压缩 + 纯计算检查点合并）
durable_graph = build_scoring_graph(execution="sequential", audit="off", inline=True)
with RunStore(
    ".easy_agent/orders.sqlite3",
    codec="json",                          # 安装 .[fast] 后可切换为 "msgpack"
    sync_mode="full",                      # 允许极端断电丢末次提交时可切换为 "normal"
    snapshot_compression_threshold=4096,
) as store:
    for order in ({"id": 1, "amount": 200}, {"id": 2, "amount": 50000}):
        status = durable_graph.run([Info(order)], store=store)
        print("持久化结果：", status.run_id[:8], status.status, dict(status.outputs[0].data))
```

关于架构和同机性能对照，可查阅 [README.md](README.md)。
