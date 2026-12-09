# Easy Agent

**面向信息流的轻量级、安全可控 Python Agent 工作流框架。**

本仓库提供 Python 包、安装配置和使用文档。下方的本地示例可用于验证安装。

> 详细 API 参考、图解教程与实战工作流案例，请阅读完整说明书：**[Easy Agent 使用说明书（GUIDE.md）](GUIDE.md)**。

---

## 目录

- [1. 一眼看懂 Easy Agent](#1-一眼看懂-easy-agent)
- [2. 核心架构思想：简单 · 轻便 · 安全](#2-核心架构思想简单--轻便--安全)
  - [2.1 简单：零子类继承、显式信息流、统一组合](#21-简单零子类继承显式信息流统一组合)
  - [2.2 轻便：双核心依赖、单文件持久化、高性能执行内核](#22-轻便双核心依赖单文件持久化高性能执行内核)
  - [2.3 安全：默认最小权限、密钥零泄漏、硬预算与强校验](#23-安全默认最小权限密钥零泄漏硬预算与强校验)
- [3. 对比 LangGraph：设计范式、代码与实测性能](#3-对比-langgraph设计范式代码与实测性能)
  - [3.1 架构范式对比](#31-架构范式对比)
  - [3.2 同业务核心写法对比（客服工单流程）](#32-同业务核心写法对比客服工单流程)
  - [3.3 同条件实测性能数据](#33-同条件实测性能数据)
- [4. 本架构的优点与缺点（选型指南）](#4-本架构的优点与缺点选型指南)
  - [4.1 核心优势](#41-核心优势)
  - [4.2 当前不足与明确边界](#42-当前不足与明确边界)
  - [4.3 适用场景建议](#43-适用场景建议)
- [5. 快速开始](#5-快速开始)
- [6. 验证基线与文档归档](#6-验证基线与文档归档)

---

## 1. 一眼看懂 Easy Agent

Easy Agent 借鉴 PyTorch 的模块组合直觉，用极少的正交概念搭建可控的 Agent 工作流：

- **`Info`**：节点之间流转的**不可变数据载体**，自动记录运行 ID、上游血缘、内容 SHA-256 摘要与元数据标签。
- **`Node` / `Tool`**：最小执行单元。写一句自然语言就是 LLM 节点（`Node("...")`）；传一个 Python 函数就是逻辑/工具节点（`Node(process=fn)` / `Tool(process=fn, ...)`）；设一个权限名就是人工审批节点（`Node(approval_permission="...")`）。
- **`HubNode` / `MapNode`**：开箱即用的结构化编排节点。`HubNode` 只需用自然语言描述各输出通道（保留输入/输出数量二次检验），一次模型调用即可多进多出；`MapNode` 对列表元素做有界并行映射并保序输出。
- **`Graph` / `GraphNode`**：流程编排容器，支持多入多出、条件路由、并行汇合、有界反馈循环、流式推送；调用 `sub_graph.as_node()` 即可**一步把任意合法图转为普通节点**，自动识别并检验输入/输出通道，递归嵌套进父图。
- **`RunStore`**：基于 Python 标准库 SQLite 的单机事务持久化存储，原生提供**中断恢复、人工审批暂停/续跑、检查点历史、原样重放与改稿分叉**。

```mermaid
flowchart LR
    subgraph User["用户声明层（零子类即可开箱使用）"]
        I["Info 不可变数据与血缘"]
        N["Node / Tool\n自然语言 · 函数回调 · 审批"]
        H["HubNode / MapNode\n多通道自然语言枢纽 · 并行映射"]
        GN["Graph.as_node() → GraphNode\n一步图转节点 · 自动通道检验"]
    end

    subgraph Core["编译与安全治理层"]
        C["静态拓扑编译与端口二次检验\n白名单权限 · 独立账户隔离 · v2 指纹"]
    end

    subgraph Runtime["双内核执行与存储层"]
        S["原生同步快路径 / 异步 DAG 调度\n预算硬限额 · SSE 流式 · 连接池复用"]
        DB["RunStore (SQLite)\n事务检查点 · 审批恢复 · 重放分叉 · 审计"]
    end

    I --> C
    N --> C
    H --> C
    GN --> C
    C --> S
    S <--> DB
```

---

## 2. 核心架构思想：简单 · 轻便 · 安全

### 2.1 简单：零子类继承、显式信息流、统一组合

1. **零子类继承即可完成全流程开发**：
   - 模型任务：`Node("根据工单和规则写回复草稿", tools=[policy_for])`
   - 本地计算：`Node(process=validate_ticket, input_schema=dict, output_schema=dict)`
   - 显式工具：`Tool(process=read_policy, tool_name="load_policy", required_permissions={"policy:read"})`
   - 人工审批：`Node(approval_permission="ticket:approve", approval_expires_in=3600)`
   - 多入多出自然语言枢纽：`HubNode(input_count=2, output_count=2, input_keys=["customer", "history"], rules={"facts": "提取已核实事实", "missing": "列出待确认项"})`，支持直接绑定到图的 `start` / `end`，**无需透传占位节点**。
2. **数据边界一目了然**：节点间显式交接 `Info`，而不是向一个全局大字典读写隐式键；图的入口 `start` 与出口 `end` 按列表顺序与输入/输出一一对应。
3. **一套端口语义贯穿 `HubNode` 与 `GraphNode`**：调用 `sub.as_node()` 即可把单入单出或多入多出子图直接转成 `GraphNode`，单通道可直接 `send_to` / `route` / `Graph.chain`，多通道统一使用 `.inputs["通道名"]` / `.outputs["通道名"]` 连线。

### 2.2 轻便：双核心依赖、单文件持久化、高性能执行内核

1. **极简依赖**：[pyproject.toml](pyproject.toml) 核心运行时仅依赖 **`httpx`** 与 **`python-dotenv`**（`ormsgpack` 压缩编码与 `pydantic` 结构化校验均为可选），无需独立数据库服务或消息队列。
2. **原生同步快路径**：纯同步顺序图直接运行在调用线程，**不创建 asyncio 事件循环**；支持 `graph.compile()` 冻结内存执行计划、`inline_replay_safe=True` 纯计算直调，以及 `audit="jsonl" | "memory" | "off"` 三档审计开销控制。
3. **高效局部调度与连接复用**：
   - 异步 DAG 的后继节点只等待自身前驱完成（而非等待整层超步屏障），并可选 `schedule="critical_path"` 按关键路径优先调度。
   - `with graph.model_session():` / `async with graph.model_session():` 跨运行复用 HTTP 连接池；`with RunStore(path) as store:` 复用 SQLite 连接与写入线程。
   - `RunStore` 支持可重放节点检查点合并、宽图增量检查点（首尾完整锚点 + 中间差分）、可选 `codec="msgpack"` 与 `snapshot_compression_threshold` 压缩，以及基于单文件 OS 字节区段锁的同机并发互斥。

### 2.3 安全：默认最小权限、密钥零泄漏、硬预算与强校验

| 安全维度 | 框架内置机制 |
| --- | --- |
| **密钥与网络隔离** | API Key 仅从环境变量或显式 `env_file` 读取，绝不出现在日志、`to_dict()`、`repr()` 或异常文本中；节点与子图独立 `env_file` 严格隔离账户四件套，绝不把子图密钥错发往父图或默认端点；默认忽略环境代理（`trust_env=False`）、禁用 HTTP 重定向、强制响应体 10 MiB 上限与 `Accept-Encoding: identity`。 |
| **工具与权限白名单** | 顶层 `Graph` 统一声明 `allowed_tools` 与 `allowed_permissions`，未授权工具/权限在编译期即拦截；当前仅允许 `side_effect=False` 的无副作用工具；函数工具经严格类型 Schema 校验；子图白名单只能收紧、不能越权。 |
| **预算与超时硬护栏** | `max_steps`、`max_model_requests`、`max_tool_calls` 在外部调用发生前预留并持久化确认；每次节点尝试受 `timeout` 约束（含 Schema 校验阶段），并行工具批量预留额度并按序回填；同步超时线程持有定义租约至退出。 |
| **审批防篡改与幂等** | 人工审批强制核对 `approval_id`、待审 `Info` 的 SHA-256 `digest`、审批人 `permissions` 与 `expires_at`；重复提交同一决定幂等生效，篡改草稿摘要或越权审批直接拒绝。 |
| **契约防注入与定义冻结** | `HubNode` 内置防提示注入的固定端口 JSON 契约，缺失键/多余键/空值/截断响应均拒绝下发；运行期持有全局定义锁禁止篡改图结构；`with graph.edit():` 事务校验失败自动原子回滚；SQLite 持久化使用 v2 指纹校验图拓扑、节点 Schema、工具声明、子图版本与有效配置。 |

---

## 3. 对比 LangGraph：设计范式、代码与实测性能

以下为维护工作区记录的同机对照，使用 **Easy Agent 0.3**、**LangGraph 1.2.24** 与 `langgraph-checkpoint-sqlite==3.1.3`。工单流程的 Easy Agent 写法见[使用指南中的客服工单案例](GUIDE.md#案例二带工具调用嵌套子图与人工审批的客服工单-agent)。

### 3.1 架构范式对比

```mermaid
flowchart TB
    subgraph EA["Easy Agent：显式信息流 + 固定端口"]
        direction LR
        EA_In["[Info(工单), Info(物流)]"] --> EA_Hub["HubNode / GraphNode\n命名输入输出端口"]
        EA_Hub -->|facts| EA_N1["下游节点 A"]
        EA_Hub -->|missing| EA_N2["下游节点 B"]
    end

    subgraph LG["LangGraph：共享 State + Reducer + Pregel 超步"]
        direction LR
        LG_In["State dict"] --> LG_N1["节点 A\n读写共享键"]
        LG_In --> LG_N2["节点 B\n读写共享键"]
        LG_N1 --> LG_S["超步屏障 + Reducer 合并"]
        LG_N2 --> LG_S
    end
```

| 对比维度 | Easy Agent | LangGraph |
| --- | --- | --- |
| **数据交接方式** | 节点间传递不可变 `Info`，按列表/端口显式进出，框架自动保存逐节点血缘与内容哈希。 | 共享 `State` 字典，多节点读写状态字段，并行更新由 Reducer 合并。 |
| **多入多出与枢纽** | 原生支持多入多出边界；`HubNode` 用自然语言描述各输出通道（带数量二次检验），一次模型调用拆分多路输出。 | 通过 `State` 输入/输出 Schema 承载多字段；多路语义拆分需应用自行编写提示词、解析与字段映射。 |
| **子图嵌套** | `sub.as_node()` 一步转为 `GraphNode`（支持单/多通道），编译期展开进根图计划，统一调度、预算、审批与审计。 | `sub.compile()` 注册为节点，支持共享或映射 State；子图可独立保存检查点历史。 |
| **条件分流** | 声明式 `route(field=..., cases=..., default=...)`，免写路由函数；严格校验字段存在性与精确类型。 | 传入任意 Python 路由函数，支持多字段组合判断与 `Send` 运行时动态派发。 |
| **人工审批与安全** | 内置审批节点，原生校验审批 ID、草稿摘要、审批权限、过期与幂等；内置工具白名单与模型/工具调用硬预算。 | 通用 `interrupt()` / `Command(resume=...)` 灵活支持定制交互；权限、摘要校验与调用限额由应用或上层中间件实现。 |
| **调度模型** | 异步 DAG 后继仅等待自身前驱完成（无全局超步等待），可选关键路径优先；纯同步图零事件循环开销。 | Pregel 超步模型（同超步节点同步完成后推进下一超步），便于大规模状态图统一提交。 |
| **持久化与后端** | 内置标准库 SQLite（零额外存储包），原生支持中断续跑、检查点历史、重放与独立分支分叉。 | 需安装检查点插件（SQLite / Postgres / Redis 等），生态覆盖多机分布式后端。 |
| **核心依赖体积** | 2 个直接依赖（`httpx`、`python-dotenv`）。 | 依赖 LangChain Core 及对应检查点/模型集成包，生态插件极其丰富。 |

### 3.2 同业务核心写法对比（客服工单流程）

同一张退款工单（S-1042）：先提取事实与缺失项 → 按工单类别分流 → 退款走子图查规则并起草 → 人工审批 → 批准后输出可发送结果，并支持历史重放与改稿分叉。

| 关键步骤 | Easy Agent 写法 | LangGraph 写法 |
| --- | --- | --- |
| **多通道自然语言整理** | `hub = HubNode(input_count=2, output_count=2, input_keys=["customer", "history"], rules={"facts": "提取事实", "missing": "列出缺失"})`<br>直接挂 `start`/`end` 端口，一次调用返回两份 `Info`。 | 定义 `Materials`/`TicketFacts` TypedDict，手工构造 prompt、解析 JSON 并写回状态字典。 |
| **子图封装** | `refund_step = refund.as_node(input_count=1, output_count=1)`<br>自动校验并作为标准节点连线。 | `lg.add_node("refund", refund_lg.compile())`<br>依赖父子图共享 `State` 键名。 |
| **按字段分流** | `routes={intake: {"field": "category", "cases": {"shipping": shipping, "refund": refund_step}}}` | 编写 `def category(state): return state["category"]` 再注册 `add_conditional_edges(...)`。 |
| **人工审批恢复** | `decision = ApprovalDecision(p.approval_id, p.digest, "approved", "tester", {"ticket:approve"})`<br>`flow.resume_run(run_id, store=store, decision=decision)` | `graph.invoke(Command(resume={pending.id: {"decision": "approved"}}), config)`<br>审批权限与摘要校验需业务代码自检。 |
| **历史改稿分叉** | `flow.fork_run(run_id, cp_id, store=store, new_input=Info(new_draft), advance=True)`<br>生成独立运行 ID 与新审批 ID。 | `cfg = graph.update_state(hist.config, {"input": new_draft})`<br>`graph.invoke(None, cfg)` |

### 3.3 同条件实测性能数据

所有数据均来自本仓库同机实测归档（Windows，Intel Core Ultra 7 356H，Python 3.10.20，LangGraph 1.2.24，SQLite 检查点插件 3.1.3，预热后交错采样并逐次校验双方业务输出完全一致）。

#### (1) SQLite 3.53.4 同条件 WAL 基准（S-1042 退款批准，25 次中位数，单位 ms）

双方均复用连接并运行同一退款工单夹具。

| 阶段（ms） | Easy Agent `WAL/FULL` | LangGraph `WAL/FULL` | Easy Agent `WAL/NORMAL` | 同条件 `WAL/FULL` 对比 |
| --- | ---: | ---: | ---: | --- |
| 资料整理 | 1.973 | **1.473** | 1.649 | LangGraph 略快 |
| 首轮推进到待审 | **3.814** | 14.919 | **2.633** | Easy Agent 快 **74%** |
| 批准后续跑 | **2.308** | 3.397 | **2.005** | Easy Agent 快 **32%** |
| **批准全流程合计** | **8.324** | 19.483 | **6.518** | **Easy Agent 快 57%** |
| 读取检查点历史 | **0.204** | 0.773 | **0.183** | **Easy Agent 快 74%** |
| 历史重放末步 | **2.048** | 2.395 | **1.732** | Easy Agent 快 **14%** |
| 改稿分叉到新待审 | **1.668** | 2.295 | **1.364** | Easy Agent 快 **27%** |

#### (2) 其他典型负载实测汇总

| 实测场景 | 实测结果 | 核心说明 |
| --- | --- | --- |
| **并发长短分支 DAG**（150ms 分支 vs 4×40ms 链，SQLite 3.53.4 WAL/FULL） | Easy Agent **230.97 ms** vs LangGraph 312.71 ms（快 **26.1%**） | Easy Agent 后继只等自身前驱提交即启动，不受 Pregel 全局超步屏障拖累。 |
| **256 节点宽图持久化**（默认 JSON → MessagePack + 4 KiB 压缩） | 耗时 `141.419 ms → 117.862 ms`，历史快照 `1.27 MB → 582 KB`（缩减 **54%**） | 259 个逻辑检查点合并为 9 次事务提交，增量帧支持任意历史点分叉。 |
| **内存极速路径**（`compile()` + `audit="off"` + `inline_replay_safe=True`） | 退款资料整理中位数降至 **0.28 ms**（基线 2.27 ms） | 跳过事件循环、重复编译与审计写入，适合高频轻量编排。 |
| **本地 PyTorch CUDA 节点**（65,536×256 向量批检索） | RTX 5060 GPU **6.56 ms** vs 16 核 CPU 11.45 ms（CUDA Graph 7.45 ms） | 纯本地张量加速，计算结果封装回不可变 `Info` 融入图流程。 |
| **真实 LLM 端到端**（`deepseek-flash`，2 次真实请求） | 模型 HTTP 耗时占端到端用时的 **93%–95%** | 在这组样本中，模型请求占端到端开销的大部分。 |

---

## 4. 本架构的优点与缺点（选型指南）

### 4.1 核心优势

1. **心智负担极低，代码可读性强**：无需为简单逻辑定义子类，无需维护隐式全局 State 键表；看 `start`/`end`、`relations`、`routes` 就能完整读懂数据流向。
2. **安全与合规能力开箱即用**：密钥隔离、工具/权限白名单、无副作用约束、调用预算硬上限、审批摘要防篡改与全量审计事件全部内建在运行时，不需要团队重复造轮子。
3. **轻便且同条件性能领先**：2 个核心依赖 + 标准库 SQLite，本地同步直通与按前驱触发的 DAG 调度使同条件审批全流程、历史查询与长短分支并发显著快于 LangGraph。
4. **结构化自然语言编排独特**：`HubNode`（自然语言描述多通道 + 二次计数检验）与 `Graph.as_node()`（一步自动识别通道、递归展开进统一调度与持久化）非常适合分层构建中大型可控业务流程。

### 4.2 当前不足与明确边界

为帮助准确选型，以下诚实列出 Easy Agent 当前版本的边界与待演进项（原问题清单已汇总于此）：

1. **拓扑组合边界较严格（为换取静态确定性与可验证性）**：
   - **多通道节点限制**：`HubNode` 所在的图及多通道 `GraphNode` 仅限固定无条件 DAG（不支持放入条件分支或循环；但单入单出的 `HubNode` 子图可经 `GraphNode` 接入父图条件分支）；两个 `HubNode` 暂不支持直接串联，多端口节点暂不支持 `replace_node` 迁移。
   - **条件图与循环限制**：带显式出口的条件图须汇入同一出口；反馈循环目前限定为有界单路径（且不能包含并行/汇合，须显式设 `max_steps`）；不支持像 LangGraph `Send` 那样在图拓扑层按运行时长度动态派发任意下游节点（动态并行批处理需通过节点内的 `MapNode` 完成）。
   - **单图所有权**：同一 `Node` / `GraphNode` 实例只能绑定到一个父图（需要多份同构子图时通过工厂函数构造）。
2. **持久化面向单机本地场景**：
   - 当前仅内置单机 SQLite 存储与同机文件区段锁，尚未提供 Postgres/Redis 等多机分布式检查点后端、跨机 Worker 租约或自动检查点过期清理（TTL/GC）策略。
   - 失败运行需从历史检查点 `fork_run` 开新分支续跑（不覆盖原失败运行记录），且替换 `new_input` 须选仅有唯一待执行节点且尚无审批决定的检查点。
3. **模型与工具生态相对克制**：
   - 内置模型适配器聚焦 **DeepSeek** 与 **OpenAI 兼容 Chat Completions** 协议（支持 SSE 流式与 JSON/Pydantic 结构化输出）；未直接内置 Anthropic/Gemini 原生协议或 LangChain 生态第三方工具适配器（第三方工具需封装为带类型标注的 Python 函数或 `Tool`）。
   - 仅开放 `side_effect=False` 的无副作用工具（有副作用外部动作的幂等账本与精确授权协议仍在演进中）；`input_token_budget` 输入 Token 计量规则暂未开放（当前仅接受 `None`）。
4. **同步线程超时的语言级边界**：
   - 同步阻塞回调超时后会立即放弃结果并停止运行，但 Python 无法强制杀死操作系统线程，框架会通过定义租约阻止图在滞留线程退出前被篡改或复用。

### 4.3 适用场景建议

- **优先选 Easy Agent**：企业内部审批流、客服/运维/研报等**强可控、重安全审计、清晰分层**的 Agent 工作流；追求零重依赖、单机开箱即用、低延迟 SQLite 持久化与简洁 Python 工程代码的项目。
- **优先选 LangGraph**：需要高度自由的动态多 Agent 图拓扑（运行时动态 `Send` 扇出）、深度绑定 LangChain 庞大生态插件、或开箱需要 Postgres/云端分布式多机 Worker 集群的项目。

---

## 5. 快速开始

要求 **Python 3.10+**。

```bash
# 基础安装（仅 httpx + python-dotenv）
python -m pip install -e .

# 可选：启用 MessagePack 加速持久化快照与事件编码
python -m pip install -e ".[fast]"
```

先运行一个纯本地流程验证安装。

```python
from easy_agent import Graph, Info, Node

graph = Graph(audit="off")
graph.clean = Node(process=lambda info: Info(info.text.strip()))
(result,) = graph.run([Info("  hello  ")])
assert result.text == "hello"
```

在仓库外准备账户文件 `../model.env`（不入库，防密钥泄漏）：

```env
LLM_MODEL_ID=deepseek-chat
LLM_BASE_URL=https://api.deepseek.com
LLM_API_KEY=your-api-key
```

10 行代码运行第一个自然语言 + 本地回调工作流：

```python
from easy_agent import Graph, Info, Node

graph = Graph(env_file="../model.env")
graph.clean = Node(process=lambda info: Info(info.text.strip()))
graph.summary = Node("用一句话概括输入内容，保留时间和地点。")
graph.clean.send_to(graph.summary)

(result,) = graph.run([Info("  周三上午十点在三楼会议室召开架构评审会。  ")])
print(result.text)
```

下一步请阅读 **[Easy Agent 使用说明书（GUIDE.md）](GUIDE.md)**，查看全部公开 API 的图解用法与 4 个完整实战 Agent 工作流示例。

---

## 6. 验证基线与文档归档

- **确定性回归**。维护工作区用 Python 3.10 和 3.13 分别通过 361 项测试，覆盖拓扑校验、故障注入、并发取消、超时租约、跨进程文件锁、SQLite 检查点、审批、分叉、旧库兼容、SSE 分片、子图账户隔离和回调快路径。
- **真实模型联合回归**。8 个场景、21 次模型请求全部通过，同时核验了凭据保护、资源退出与源码指纹。
- 开发测试、基准脚本与原始证据由维护工作区归档。旧版文档可从 Git 历史查看，当前接口和边界见 [GUIDE.md](GUIDE.md)。
