# 实验与回归报告

确定性通过数按 Python 3.10 / 3.13 列出，`—` 表示该轮未记录对应数据。真实请求数沿用各轮证据口径。[回归规程](../tests/v0.3-api-minimal.md) · [原始证据](../tests/evidence/archive) · [最近完整验收](../tests/evidence/current)

## 结果

| 日期 | 验证范围 | 确定性通过 | 真实 API | 证据 |
| --- | --- | --- | --- | --- |
| 2026-11-21 | 本机回放核对两边的模型请求体。PPT 第 12 页补充登记与首次执行合并、纯计算检查点批量提交 | 312 / 312 | 8 场景、21 次通过 | [联合回归](../tests/evidence/archive/2026-11-21/contest-presentation-local-speed-caption/api-round.json) · [答辩 PPT](../report.pptx) |
| 2026-11-21 | 核对独立图多进多出与嵌入子图的对外边界。在本机备份待审 SQLite 库，换目录和进程后续跑原工单。修正文稿及 PPT 第 7、15 页 | 312 / 312 | 8 场景、21 次通过 | [联合回归](../tests/evidence/archive/2026-11-21/contest-presentation-boundaries/api-round.json) · [答辩 PPT](../report.pptx) |
| 2026-11-21 | S-1042 真实模型对照，两边各 3 次均完成待审和批准续跑。端到端中位数 3.59 对 2.56 秒，实测用时 18.74 秒。答辩 PPT 添加真实草稿与耗时图，固定草稿的本地计时单独呈现 | 312 / 312 | 工单对照 12 次通过。联合回归 8 场景、21 次通过 | [逐次对照](../tests/evidence/archive/2026-11-21/ticket-live/comparison.json) · [对照脚本](../tests/evidence/archive/2026-11-21/ticket-live/compare_ticket_model.py) · [联合回归](../tests/evidence/archive/2026-11-21/contest-presentation-agent-evidence/api-round.json) · [答辩 PPT](../report.pptx) |
| 2026-11-21 | 恢复答辩 PPT 原封面，逐页比对调整页序后的 PowerPoint 渲染 | 312 / 312 | 8 场景、21 次通过 | [答辩 PPT](../report.pptx) · [联合回归](../tests/evidence/archive/2026-11-21/contest-presentation-cover-final/api-round.json) |
| 2026-11-21 | 答辩 PPT 叙事重排。核对 Token 边界、三类 API 对照、工单耗时、同步提交计数及 PowerPoint 渲染 | 312 / 312 | 8 场景、21 次通过 | [答辩 PPT](../report.pptx) · [联合回归](../tests/evidence/archive/2026-11-21/contest-presentation-reframed/api-round.json) |
| 2026-11-21 | 创新大赛 PPT。逐页核对 PowerPoint 渲染、递归架构图、短代码与两张原生实测图表 | 312 / 312 | 8 场景、21 次通过 | [答辩 PPT](../report.pptx) · [联合回归](../tests/evidence/archive/2026-11-21/contest-presentation/api-round.json) |
| 2026-11-21 | 创新大赛讲稿。核对工单计时、代码片段及本地引用 | 312 / 312 | 8 场景、21 次通过 | [讲稿](../report.md) · [联合回归](../tests/evidence/archive/2026-11-21/contest-report/api-round.json) |
| 2026-11-21 | 工单默认入口和分叉提交合并。核对旧路径、逐次连接、WAL、审批与分叉结果，验证分叉发布失败后可续跑 | 312 / 312 | 8 场景、21 次通过 | [工单复测](runtime-performance.md#工单默认入口与分叉复测) · [联合回归](../tests/evidence/archive/2026-11-21/ticket-latency/api-round.json) |
| 2026-11-21 | 批量 SQLite 写入和 Info 回读、增量检查点、紧凑审计、可选 MessagePack、模型额度与开始事件同事务提交。核对旧库审批续跑与分叉 | 310 / 310 | 8 场景、21 次通过 | [联合回归](../tests/evidence/archive/2026-11-21/incremental-storage-final/api-round.json) · [性能复测](runtime-performance.md#增量存储实测) |
| 2026-11-21 | 本地顺序执行、单次登记推进、纯计算重放与 CUDA Graph。核对时间限制、首次提交时取消、发布回滚、事务数和跨版本续跑 | 305 / 305 | 8 场景、21 次通过 | [性能复测](runtime-performance.md#本地执行内核复测) · [联合回归](../tests/evidence/archive/2026-11-21/local-kernel/validation.json) |
| 2026-11-21 | 检查点事务合并和批量会话复用。核对 SQLite 实际提交数、批次回滚、并行额度、进程退出后的历史点，以及新旧实现互续待审批运行 | 300 / 300 | 8 场景、21 次通过 | [性能复测](runtime-performance.md#检查点合并复测) · [联合回归](../tests/evidence/archive/2026-11-21/checkpoint-batching/validation.json) |
| 2026-11-21 | SQLite 写入、图调度、数据及 HTTP 复用。验证并行中断和审批、提交失败、账户配置变更、检查点跨版本续跑，并对照 LangGraph 与 PyTorch CUDA | 295 / 295 | 8 场景、21 次通过 | [性能报告](runtime-performance.md) · [联合回归](../tests/evidence/archive/2026-11-21/runtime-performance/validation.json) |
| 2026-11-21 | 工单对照增加分阶段耗时中位数、差值和框架返回形式。核对三组终端输出、中位数计算、结果差异报错及文档中 15 段代码 | 288 / 288 | 8 场景、21 次通过 | [终端实测](../tests/evidence/archive/2026-11-21/comparison-timing/comparison.txt) · [联合回归](../tests/evidence/archive/2026-11-21/comparison-timing) |
| 2026-11-21 | 精简工单对照脚本，复用已构建的主流程和 SQLite 存储。验证三组输出、结果和重放差异报错、跨进程审批、改稿分叉及文档中的 15 段代码 | 288 / 288 | 8 场景、21 次通过 | [对照输出](../tests/evidence/archive/2026-11-21/comparison-output/comparison.json) · [联合回归](../tests/evidence/archive/2026-11-21/comparison-output) |
| 2026-11-21 | SQLite 检查点历史、重放和分叉。验证旧库续跑、并发分叉、审批隔离和事务回滚，执行 15 段对照代码并核对两进两出、递归子图及跨进程重放与改稿分叉 | 288 / 288 | 8 场景、21 次通过 | [对照文档](../compare.md) · [对照实测](../tests/evidence/archive/2026-11-21/checkpoint-history/comparison.json) · [联合回归](../tests/evidence/archive/2026-11-21/checkpoint-history) |
| 2026-11-21 | 逐步对照同一工单，执行精简示例，验证两边输出一致、跨进程审批，以及末步故障后的续跑差异。另验证本项目内置审批校验、幂等提交和工具预算 | 284 / 284 | 8 场景、21 次通过 | [对照实测](../tests/evidence/archive/2026-11-21/langgraph-compare-rewrite/comparison.json) · [联合回归](../tests/evidence/archive/2026-11-21/langgraph-compare-rewrite) |
| 2026-11-21 | 与 LangGraph 1.2.24 进行同工单对照。执行文档中的全部 Python 代码，核对输出、权限、跨进程审批和故障后的续跑 | 284 / 284 | 8 场景、21 次通过 | [本地对照结果](../tests/evidence/archive/2026-11-21/langgraph-compare/comparison.json) · [联合回归](../tests/evidence/archive/2026-11-21/langgraph-compare) |
| 2026-11-21 | 删除早期工作流声明类及其持久化分支，核心包净减 233 行。验证原生 Graph 检查点跨版本续跑、旧入口检查点拒绝续跑及安装包内容 | 284 / 284 | 8 场景、21 次通过 | [联合回归](../tests/evidence/archive/2026-11-21/native-workflow)、[删除核对](../tests/evidence/archive/2026-11-21/native-workflow/removal-checks.txt) |
| 2026-11-21 | 逐文件清理重复检查、调度状态和工具装配。以改动前后的代码互读两种工作流入口的待审批检查点 | 286 / 286 | 8 场景、21 次通过 | [联合回归](../tests/evidence/archive/2026-11-21/code-slimming)、[兼容性与行数](../tests/evidence/archive/2026-11-21/code-slimming/compatibility.txt) |
| 2026-11-19 | 按节点定义、组图、运行和审批重写指南。使用模拟模型验证教程代码拼接执行、跨进程审批、物流工具回填和日志查询 | 286 / 286 | 8 场景、21 次通过 | [联合回归](../tests/evidence/archive/2026-11-19/ticket-guide-rewrite) |
| 2026-11-19 | 客服工单指南与示例。模拟模型响应验证资料整理、退款汇合、物流工具回填、跨进程续批、拒绝、过期及指南代码片段 | 286 / 286 | 8 场景、21 次通过 | [联合回归](../tests/evidence/archive/2026-11-19/ticket-guide) |
| 2026-11-18 | Graph 直接嵌套与 SQLite 续跑，Node 声明审批。验证进程中断、装配回滚、事件隔离及旧入口检查点兼容 | 286 / 286 | 8 场景、21 次通过，含 Graph 子图 | [联合回归](../tests/evidence/archive/2026-11-18/graph-node-architecture) |
| 2026-11-18 | 自然语言 Node 自动生成系统提示，运行输入独立发送。Graph、Node 示例通过本地验证 | 282 / 282 | 8 场景、21 次通过 | [联合回归](../tests/evidence/archive/2026-11-18/node-task) |
| 2026-11-18 | 根目录使用指南、四个可运行示例及报告压缩 | 281 / 281 | 8 场景、21 次通过 | [联合回归](../tests/evidence/archive/2026-11-18/user-guide/api-round.json)、[文档核对](../tests/evidence/archive/2026-11-18/user-guide/documentation-check.json) |
| 2026-11-18 | Markdown 合并和接口核对 | 281 / 281 | 8 场景、21 次通过 | [联合回归与文档检查](../tests/evidence/archive/2026-11-18/documentation) |
| 2026-11-17 | 早期工作流入口支持嵌套、条件分支和 SQLite 审批。确定性测试覆盖进程终止、重复审批、并发恢复及事务失败 | 281 / 281 | 8 场景、21 次通过 | [当轮验收](../tests/evidence/archive/2026-11-17/unified-durable-module) |
| 2026-11-17 | Component 接入父图并共享权限、预算和取消 | 267 / 267 | 8 场景、21 次通过 | [组件](../tests/evidence/archive/2026-11-17/workflow-components) |
| 2026-11-17 | 节点尝试、模型请求和工具执行分别限额 | 257 / 257 | 8 场景、21 次通过 | [运行预算](../tests/evidence/archive/2026-11-17/run-budgets) |
| 2026-11-03 | 纯 Python 账户隔离、超限事件、日志过滤 | 249 / 249 | 8 场景、21 次通过 | [首轮](../tests/evidence/archive/2026-11-03/next-improvement-2026-11-03)、[收尾](../tests/evidence/archive/2026-11-03/next-improvement-2026-11-03-final) |
| 2026-11-03 | 节点执行入口统一为 `process` | 247 / 247 | 8 场景、21 次通过 | [首轮](../tests/evidence/archive/2026-11-03/process-rename-2026-11-03)、[收尾](../tests/evidence/archive/2026-11-03/process-rename-2026-11-03-final) |
| 2026-10-19 | 审查复现重试唤醒、工具协议、线程清理和诊断问题 | 228 / — | 7 场景、19 次通过 | [审查](../tests/evidence/archive/2026-11-03/review-2026-10-19) |
| 2026-10-19 | 修复审查问题，真实回归新增本地加法工具及模型续轮 | 246 → 247 / 246 → 247 | 两轮各 8 场景、21 次通过 | [首轮](../tests/evidence/archive/2026-11-03/rectification-2026-10-19/api-round.json)、[收尾](../tests/evidence/archive/2026-11-03/rectification-2026-10-19/api-round-final.json) |
| 2026-10-17 | 三项优先修复、缺陷复核、重构及现状分析 | 204 → 223 → 228 / 204 → 223 → 228 | 相关联合轮次各 19 次通过，独立工具探针通过 2 次 | [分析](../tests/evidence/archive/2026-11-03/test-legacy/analysis-common-2026-10-17.json)、[修复](../tests/evidence/archive/2026-11-03/test-legacy/pf-fixes-common-2026-10-17.json)、[复核](../tests/evidence/archive/2026-11-03/test-legacy/audit2-common-2026-10-17.json)、[缺陷复查](../tests/evidence/archive/2026-11-03/test-legacy/defect-audit-common-2026-10-17.json)、[重构](../tests/evidence/archive/2026-11-03/test-legacy/refactor-common-2026-10-17.json)、[工具探针](../tests/evidence/archive/2026-11-03/analysis-2026-10-17/probe_live_tool.py) |
| 2026-10-17 | test1-5 普通多入多出和固定 Hub 端口 | 204 / 204 | 最终 7 场景、19 次通过 | [最终轮](../tests/evidence/archive/2026-11-03/test-legacy/test1-5-common-r5-2026-10-17.json)、[结构核对](../tests/evidence/archive/2026-11-03/test-legacy/test1-5-final-checks-2026-10-17.json) |
| 2026-10-16–17 | test1-4 输入输出列表和 Hub 设计验证 | 180 / 180（test1-4） | 联合回归及 Hub 指导验证各 10 次通过 | [边界列表](../tests/evidence/archive/2026-11-03/test-legacy/test1-4-common-2026-10-16.json)、[Hub](../tests/evidence/archive/2026-11-03/test-legacy/hubnode-guide-common-2026-10-17.json) |
| 2026-10-12–16 | test1-3 审查与 `run` 直接返回 | 159 → 166 / 159 → 166 | 两轮各 5 次通过 | [审查](../tests/evidence/archive/2026-11-03/test-legacy/test1-3-audit-common-2026-10-12.json)、[实施](../tests/evidence/archive/2026-11-03/test-legacy/test1-3-run-only-implementation-common-2026-10-16.json) |
| 2026-10-11 | test1-2 节点装配及执行入口收敛 | 131 → 149 / — → 149 | 装配与统一入口各 4 次，指导验证另 4 次，直接运行另 2 次 | [装配](../tests/evidence/archive/2026-11-03/test-legacy/test1-2-common-2026-10-11.json)、[指导验证](../tests/evidence/archive/2026-11-03/test-legacy/test1-2-simplification-guide-2026-10-11.json)、[统一入口](../tests/evidence/archive/2026-11-03/test-legacy/test1-2-simplification-common-2026-10-11.json)、[直接运行](../tests/evidence/archive/2026-11-03/test-legacy/test1-2-direct-common-2026-10-11.json) |
| 2026-10-11 | test1-1 节点配置与装配 | 111 / —（指导验证） | 独立示例 2 次、指导验证 4 次通过 | [独立示例](../tests/evidence/archive/2026-11-03/test-legacy/test1-1-common-2026-10-11.json)、[指导验证](../tests/evidence/archive/2026-11-03/test-legacy/test1-1-guide-common-2026-10-11.json) |
| 2026-10-10 | 首次模型示例和 test1 整改 | 86 → 111 / — | 联合回归分别通过 2、2、4 次，最终单节点另通过 1 次 | [单节点](../tests/evidence/archive/2026-11-03/test-legacy/first-api-common-final-2026-10-10.json)、[基线](../tests/evidence/archive/2026-11-03/test-legacy/regression-common-2026-10-10.json)、[整改指导](../tests/evidence/archive/2026-11-03/test-legacy/test1-rectification-doc-common-2026-10-10.json)、[整改回归](../tests/evidence/archive/2026-11-03/test-legacy/test1-implementation-common-2026-10-10.json) |
| 2026-10-09 | 最小模型适配，覆盖同步文本和异步 JSON | 84 → 86 / 84 → 86 | 两套环境各两轮，每轮 2 次通过 | [模型适配](../tests/evidence/archive/2026-11-03/api-minimal) |
| 2026-10-05–09 | 执行正确性基线、旧顺序重放和第一步审计 | 33 → 67 / 33 → 67 | — | [基线与重放](../tests/evidence/archive/2026-11-03/step1)、[补充审计](../tests/evidence/archive/2026-11-03/step1-audit) |

## 2026-11-21 瘦身核对

核心包 20 个 Python 文件由 5894 行减至 5619 行。按含 Python 记号的行计数，由 5258 行减至 4984 行。

| 位置 | 清理依据 |
| --- | --- |
| 调度与清理 | 用任务到节点的映射同时记录活动任务与归属。协调器取回一个尝试的结果后才可安排该尝试的重试，删除内部重复的尝试编号核验。任务和线程 Future 共用资源回收记录。 |
| 图编译与装配 | 常规无环图直接使用拓扑排序，确认有环后才查循环组件。节点名称从执行计划读取，普通边、条件边和汇合声明共用一处替换流程。 |
| 模型与工具 | 编译时校验授权，并为获准的内部工具生成 Schema。运行时使用编译好的地址和工具契约，适配器校验模型实际返回的调用、参数和用量。 |
| 配置与事件 | 共用节点账户配置的公共字段解析，序列化事件保留原有字段。校验图结构时省去导出，内存运行与 SQLite 续跑各自只计算所需的指纹。 |
| 兼容性 | 对比包公开类的调用签名和属性。用新旧代码双向打开和批准 SQLite 中的待审批记录，核对摘要、额度、输出和审批日志。[实测记录](../tests/evidence/archive/2026-11-21/code-slimming/compatibility.txt) |

## 历史失败

| 日期 | 结果 | 证据 |
| --- | --- | --- |
| 2026-11-21 | 恢复封面首轮，Python 3.10 有一项等待子进程检查点超时，真实阶段未执行。定向测试和完整联合回归复跑均通过 | [首轮日志](../tests/evidence/archive/2026-11-21/contest-presentation-cover/api-round.txt) · [定向复跑](../tests/evidence/archive/2026-11-21/contest-presentation-cover/targeted-retry.txt) |
| 2026-11-21 | 增量存储首轮的新测试遗漏版本化图的名称，310 项确定性测试中有 1 项错误，真实阶段未执行。补齐名称后重跑通过 | [首轮日志](../tests/evidence/archive/2026-11-21/incremental-storage/api-round.txt) |
| 2026-10-19 | 审查定向复现含 18 个失败断言及 5 个错误。首次完整整改回归有 1 个子进程解码错误，真实阶段未执行 | [定向复现](../tests/evidence/archive/2026-11-03/rectification-2026-10-19/before-fixes.txt)、[完整回归失败](../tests/evidence/archive/2026-11-03/rectification-2026-10-19/after-fixes-suite.txt) |
| 2026-10-17 | test1-5 前四轮均因输出断言失败中止，分别记录 3、3、9、6 次请求 | [第 1 轮](../tests/evidence/archive/2026-11-03/test-legacy/test1-5-common-2026-10-17.json)、[第 2 轮](../tests/evidence/archive/2026-11-03/test-legacy/test1-5-common-r2-2026-10-17.json)、[第 3 轮](../tests/evidence/archive/2026-11-03/test-legacy/test1-5-common-r3-2026-10-17.json)、[第 4 轮](../tests/evidence/archive/2026-11-03/test-legacy/test1-5-common-r4-2026-10-17.json) |
| 2026-10-14 | test1-3 的 10 毫秒期限用例两次失败，后续诊断未复现 | [第一次](../tests/evidence/archive/2026-11-03/test-legacy/test1-3-run-only-guide-2026-10-14.txt)、[第二次](../tests/evidence/archive/2026-11-03/test-legacy/test1-3-run-only-guide-2026-10-14-recheck.txt)、[诊断](../tests/evidence/archive/2026-11-03/test-legacy/test1-3-run-only-baseline-diagnostic-2026-10-16.json) |
| 2026-10-11 | test1-1 联合回归 111 项中有 1 项错误，真实阶段未执行 | [联合失败](../tests/evidence/archive/2026-11-03/test-legacy/test1-1-regression-common-2026-10-11.json) |
| 2026-10-10 | 首次单节点运行的日志检查失败。随后一次调用报 `NodeExecutionError`，原因仍未确定（OI-015） | [检查失败](../tests/evidence/archive/2026-11-03/test-legacy/first-api-common-2026-10-10.json)、[调用失败](../tests/evidence/archive/2026-11-03/test-legacy/first-api-common-fixed-2026-10-10.json) |

旧 Markdown 原文可按提交和原路径查询。[历史清单](archive/2026-10-19/manifest.json)
