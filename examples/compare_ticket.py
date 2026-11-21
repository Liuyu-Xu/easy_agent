"""Run the same support ticket workflow with Easy Agent and LangGraph."""

from argparse import ArgumentParser, BooleanOptionalAction
from contextlib import ExitStack
from functools import partial
from pathlib import Path
import sqlite3
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import NamedTuple, TypedDict

from easy_agent import ApprovalDecision, Graph, Info, Node, RunStore, Tool
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt


TICKETS = {
    "shipping": {"number": "S-1043", "request": "shipping"},
    "refund": {"number": "S-1042", "request": "refund"},
}
TRACKING = {"days_without_update": 3}
ALTERNATE_DRAFT = "请先提供订单号，客服会查阅物流和退款记录。"
APPROVE = "ticket:approve"
POLICY_READ = "policy:read"
POLICY_TOOL = "refund_policy"
SAMPLES = 25


def ticket_fields(state):
    ticket = state["ticket"]
    return {"ticket_id": ticket["number"], "category": ticket["request"]}


def tracking_fields(state):
    return {"late_days": state["tracking"]["days_without_update"]}


class ReadTicket(Node):
    def process(self, info):
        return Info(ticket_fields({"ticket": info.data}))


class ReadTracking(Node):
    def process(self, info):
        return Info(tracking_fields({"tracking": info.data}))


def build_easy_materials(log_dir=None, *, replay_safe=False):
    materials = Graph(log_dir=log_dir)
    sources = [ReadTicket(replay_safe=replay_safe), ReadTracking(replay_safe=replay_safe)]
    materials.involve(nodes=sources, relations=[], start=sources, end=sources)
    return materials


def easy_inputs(ticket, tracking, log_dir=None, *, materials=None):
    if materials is None:
        materials = build_easy_materials(log_dir)
    fields, days = materials.run([Info(ticket), Info(tracking)])
    return {**fields.data, **days.data}


class TicketFacts(TypedDict):
    ticket_id: str
    category: str
    late_days: int


class Materials(TicketFacts, total=False):
    ticket: dict
    tracking: dict


def build_langgraph_materials():
    materials = StateGraph(Materials, output_schema=TicketFacts)
    for name, process in (("ticket", ticket_fields), ("tracking", tracking_fields)):
        materials.add_node(name, process)
        materials.add_edge(START, name).add_edge(name, END)
    return materials.compile()


def langgraph_inputs(ticket, tracking, *, materials=None):
    if materials is None:
        materials = build_langgraph_materials()
    return materials.invoke({"ticket": ticket, "tracking": tracking})


def prepare(ticket):
    return {"prefix": f"{ticket['ticket_id']} 包裹已 {ticket['late_days']} 天未更新。"}


def draft_shipping(state):
    return {"input": state["prefix"] + "请提供订单号，我们会核对配送记录。", "decision": "auto"}


def read_policy(_state):
    return {"policy": "请提供订单号，我们会核对配送状态和退款资格，核实后告知结果。"}


def draft_refund(state):
    return {"input": state["prefix"] + state["policy"]}


def format_reply(state):
    decision = state["decision"]
    return {
        "draft": state["input"],
        "decision": decision,
        "ready_to_send": decision in ("auto", "approved"),
    }


class Prepare(Node):
    def process(self, info):
        return Info({"category": info.data["category"], **prepare(info.data)})


class ShippingDraft(Node):
    def process(self, info):
        return Info(draft_shipping(info.data))


class ReadPolicy(Tool):
    def process(self, info):
        return Info({"prefix": info.data["prefix"], **read_policy(info.data)})


class RefundDraft(Node):
    def process(self, info):
        return Info(draft_refund(info.data)["input"])


class Finish(Node):
    def process(self, info):
        return Info(format_reply(info.data))


def build_easy(*, replay_safe=False):
    access = {"allowed_tools": {POLICY_TOOL}, "allowed_permissions": {POLICY_READ}}
    wording = Graph(name="wording")
    wording.draft = RefundDraft(replay_safe=replay_safe)

    refund = Graph(name="refund", **access)
    policy = ReadPolicy(tool_name=POLICY_TOOL, required_permissions={POLICY_READ})
    refund.involve(nodes=[policy, wording], relations=[(policy, wording)], start=[policy], end=[wording])

    flow = Graph(name="ticket_compare", revision="1", **access)
    intake, shipping, finish = (
        node_type(replay_safe=replay_safe) for node_type in (Prepare, ShippingDraft, Finish)
    )
    review = Node(approval_permission=APPROVE)
    flow.involve(
        nodes=[intake, shipping, refund, review, finish],
        relations=[(shipping, finish), (refund, review)],
        start=[intake], end=[finish],
        routes={
            intake: {"field": "category", "cases": {"shipping": shipping, "refund": refund}},
            review: {"field": "decision", "cases": dict.fromkeys(("approved", "rejected", "expired"), finish)},
        },
    )
    return flow


class State(TicketFacts, total=False):
    prefix: str
    policy: str
    input: str
    decision: str
    reviewer: str
    result: dict


def category(state):
    return state["category"]


def wait_for_review(state):
    return interrupt(state["input"])


def finish_reply(state):
    return {"result": format_reply(state)}


def build_langgraph(saver):
    wording = StateGraph(State)
    wording.add_node("draft", draft_refund)
    wording.add_edge(START, "draft").add_edge("draft", END)

    refund = StateGraph(State)
    refund.add_sequence([("policy", read_policy), ("wording", wording.compile())])
    refund.add_edge(START, "policy")
    refund.add_edge("wording", END)

    flow = StateGraph(State)
    flow.add_node("intake", prepare)
    flow.add_node("shipping", draft_shipping)
    flow.add_node("refund", refund.compile())
    flow.add_sequence([("review", wait_for_review), ("finish", finish_reply)])
    flow.add_edge(START, "intake")
    flow.add_conditional_edges("intake", category, {"shipping": "shipping", "refund": "refund"})
    flow.add_edge("shipping", "finish").add_edge("refund", "review").add_edge("finish", END)
    return flow.compile(checkpointer=saver)


class Step(NamedTuple):
    ms: float
    output: str
    value: object = None


def elapsed_ms(started):
    return (perf_counter() - started) * 1000


def run_easy(flow, store, ticket, decision, *, direct=False, materials=None):
    started = first_step = perf_counter()
    facts = easy_inputs(ticket, TRACKING, store.path.parent, materials=materials)
    yield "资料整理", Step(elapsed_ms(started), "2 Info -> dict", facts)

    started = perf_counter()
    inputs = [Info(facts)]
    if direct:
        status = flow.run(inputs, store=store, max_model_requests=0, max_tool_calls=1)
        run_id = status.run_id
    else:
        run_id = flow.start_run(inputs, store=store, max_model_requests=0, max_tool_calls=1)
        status = flow.resume_run(run_id, store=store)
    ms = elapsed_ms(started)
    pending = status.approval
    if pending:
        yield "首轮运行", Step(ms, f"{status.status} / {type(pending).__name__}", pending.info.text)
        started = perf_counter()
        answer = ApprovalDecision(pending.approval_id, pending.digest, decision, "tester", {APPROVE})
        status = flow.resume_run(run_id, store=store, decision=answer)
        ms = elapsed_ms(started)
    phase = "审批续跑" if pending else "首轮运行"
    yield phase, Step(ms, f"{status.status} / Info.data", dict(status.outputs[0].data))
    yield "流程合计", Step(elapsed_ms(first_step), "")

    if decision == "approved":
        def advance(point, new_input=None):
            branch = flow.fork_run(
                run_id, point.checkpoint_id, store=store, new_input=new_input, advance=direct,
            )
            return branch if direct else flow.resume_run(branch, store=store)

        started = perf_counter()
        history = store.history(run_id)
        yield "读取历史", Step(elapsed_ms(started), f"{len(history)} checkpoints")

        started = perf_counter()
        finish = next(point for point in history if point.next_nodes == (flow.end[0].name,))
        replay = advance(finish)
        yield "重放末步", Step(elapsed_ms(started), f"{replay.status} / new run_id", dict(replay.outputs[0].data))

        started = perf_counter()
        review = next(point for point in history if point.status == "WAITING_APPROVAL")
        fork = advance(review, Info(ALTERNATE_DRAFT))
        yield "改稿分叉", Step(elapsed_ms(started), f"{fork.status} / new run_id", fork.approval.info.text)


def run_langgraph(graph, ticket, decision, sample, *, materials=None):
    config = {"configurable": {"thread_id": f"{ticket['number']}-{decision}-{sample}"}}
    started = first_step = perf_counter()
    facts = langgraph_inputs(ticket, TRACKING, materials=materials)
    yield "资料整理", Step(elapsed_ms(started), type(facts).__name__, facts)

    started = perf_counter()
    state = graph.invoke(facts, config, durability="sync")
    ms = elapsed_ms(started)
    pending = state.get("__interrupt__")
    if pending:
        step, = pending
        yield "首轮运行", Step(ms, f"__interrupt__ / {type(step).__name__}", step.value)
        started = perf_counter()
        answer = {"decision": decision, "reviewer": "tester"}
        state = graph.invoke(Command(resume={step.id: answer}), config, durability="sync")
        ms = elapsed_ms(started)
    phase = "审批续跑" if pending else "首轮运行"
    yield phase, Step(ms, 'dict["result"]', state["result"])
    yield "流程合计", Step(elapsed_ms(first_step), "")

    if decision == "approved":
        started = perf_counter()
        history = list(graph.get_state_history(config))
        yield "读取历史", Step(elapsed_ms(started), f"{len(history)} snapshots")

        started = perf_counter()
        finish = next(point for point in history if point.next == ("finish",))
        replay = graph.invoke(None, finish.config, durability="sync")
        yield "重放末步", Step(elapsed_ms(started), 'dict["result"] / same thread', replay["result"])

        started = perf_counter()
        review = next(point for point in history if point.next == ("review",))
        branch = graph.update_state(review.config, {"input": ALTERNATE_DRAFT})
        fork = graph.invoke(None, branch, durability="sync")
        yield "改稿分叉", Step(elapsed_ms(started), "__interrupt__ / new checkpoint", fork["__interrupt__"][0].value)


def check_results(title, easy, langgraph, decision):
    left = {phase: step.value for phase, step in easy.items()}
    right = {phase: step.value for phase, step in langgraph.items()}
    if left != right:
        raise AssertionError(f"{title} 业务结果不同\nEasy Agent {left}\nLangGraph {right}")
    reply = left["审批续跑" if decision else "首轮运行"]
    if (reply["decision"], reply["ready_to_send"]) != (decision or "auto", decision != "rejected"):
        raise AssertionError(f"{title} 的审批结果不符合预期")
    if decision == "approved" and (left["重放末步"] != reply or left["改稿分叉"] != ALTERNATE_DRAFT):
        raise AssertionError(f"{title} 的重放或改稿结果不符合预期")


def report_case(title, samples, decision):
    easy, langgraph = zip(*samples)
    print(f"\n{title}")
    print(f"  阶段      {'Easy Agent':<43}  {'LangGraph':<43}  差值")
    for phase, step in easy[-1].items():
        left_ms = median(sample[phase].ms for sample in easy)
        right_ms = median(sample[phase].ms for sample in langgraph)
        left = f"{left_ms:7.2f}  {step.output}"
        right = f"{right_ms:7.2f}  {langgraph[-1][phase].output}"
        print(f"  {phase}  {left:<43}  {right:<43}  {left_ms - right_ms:+.2f}")

    reply = easy[-1]["审批续跑" if decision else "首轮运行"].value
    print(f"  业务结果一致  decision={reply['decision']}  ready_to_send={reply['ready_to_send']}")
    print(f"  草稿          {reply['draft']}")
    if decision == "approved":
        print(f"  改稿后待审    {easy[-1]['改稿分叉'].value}")


def sqlite_mode(connection):
    journal = connection.execute("PRAGMA journal_mode").fetchone()[0].upper()
    sync = ("OFF", "NORMAL", "FULL", "EXTRA")[connection.execute("PRAGMA synchronous").fetchone()[0]]
    return f"{journal}/{sync}"


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--replay-safe", action=BooleanOptionalAction, default=True, help="允许纯计算节点重算")
    parser.add_argument("--direct", action=BooleanOptionalAction, default=True, help="合并登记与首次推进")
    parser.add_argument("--session", action=BooleanOptionalAction, default=True, help="复用 Easy Agent 的连接")
    parser.add_argument("--samples", type=int, default=SAMPLES, help=f"每组采样次数，默认 {SAMPLES}")
    args = parser.parse_args()
    if args.samples < 1:
        parser.error("--samples 至少为 1")
    with (
        TemporaryDirectory() as folder,
        SqliteSaver.from_conn_string(str(Path(folder) / "langgraph.sqlite")) as saver,
        ExitStack() as resources,
    ):
        store, flow = RunStore(Path(folder) / "easy.sqlite"), build_easy(replay_safe=args.replay_safe)
        if args.session:
            resources.enter_context(store.session())
        saver.setup()
        graph = build_langgraph(saver)
        easy_materials = build_easy_materials(folder, replay_safe=args.replay_safe) if args.direct else None
        langgraph_materials = build_langgraph_materials() if args.direct else None
        print(f"工单对比  |  SQLite {sqlite3.sqlite_version}  |  预热 1 次后交替实测 {args.samples} 次")
        with store._session() as connection:
            print(f"SQLite  Easy Agent {sqlite_mode(connection)}  |  LangGraph {sqlite_mode(saver.conn)}")
        entry = "合并登记与推进" if args.direct else "分两次登记与推进，资料图每次构建"
        session = "复用连接" if args.session else "每次调用打开并关闭连接"
        replay = "纯计算可重算" if args.replay_safe else "逐次确认业务尝试"
        print(f"Easy Agent  {entry} · {session} · {replay}")
        if args.direct:
            print("两边均预建资料图和主图，计时包含业务运行和同步 SQLite 提交。")
        print("每列显示耗时中位数（ms）和返回形式，差值 = Easy Agent − LangGraph。")
        print("流程合计从资料整理到原流程完成，审批决定由脚本立即提交。")
        cases = (
            ("shipping", None, "物流查询"),
            ("refund", "approved", "退款申请 · 批准"),
            ("refund", "rejected", "退款申请 · 拒绝"),
        )
        for kind, decision, label in cases:
            ticket = TICKETS[kind]
            title = f"[{ticket['number']}] {label}"
            runs = []
            easy_run = partial(run_easy, flow, store, ticket, decision, direct=args.direct, materials=easy_materials)
            for sample in range(args.samples + 1):
                engines = (
                    easy_run, partial(run_langgraph, graph, ticket, decision, sample, materials=langgraph_materials),
                )
                order = (1, 0) if sample % 2 else (0, 1)
                pair = {side: dict(engines[side]()) for side in order}
                check_results(title, pair[0], pair[1], decision)
                if sample:
                    runs.append((pair[0], pair[1]))
            report_case(title, runs, decision)
