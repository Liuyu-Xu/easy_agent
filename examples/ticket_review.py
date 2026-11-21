"""Prepare a support ticket, draft a reply, and wait for approval."""

from argparse import ArgumentParser
from pathlib import Path

from easy_agent import Graph, HubNode, Info, Node, RunStore, Tool


ENV_FILE = Path("../model.env")
WORK_DIR = Path(".easy_agent/ticket_review")

TICKETS = {
    "refund": {
        "ticket_id": "S-1042",
        "category": "refund",
        "message": "包裹三天没有更新，我想申请退款。",
    },
    "shipping": {
        "ticket_id": "S-1043",
        "category": "shipping",
        "message": "包裹现在到哪里了？需要补什么信息才能查到？",
    },
}
HISTORY = "周二显示已出库，周五仍无配送更新，客户尚未提供订单号。"

POLICIES = {
    "shipping": "先核对订单号和物流记录，确认后再告知预计到达时间。",
    "refund": "先核对订单号、配送状态和退款资格，再告知可用的处理办法。",
}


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


def policy_for(kind: str) -> str:
    """Read the support policy for shipping or refund."""
    return POLICIES[kind]


class LoadPolicy(Tool):
    def process(self, info):
        return Info(policy_for(info.get("category")))


class SelectEvidence(Node):
    def process(self, info):
        return Info({"facts": info.get("facts"), "missing": info.get("missing")})


class Finalize(Node):
    def process(self, info):
        decision = info.get("decision")
        return Info({
            "decision": decision,
            "draft": info.get("input"),
            "ready_to_send": decision == "approved",
        })


def build_materials_graph(env_file=ENV_FILE, log_dir=WORK_DIR / "logs"):
    graph = Graph(
        name="ticket_materials", env_file=env_file, execution="async",
        max_concurrency=2, timeout=30, max_attempts=1, log_dir=log_dir,
    )
    customer, history, facts, missing = Keep(), Keep(), Keep(), Keep()
    hub = HubNode(
        input_count=2, output_count=2, input_keys=["customer", "history"],
        rules=["提取客户陈述和已核实的处理事实。", "列出回复前仍需确认的资料。"],
        max_output_tokens=384,
    )
    graph.involve(
        nodes=[customer, history, hub, facts, missing],
        relations=[
            (customer, hub.inputs["customer"]),
            (history, hub.inputs["history"]),
            (hub.outputs[0], facts),
            (hub.outputs[1], missing),
        ],
        start=[customer, history], end=[facts, missing],
    )
    return graph


def build_refund_graph(log_dir):
    refund = Graph(name="refund", log_dir=log_dir)
    refund.ticket = Keep()
    refund.policy = LoadPolicy(
        tool_name="load_policy", description="读取本地客服规则", side_effect=False,
        required_permissions={"policy:read"}, input_schema=dict, output_schema=str,
    )
    refund.evidence = SelectEvidence(input_schema=dict, output_schema=dict)
    refund.draft = Node(
        "结合 refund.policy 的退款规则和 refund.evidence 的资料写回复草稿。"
        "说明待核实项，保留退款资格待确认的状态。",
        temperature=0.2, max_output_tokens=256, input_schema=dict, output_schema=str,
    )
    refund.ticket.send_to(refund.policy, refund.evidence)
    refund.policy.send_to(refund.draft)
    refund.evidence.send_to(refund.draft)
    return refund


def build_ticket_graph(env_file=ENV_FILE, log_dir=WORK_DIR / "logs", *, revision="1"):
    graph = Graph(
        name="ticket_review", revision=revision, env_file=env_file, provider="deepseek",
        timeout=30, max_attempts=2, temperature=0, max_output_tokens=384, log_dir=log_dir,
        allowed_tools={"policy_for", "load_policy"}, allowed_permissions={"policy:read"},
    )
    intake = ValidateTicket(input_schema=dict, output_schema=dict)
    shipping = Node(
        "先用 policy_for 查询 shipping 规则，再根据工单资料写物流回复草稿。",
        tools=[policy_for], input_schema=dict, output_schema=str,
    )
    refund = build_refund_graph(log_dir)
    review = Node(approval_permission="ticket:approve", approval_expires_in=3600)
    finish = Finalize(input_schema=dict, output_schema=dict)
    graph.involve(
        nodes=[intake, shipping, refund, review, finish],
        relations=[(shipping, review), (refund, review)],
        start=[intake], end=[finish],
        routes={
            intake: {"field": "category", "cases": {"shipping": shipping, "refund": refund}},
            review: {"field": "decision", "cases": dict.fromkeys(
                ("approved", "rejected", "expired"), finish,
            )},
        },
    )
    return graph


def prepare_ticket(ticket, history, env_file=ENV_FILE, log_dir=WORK_DIR / "logs"):
    graph = build_materials_graph(env_file, log_dir)
    facts, missing = graph.run(
        [Info(ticket["message"]), Info(history)],
        max_steps=5, max_model_requests=1, max_tool_calls=0,
    )
    return Info(
        {**ticket, "facts": facts.text, "missing": missing.text},
        schema_id="support.ticket", schema_version="1",
        labels={"ticket_id": ticket["ticket_id"], "materials_run_id": facts.run_id},
    )


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("run_id", nargs="?", help="Open an existing ticket run for review")
    parser.add_argument("--category", choices=tuple(TICKETS), default="refund")
    args = parser.parse_args()
    workflow = build_ticket_graph()
    store = RunStore(WORK_DIR / "runs.sqlite3")
    if args.run_id is None:
        ticket = prepare_ticket(TICKETS[args.category], HISTORY)
        state = workflow.run(
            [ticket], store=store, max_steps=12, max_model_requests=3, max_tool_calls=2,
        )
        run_id = state.run_id
    else:
        run_id = args.run_id
        state = store.get_run(run_id)
    print(run_id, state.status)
    if state.approval is not None:
        print(state.approval.info.text)
    elif state.error_type:
        raise SystemExit(state.error_type)
