"""Bounded S-1042 comparison. Run from the repository root with common Python."""

import argparse
import asyncio
from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
from importlib.metadata import version
import json
from pathlib import Path
import sqlite3
from statistics import median
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import TypedDict
from unittest.mock import patch

import httpx
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

ROOT = Path(__file__).resolve().parents[5]
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]

from api_support import options, safe_error
from easy_agent import ApprovalDecision, HubNode, Info, RunStore, _api
from examples.compare_ticket import APPROVE, sqlite_mode
from examples.ticket_review import HISTORY, TICKETS, build_materials_graph, build_ticket_graph, policy_for

TICKET = TICKETS["refund"]
APPROVED = {"decision": "approved", "reviewer": "tester"}
REPLIES = ('{"out_0":"mock facts","out_1":"mock missing"}', "mock draft")


class State(TypedDict, total=False):
    customer: str
    history: str
    ticket_id: str
    category: str
    message: str
    facts: str
    missing: str
    policy: str
    draft: str
    decision: str
    reviewer: str
    result: dict


def build_langgraph(saver, ask):
    def organize(state):
        return ask(0, {"customer": state["customer"], "history": state["history"]})

    def read_policy(state):
        return {"policy": policy_for(state["category"])}

    def draft(state):
        evidence = {key: state[key] for key in ("facts", "missing")}
        return {"draft": ask(1, {"refund.evidence": evidence, "refund.policy": state["policy"]})}

    def review(state):
        return interrupt(state["draft"])

    def finish(state):
        return {"result": {"draft": state["draft"], "decision": state["decision"],
                           "ready_to_send": state["decision"] == "approved"}}

    materials = StateGraph(State)
    materials.add_sequence([("materials", organize)])
    materials.add_edge(START, "materials").add_edge("materials", END)
    refund = StateGraph(State)
    refund.add_sequence([("policy", read_policy), ("draft", draft)])
    refund.add_edge(START, "policy").add_edge("draft", END)
    flow = StateGraph(State)
    flow.add_sequence([("refund", refund.compile()), ("review", review), ("finish", finish)])
    flow.add_edge(START, "refund").add_edge("finish", END)
    return materials.compile(), flow.compile(checkpointer=saver)


def run_easy(materials, flow, store):
    facts, missing = materials.run(
        [Info(TICKET["message"]), Info(HISTORY)], max_steps=5, max_model_requests=1, max_tool_calls=0,
    )
    state = flow.run(
        [Info({**TICKET, "facts": facts.text, "missing": missing.text})],
        store=store, max_steps=12, max_model_requests=1, max_tool_calls=1,
    )
    if state.status != "WAITING_APPROVAL":
        raise RuntimeError(f"Expected WAITING_APPROVAL, got {state.status} ({state.error_type})")
    pending = state.approval
    ready = perf_counter()
    decision = ApprovalDecision(pending.approval_id, pending.digest, "approved", "tester", {APPROVE})
    state = flow.resume_run(state.run_id, store=store, decision=decision)
    finished = perf_counter()
    if state.status != "SUCCEEDED":
        raise RuntimeError(f"Expected SUCCEEDED, got {state.status} ({state.error_type})")
    return pending.info.text, dict(state.outputs[0].data), ready, finished


def run_langgraph(materials, flow, trial):
    config = {"configurable": {"thread_id": str(trial)}}
    facts = materials.invoke({"customer": TICKET["message"], "history": HISTORY})
    state = flow.invoke({**TICKET, **facts}, config, durability="sync")
    step, = state["__interrupt__"]
    ready = perf_counter()
    state = flow.invoke(Command(resume={step.id: APPROVED}), config, durability="sync")
    return step.value, state["result"], ready, perf_counter()


def compare(env_file, report, mock_only=False):
    credentials = options(env_file)
    key = credentials["LLM_API_KEY"]
    url = _api.endpoint_url(credentials["LLM_BASE_URL"])
    report["model"] = credentials["LLM_MODEL_ID"]
    post, make_client = _api._post, _api._client
    templates = []
    current = None
    offline = True

    def payload_for(stage, data):
        body = deepcopy(templates[stage])
        body["messages"][-1]["content"] = json.dumps(
            data, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        )
        return body

    async def send(stage, body, transmit):
        if offline:
            if current is None:
                templates.append(deepcopy(body))
            return httpx.Response(
                200, json={"choices": [{"finish_reason": "stop", "message": {"content": REPLIES[stage]}}]},
            )
        requests = current["requests"]
        if len(requests) != stage or report["request_count"] >= 12:
            raise RuntimeError("Request budget or stage order violated")
        data = json.loads(body["messages"][-1]["content"])
        if stage == 0 and data != {"customer": TICKET["message"], "history": HISTORY}:
            raise RuntimeError("Unexpected material input")
        if stage == 1 and (set(data) != {"refund.evidence", "refund.policy"}
                           or set(data["refund.evidence"]) != {"facts", "missing"}
                           or not all(data["refund.evidence"].values())
                           or data["refund.policy"] != policy_for("refund")):
            raise RuntimeError("Unexpected draft input")
        if body != payload_for(stage, data):
            raise RuntimeError("Request differs from the shared template")
        record = {"stage": ("materials", "draft")[stage], "max_output_tokens": body["max_tokens"]}
        requests.append(record)
        report["request_count"] += 1
        response = await transmit()
        record["http_status"] = response.status_code
        if response.status_code != 200:
            raise RuntimeError(f"HTTP {response.status_code}")
        usage = response.json().get("usage", {})
        record["usage"] = {field: usage[field] for field in ("prompt_tokens", "completion_tokens")
                           if type(usage.get(field)) is int}
        return response

    async def easy_post(context, actual_url, body):
        if actual_url != url or context.api_key != key or body["model"] != report["model"]:
            raise RuntimeError("Model configuration differs from the authorized account")
        stage = int(body["max_tokens"] == 256)
        return await send(stage, body, lambda: post(context, actual_url, body))

    async def request_model(stage, body):
        async def transmit():
            async with _api._client() as client:
                return await client.post(url, json=body, headers={"Authorization": "Bearer " + key}, timeout=30)

        return await send(stage, body, transmit)

    def timed_client():
        client = make_client()
        started = 0.0

        async def on_request(_request):
            nonlocal started
            started = perf_counter()

        async def on_response(response):
            await response.aread()
            current["requests"][-1]["ms"] = (perf_counter() - started) * 1000

        client.event_hooks["request"].append(on_request)
        client.event_hooks["response"].append(on_response)
        return client

    with (TemporaryDirectory() as tmp, patch.object(_api, "_post", easy_post),
          patch.object(_api, "_client", timed_client)):
        tmp = Path(tmp)
        easy_materials = build_materials_graph(env_file, None)
        easy_flow = build_ticket_graph(env_file, None)
        easy_flow.max_attempts = 1
        hub = next(node for node in easy_materials._nodes.values() if isinstance(node, HubNode))

        def ask(stage, data):
            body = payload_for(stage, data)
            response = asyncio.run(request_model(stage, body))
            content = _api._parse_payload(response.json(), body["max_tokens"])["content"]
            if stage == 0:
                values = hub._hub_contract.parse(content)
                return {"facts": values["out_0"], "missing": values["out_1"]}
            return content

        store = RunStore(tmp / "easy.sqlite")
        with SqliteSaver.from_conn_string(str(tmp / "langgraph.sqlite")) as saver, store.session():
            saver.setup()
            saver.conn.execute("PRAGMA journal_mode=TRUNCATE").fetchone()
            saver.conn.execute("PRAGMA synchronous=FULL")
            with store._session() as connection:
                report["sqlite_mode"] = {"Easy Agent": sqlite_mode(connection), "LangGraph": sqlite_mode(saver.conn)}
            if set(report["sqlite_mode"].values()) != {"TRUNCATE/FULL"}:
                raise RuntimeError("Expected both checkpointers to use TRUNCATE/FULL")
            lg_materials, lg_flow = build_langgraph(saver, ask)
            left = run_easy(easy_materials, easy_flow, store)
            current = {}
            right = run_langgraph(lg_materials, lg_flow, "offline")
            if left[:2] != right[:2] or [body["max_tokens"] for body in templates] != [384, 256]:
                raise RuntimeError("Offline fixture did not match")
            report["offline_fixture"] = "passed"
            if mock_only:
                return
            offline = False

            for trial in range(1, 4):
                sides = ("Easy Agent", "LangGraph") if trial % 2 else ("LangGraph", "Easy Agent")
                for side in sides:
                    current = {"framework": side, "trial": trial, "status": "failed", "requests": []}
                    report["runs"].append(current)
                    started = perf_counter()
                    if side == "Easy Agent":
                        draft, result, ready, finished = run_easy(easy_materials, easy_flow, store)
                    else:
                        draft, result, ready, finished = run_langgraph(lg_materials, lg_flow, trial)
                    total = (finished - started) * 1000
                    model = sum(item["ms"] for item in current["requests"])
                    if (not draft.strip() or key in draft or url in draft or credentials["LLM_BASE_URL"] in draft
                            or result != {"draft": draft, "decision": "approved", "ready_to_send": True}
                            or len(current["requests"]) != 2 or not 0 < model < total):
                        raise RuntimeError("Approval result, request count or timing did not validate")
                    current.update(status="passed", approval_verified=True, draft=draft, total_ms=total,
                                   model_http_ms=model, local_ms=total - model, resume_ms=(finished - ready) * 1000)
                    print(f"{trial}/3 {side:<10}  total={total:.1f} ms  model={model:.1f} ms  "
                          f"local={total - model:.1f} ms  resume={(finished - ready) * 1000:.1f} ms", flush=True)

    report["median_ms"] = {
        side: {metric: median(run[metric] for run in report["runs"] if run["framework"] == side)
               for metric in ("total_ms", "model_http_ms", "local_ms", "resume_ms")}
        for side in ("Easy Agent", "LangGraph")
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", required=True, type=Path)
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--mock-only", action="store_true")
    args = parser.parse_args()
    if args.evidence.exists():
        parser.error("Use a new evidence file")
    report = {
        "status": "failed", "ticket": "S-1042", "request_count": 0, "request_limit": 12, "runs": [],
        "sqlite": sqlite3.sqlite_version, "python": sys.version.split()[0], "langgraph": version("langgraph"),
        "langgraph-checkpoint-sqlite": version("langgraph-checkpoint-sqlite"), "scripted_approval": True,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "source_sha256": {
            path.relative_to(ROOT).as_posix(): sha256(path.read_bytes()).hexdigest()
            for path in (Path(__file__).resolve(), ROOT / "examples/ticket_review.py")
        },
    }
    started = perf_counter()
    try:
        compare(args.env_file, report, args.mock_only)
        report["status"] = "mock_passed" if args.mock_only else "passed"
    except Exception as exc:
        report.update(safe_error(exc))
    finally:
        report["duration_seconds"] = round(perf_counter() - started, 3)
        args.evidence.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"{report['status']}  requests={report['request_count']}  elapsed={report['duration_seconds']} s")
    if report["status"] == "failed":
        print(report["error_type"], report.get("http_status", ""))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
