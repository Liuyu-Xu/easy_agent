"""Measure local workflow costs with a chosen Easy Agent source tree."""

import argparse
import asyncio
from collections import Counter
from contextlib import nullcontext
import ctypes
from inspect import signature
import json
from pathlib import Path
from statistics import median
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import TypedDict
from unittest.mock import patch


def measure(run, samples=5):
    run()
    timings = []
    for _ in range(samples):
        started = perf_counter()
        run()
        timings.append((perf_counter() - started) * 1000)
    return round(median(timings), 3)


def ticket_counts(root):
    from examples.compare_ticket import TICKETS, build_easy, run_easy
    import sqlite3

    path = root / "ticket.sqlite"
    store, flow = RunStore(path), build_easy()
    counts = Counter()
    connect, open_file, serialize = sqlite3.connect, Path.open, Info.to_dict

    def trace(sql):
        operation = sql.split(maxsplit=1)[0]
        if operation in {"COMMIT", "SELECT", "INSERT", "UPDATE"}:
            counts[operation.lower()] += 1

    def instrument_db(database, *args, **kwargs):
        conn = connect(database, *args, **kwargs)
        if Path(database) == path:
            counts["main_db_opens"] += 1
            conn.set_trace_callback(trace)
        return conn

    def instrument_log(file, mode="r", *args, **kwargs):
        if file.suffix == ".jsonl" and mode == "a":
            counts["log_append_opens"] += 1
        return open_file(file, mode, *args, **kwargs)

    def instrument_info(info, *args, **kwargs):
        counts["info_serializations"] += 1
        return serialize(info, *args, **kwargs)

    with patch("sqlite3.connect", instrument_db), patch.object(Path, "open", instrument_log), patch.object(Info, "to_dict", instrument_info):
        phases = dict(run_easy(flow, store, TICKETS["refund"], "approved"))
    assert phases["审批续跑"].value == phases["重放末步"].value
    return dict(counts)


def compile_chain(root):
    class Echo(Node):
        def process(self, info):
            return info

    graph = Graph(log_dir=root)
    nodes = [Echo() for _ in range(1024)]
    graph.involve(nodes=nodes, relations=list(zip(nodes, nodes[1:])), start=nodes[:1], end=nodes[-1:])
    cold, warm = [], []
    for sample in range(6):
        nodes[-1].timeout = 2 + sample
        for series in (cold, warm):
            started = perf_counter()
            graph.validate()
            if sample:
                series.append((perf_counter() - started) * 1000)
    return {"cold_ms": round(median(cold), 3), "warm_ms": round(median(warm), 3)}


def io_graph(root, delays, parents, concurrency):
    from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
    from langgraph.graph import END, START, StateGraph

    active = peak = 0
    entered = {}
    starts = [i for i, source in enumerate(parents) if source is None]
    leaves = [i for i in range(len(delays)) if i not in parents]
    keys = [f"value_{i}" for i in range(len(delays))]
    values = []
    for i, source in enumerate(parents):
        values.append(i if source is None else values[source])
    expected = [values[i] for i in leaves]
    first_successor = next((i for i, source in enumerate(parents) if source is not None), None)

    async def wait(i):
        nonlocal active, peak
        entered[i] = perf_counter()
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(delays[i])
        active -= 1

    class Branch(Node):
        def __init__(self, i):
            super().__init__()
            self.index = i

        async def process(self, info):
            await wait(self.index)
            return info

    def branch(i, source):
        async def process(state):
            await wait(i)
            return {keys[i]: state["inputs"][i] if source is None else state[keys[source]]}
        return process

    root.mkdir()
    store = RunStore(root / "parallel-easy.sqlite")
    easy = Graph(name="parallel", revision="1", log_dir=root, execution="async", max_concurrency=concurrency)
    nodes = [Branch(i) for i in range(len(delays))]
    easy.involve(
        nodes=nodes, relations=[(nodes[source], nodes[i]) for i, source in enumerate(parents) if source is not None],
        start=[nodes[i] for i in starts], end=[nodes[i] for i in leaves],
    )
    inputs = [Info(i) for i in starts]

    async def easy_run():
        handle = easy.start_run(inputs, store=store)
        run = await easy.aresume_run(handle, store=store)
        assert [info.data for info in run.outputs] == expected

    async def samples():
        nonlocal peak
        state = TypedDict("ParallelState", {"inputs": list[int], **dict.fromkeys(keys, int)}, total=False)
        builder = StateGraph(state)
        names = [f"branch_{i}" for i in range(len(delays))]
        for i, source in enumerate(parents):
            builder.add_node(names[i], branch(i, source))
        for i, source in enumerate(parents):
            builder.add_edge(START if source is None else names[source], names[i])
        for i in leaves:
            builder.add_edge(names[i], END)
        timings = {"easy_agent": [], "langgraph": []}
        peaks = dict.fromkeys(timings, 0)
        successors = {name: [] for name in timings}
        async with AsyncSqliteSaver.from_conn_string(str(root / "parallel-langgraph.sqlite")) as saver:
            graph = builder.compile(checkpointer=saver)
            for i in range(6):
                async def langgraph_run():
                    config = {"configurable": {"thread_id": str(i)}, "max_concurrency": concurrency}
                    result = await graph.ainvoke({"inputs": list(range(len(delays)))}, config, durability="sync")
                    assert [result[keys[j]] for j in leaves] == expected

                runs = [("easy_agent", easy_run), ("langgraph", langgraph_run)]
                for name, run in runs if i % 2 == 0 else reversed(runs):
                    peak = 0
                    started = perf_counter()
                    await run()
                    if i:
                        timings[name].append((perf_counter() - started) * 1000)
                        peaks[name] = max(peak, peaks[name])
                        if first_successor is not None:
                            successors[name].append((entered[first_successor] - started) * 1000)
        results = {name: {"p50_ms": round(median(runs), 3), "peak": peaks[name]} for name, runs in timings.items()}
        for name, counts in successors.items():
            if counts:
                results[name]["first_successor_ms"] = round(median(counts), 3)
        return results

    return asyncio.run(samples())


def scheduling(root):
    class Step(Node):
        def __init__(self, delay):
            super().__init__()
            self.delay = delay

        async def process(self, info):
            await asyncio.sleep(self.delay)
            return info

    results = {}
    schedules = {"fifo": {}}
    if "schedule" in signature(Graph).parameters:
        schedules["critical_path"] = {"schedule": "critical_path"}
    for name, options in schedules.items():
        graph = Graph(execution="async", max_concurrency=2, log_dir=root, **options)
        short, long = [Step(0.02) for _ in range(4)], [Step(0.03) for _ in range(4)]
        graph.involve(nodes=short + long, relations=list(zip(long, long[1:])), start=short + long[:1], end=short + long[-1:])
        results[name] = measure(lambda: graph.run([Info(1)] * 5))
    return results


def ticket_sessions(root):
    from examples.compare_ticket import TICKETS, SqliteSaver, build_easy, build_langgraph, run_easy, run_langgraph

    store = RunStore(root / "batch-easy.sqlite")
    flow = build_easy()
    with SqliteSaver.from_conn_string(str(root / "batch-langgraph.sqlite")) as saver:
        graph = build_langgraph(saver)
        results = {}
        for kind, decision in (("shipping", None), ("refund", "approved")):
            timings = {name: [] for name in ("easy_default", "easy_session", "langgraph")}
            names = list(timings)
            for i in range(16):
                observed = {}
                for name in names[i % 3:] + names[:i % 3]:
                    with store.session() if name == "easy_session" else nullcontext():
                        run = (run_langgraph(graph, TICKETS[kind], decision, i) if name == "langgraph"
                               else run_easy(flow, store, TICKETS[kind], decision))
                        steps = dict(run)
                    phase = "审批续跑" if decision else "首轮运行"
                    observed[name] = steps[phase].value
                    if i:
                        timings[name].append(steps["流程合计"].ms)
                assert observed["easy_default"] == observed["easy_session"] == observed["langgraph"]
            results[kind] = {name: round(median(samples), 3) for name, samples in timings.items()}
        return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--sqlite-dll")
    args = parser.parse_args()
    if args.sqlite_dll:
        ctypes.WinDLL(args.sqlite_dll)
    sys.path.insert(0, str(args.source.resolve()))

    import sqlite3
    from easy_agent import Graph, Info, Node, RunStore

    with TemporaryDirectory() as folder:
        root = Path(folder)
        results = {
            "sqlite": sqlite3.sqlite_version,
            "ticket_approved_all_phases": ticket_counts(root),
            "compile_chain_1024": compile_chain(root),
            "eight_async_io_branches": io_graph(root / "independent", [0.04] * 8, [None] * 8, 4),
            "unbalanced_async_io_paths": io_graph(root / "unbalanced", [0.15] + [0.04] * 4, [None, None, 1, 2, 3], 2),
            "scheduling_ms": scheduling(root),
        }
        if hasattr(RunStore, "session"):
            results["ticket_sessions_ms"] = ticket_sessions(root)
        print(json.dumps(results, indent=2))
