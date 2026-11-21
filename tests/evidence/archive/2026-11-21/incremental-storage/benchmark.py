"""Compare the ticket workflow and wide checkpoints before and after storage changes."""

import argparse
from collections import Counter
from contextlib import closing, nullcontext
import ctypes
import json
from pathlib import Path
from statistics import median
import sys
from tempfile import TemporaryDirectory
from time import perf_counter


def tickets(root, count, *, scoped, codec):
    from examples.compare_ticket import (
        RunStore, SqliteSaver, TICKETS, build_easy, build_langgraph, check_results, run_easy, run_langgraph,
    )

    root.mkdir()
    store = RunStore(root / "easy.db", **codec)
    flow = build_easy(replay_safe=True)
    results = {}
    with (
        store.session() if scoped else nullcontext(),
        SqliteSaver.from_conn_string(str(root / "langgraph.db")) as saver,
    ):
        saver.setup()
        graph = build_langgraph(saver)
        for kind, decision in (("shipping", None), ("refund", "approved"), ("refund", "rejected")):
            times = {"easy": [], "langgraph": []}
            for i in range(count + 2):
                pair = {}
                order = ("easy", "langgraph") if i % 2 == 0 else ("langgraph", "easy")
                for engine in order:
                    if engine == "easy":
                        pair[engine] = dict(run_easy(flow, store, TICKETS[kind], decision, direct=True))
                    else:
                        pair[engine] = dict(run_langgraph(graph, TICKETS[kind], decision, i))
                    if i >= 2:
                        times[engine].append(pair[engine])
                check_results(kind, pair["easy"], pair["langgraph"], decision)
            results[decision or kind] = {
                engine: {
                    phase: round(median(sample[phase].ms for sample in samples), 3) for phase in samples[0]
                }
                for engine, samples in times.items()
            }
        results["langgraph_sqlite"] = pragmas(saver.conn)
    with store._session() as connection:
        results["easy_sqlite"] = pragmas(connection)
    return results


def pragmas(connection):
    return {key: connection.execute(f"PRAGMA {key}").fetchone()[0] for key in ("journal_mode", "synchronous")}


def wide(root, count, *, codec):
    from easy_agent import Graph, Info, Node, RunStore

    class PassThrough(Node):
        def process(self, info):
            return info

    root.mkdir()
    results = {}
    for width in (64, 128, 256):
        store = RunStore(root / f"{width}.db", **codec)
        nodes = [PassThrough(replay_safe=True) for _ in range(width)]
        flow = Graph(name="wide", revision="1", log_dir=root / "logs")
        flow.involve(nodes=nodes, relations=[], start=nodes, end=nodes)
        inputs = [Info(i) for i in range(width)]
        times = []
        for i in range(count + 1):
            start = perf_counter()
            status = flow.run(inputs, store=store)
            elapsed = (perf_counter() - start) * 1000
            assert status.status == "SUCCEEDED" and [out.data for out in status.outputs] == list(range(width))
            if i:
                times.append(elapsed)
        counters = Counter()

        def trace(statement):
            if "ORDER BY checkpoint_id DESC LIMIT 1" in statement:
                counters["latest_history_reads"] += 1
            if statement == "COMMIT":
                counters["commits"] += 1

        with store.session(), store._session() as connection:
            connection.set_trace_callback(trace)
            status = flow.run(inputs, store=store)
            connection.set_trace_callback(None)
            row = connection.execute("""
                SELECT COUNT(*), SUM(LENGTH(CAST(snapshot AS BLOB))) FROM easy_agent_run_checkpoints
                WHERE run_id = ?
            """, (status.run_id,)).fetchone()
            point = next(point for point in store.history(status.run_id) if point.budgets["steps"] == width // 3)
            started = perf_counter()
            fork_id = flow.fork_run(status.run_id, point.checkpoint_id, store=store)
            fork_ms = (perf_counter() - started) * 1000
            assert store.get_run(fork_id).status == "READY"
            tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
            event_bytes = connection.execute("""
                SELECT SUM(LENGTH(CAST(data AS BLOB))) FROM easy_agent_events WHERE run_id = ?
            """, (status.run_id,)).fetchone()[0]
            if "easy_agent_event_configs" in tables:
                event_bytes += connection.execute(
                    "SELECT SUM(LENGTH(CAST(data AS BLOB))) FROM easy_agent_event_configs",
                ).fetchone()[0]
        results[width] = {
            "run_ms": round(median(times), 3), "fork_ms": round(fork_ms, 3),
            "history_rows": row[0], "history_bytes": row[1], "events_including_config_bytes": event_bytes,
            **counters,
        }
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--sqlite-dll")
    parser.add_argument("--samples", type=int, default=15)
    parser.add_argument("--wide-samples", type=int, default=7)
    parser.add_argument("--msgpack", action="store_true")
    args = parser.parse_args()
    if args.sqlite_dll:
        ctypes.WinDLL(args.sqlite_dll)
    sys.path.insert(0, str(args.source.resolve()))
    import sqlite3

    with TemporaryDirectory() as directory:
        root = Path(directory)
        results = {
            "python": sys.version.split()[0], "sqlite": sqlite3.sqlite_version,
            "ticket_samples": args.samples, "wide_samples": args.wide_samples,
            "default": tickets(root / "default", args.samples, scoped=False, codec={}),
            "session": tickets(root / "session", args.samples, scoped=True, codec={}),
            "wide": wide(root / "wide", args.wide_samples, codec={}),
        }
        if args.msgpack:
            import ormsgpack

            codec = {"codec": "msgpack"}
            results["ormsgpack"] = ormsgpack.__version__
            results["msgpack_session"] = tickets(root / "msgpack_session", args.samples, scoped=True, codec=codec)
            results["msgpack_wide"] = wide(root / "msgpack_wide", args.wide_samples, codec=codec)
        print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
