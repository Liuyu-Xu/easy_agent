"""Count database opens and commits by ticket phase, without timing instrumentation."""

from argparse import ArgumentParser
from collections import Counter
from contextlib import nullcontext
import json
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch


def count_phases(root, *, direct, scoped):
    from examples.compare_ticket import (
        RunStore, SqliteSaver, TICKETS, build_easy, build_langgraph, check_results, run_easy, run_langgraph,
    )

    root.mkdir()
    easy_path, langgraph_path = root / "easy.db", root / "langgraph.db"
    paths = {easy_path: "easy", langgraph_path: "langgraph"}
    counts = {name: Counter() for name in paths.values()}
    connect = sqlite3.connect

    def connect_counted(path, *args, **kwargs):
        connection = connect(path, *args, **kwargs)
        path = Path(path)
        engine = paths.get(path)
        if engine is not None:
            counters = counts[engine]
            counters["main_opens"] += 1

            def trace(statement):
                if statement == "COMMIT":
                    counters["commits"] += 1

            connection.set_trace_callback(trace)
        elif path.parent.name == "easy.db.locks":
            counts["easy"]["lock_opens"] += 1
        return connection

    cases = {}
    flow = build_easy(replay_safe=direct)
    with patch("sqlite3.connect", connect_counted):
        store = RunStore(easy_path)
        with (
            store.session() if scoped else nullcontext(),
            SqliteSaver.from_conn_string(str(langgraph_path)) as saver,
        ):
            saver.setup()
            graph = build_langgraph(saver)
            for kind, decision in (("shipping", None), ("refund", "approved"), ("refund", "rejected")):
                ticket = TICKETS[kind]
                operations = {
                    "easy": run_easy(flow, store, ticket, decision, direct=direct),
                    "langgraph": run_langgraph(graph, ticket, decision, 0),
                }
                figures, results = {}, {}
                for name, phases in operations.items():
                    results[name], figures[name] = {}, {}
                    counts[name].clear()
                    for phase, result in phases:
                        results[name][phase] = result
                        figures[name][phase] = {
                            key: counts[name][key] for key in ("main_opens", "commits", "lock_opens")
                        }
                        counts[name].clear()
                check_results(kind, results["easy"], results["langgraph"], decision)
                cases[decision or kind] = figures
    return cases


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    args = parser.parse_args()
    sys.path.insert(0, str(args.source.resolve()))
    with TemporaryDirectory() as folder:
        root = Path(folder)
        print(json.dumps({
            "sqlite": sqlite3.sqlite_version,
            "staged": count_phases(root / "staged", direct=False, scoped=False),
            "direct_cold": count_phases(root / "direct_cold", direct=True, scoped=False),
            "direct_session": count_phases(root / "direct_session", direct=True, scoped=True),
        }, ensure_ascii=False, indent=2))
