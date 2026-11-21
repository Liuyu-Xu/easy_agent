"""Compare checkpoint transactions and latency using the support-ticket example."""

import argparse
from collections import Counter
from contextlib import closing, nullcontext
import ctypes
import json
from pathlib import Path
from statistics import median
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch


def test_scope(root, scoped, samples):
    from examples.compare_ticket import (
        RunStore, SqliteSaver, TICKETS, build_easy, build_langgraph, check_results, run_easy, run_langgraph,
    )
    import sqlite3

    root.mkdir()
    paths = {root / f"{name}.db": name for name in ("easy", "langgraph")}
    counts = {name: Counter() for name in paths.values()}
    connect = sqlite3.connect

    def connect_counted(path, *args, **kwargs):
        connection = connect(path, *args, **kwargs)
        name = paths.get(Path(path))
        if name is not None:
            counter = counts[name]

            def trace(sql):
                verb = sql.lstrip().split(maxsplit=1)[0]
                if verb == "COMMIT":
                    counter["commits"] += 1
                elif sql.startswith("UPDATE easy_agent_runs SET status"):
                    counter["head_updates"] += 1

            connection.set_trace_callback(trace)
        return connection

    with patch("sqlite3.connect", connect_counted):
        store = RunStore(root / "easy.db")
        flow = build_easy()
        with closing(connect(store.path)) as reader:
            journal = reader.execute("PRAGMA journal_mode").fetchone()[0]
        results = {}
        with (
            store.session() if scoped else nullcontext(),
            SqliteSaver.from_conn_string(str(root / "langgraph.db")) as saver,
        ):
            saver.setup()
            graph = build_langgraph(saver)
            for kind, decision in (("shipping", None), ("refund", "approved"), ("refund", "rejected")):
                group = {name: [] for name in counts}
                for sample in range(samples + 2):
                    observed = {}
                    engines = ("easy", "langgraph") if sample % 2 == 0 else ("langgraph", "easy")
                    for name in engines:
                        counts[name].clear()
                        options = (TICKETS[kind], decision)
                        operations = (run_easy(flow, store, *options) if name == "easy"
                                      else run_langgraph(graph, *options, sample))
                        observed[name] = {}
                        figures = Counter()
                        for phase, step in operations:
                            observed[name][phase] = step
                            figures[phase] = step.ms
                            if phase == "流程合计":
                                figures["main_commits"] = counts[name]["commits"]
                                figures["main_head_updates"] = counts[name]["head_updates"]
                        figures["all_commits"] = counts[name]["commits"]
                        if sample >= 2:
                            group[name].append(figures)
                    check_results(kind, observed["easy"], observed["langgraph"], decision)
                results[decision or kind] = {
                    name: {phase: round(median(row[phase] for row in records), 3) for phase in records[0]}
                    for name, records in group.items()
                }
    return {"easy_journal_mode": journal, "workflows": results}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--sqlite-dll")
    parser.add_argument("--samples", type=int, default=15)
    options = parser.parse_args()
    if options.sqlite_dll:
        ctypes.WinDLL(options.sqlite_dll)
    sys.path.insert(0, str(options.source.resolve()))

    import sqlite3

    with TemporaryDirectory() as directory:
        root = Path(directory)
        print(json.dumps({
            "sqlite": sqlite3.sqlite_version, "samples": options.samples,
            "default": test_scope(root / "default", False, options.samples),
            "session": test_scope(root / "session", True, options.samples),
        }, ensure_ascii=False, indent=2))
