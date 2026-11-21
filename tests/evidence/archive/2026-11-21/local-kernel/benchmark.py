"""Measure the public synchronous entry with and without replay-safe steps."""

import argparse
import ctypes
from functools import partial
import json
from pathlib import Path
import runpy
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--sqlite-dll")
    parser.add_argument("--replay-safe", action="store_true")
    parser.add_argument("--direct", action="store_true")
    parser.add_argument("--samples", type=int, default=25)
    args = parser.parse_args()
    if args.sqlite_dll:
        ctypes.WinDLL(args.sqlite_dll)
    sys.path.insert(0, str(args.source.resolve()))

    import sqlite3
    from examples import compare_ticket

    archive = Path(__file__).resolve().parents[1]
    measure = runpy.run_path(str(archive / "checkpoint-batching" / "benchmark.py"))["test_scope"]
    with TemporaryDirectory() as folder:
        root = Path(folder)
        results = {"sqlite": sqlite3.sqlite_version, "samples": args.samples}
        results["default"] = measure(root / "default", False, args.samples)
        if args.replay_safe:
            builder = partial(compare_ticket.build_easy, replay_safe=True)
            with patch.object(compare_ticket, "build_easy", builder):
                results["replay_safe"] = measure(root / "replay_safe", False, args.samples)
                if args.direct:
                    run = partial(compare_ticket.run_easy, direct=True)
                    with patch.object(compare_ticket, "run_easy", run):
                        results["direct_replay_safe"] = measure(root / "direct_replay_safe", False, args.samples)
        store = compare_ticket.RunStore(root / "default" / "easy.db")
        with store._session() as connection:
            results["easy_connection_journal"] = connection.execute("PRAGMA journal_mode").fetchone()[0]
            results["easy_connection_synchronous"] = connection.execute("PRAGMA synchronous").fetchone()[0]
        print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
