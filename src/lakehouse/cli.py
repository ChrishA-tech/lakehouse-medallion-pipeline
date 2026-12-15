"""Command line interface.

Usage:
    python -m lakehouse run [data_root]
    python -m lakehouse summary [data_root]
    python -m lakehouse query YYYY-MM-DD [data_root]
    python -m lakehouse report [data_root]
"""

import json
import os
import sys
from pathlib import Path

from .errors import LakehouseError
from .pipeline import run_pipeline
from .serving import query_daily, query_summary

USAGE = (
    "usage: python -m lakehouse run [data_root] | "
    "summary [data_root] | query YYYY-MM-DD [data_root] | "
    "report [data_root]"
)


def _root(args, index):
    if len(args) > index:
        return args[index]
    return os.environ.get("LAKEHOUSE_DATA_ROOT", "data")


def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    if not args:
        print(USAGE, file=sys.stderr)
        return 2
    command = args[0]
    try:
        if command == "run":
            report = run_pipeline(root=_root(args, 1))
            print(json.dumps(report, indent=2, default=str))
            return 0
        if command == "summary":
            print(json.dumps(query_summary(_root(args, 1)), indent=2, default=str))
            return 0
        if command == "query":
            if len(args) < 2:
                print("query needs a date: query YYYY-MM-DD [data_root]",
                      file=sys.stderr)
                return 2
            row = query_daily(_root(args, 2), args[1])
            if row is None:
                print(json.dumps({"date": args[1], "found": False}, indent=2))
            else:
                print(json.dumps(row, indent=2, default=str))
            return 0
        if command == "report":
            reports = sorted((Path(_root(args, 1)) / "reports").glob("run-*.json"))
            if not reports:
                print("no run report found: run the pipeline first", file=sys.stderr)
                return 2
            print(reports[-1].read_text(encoding="utf-8"))
            return 0
        print(f"unknown command {command!r}\n{USAGE}", file=sys.stderr)
        return 2
    except LakehouseError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
