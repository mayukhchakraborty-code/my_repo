#!/usr/bin/env python3
"""Compact one-shot query runner.

Usage: python3 query.py "SELECT ..." [--limit N] [--json]

Prints a small, token-friendly summary (row count + up to --limit rows)
instead of dumping full result sets, and reuses the cached Snowflake
connection/SSO token set up by connection.py.
"""

import sys
import json
import argparse

from connection import run_query


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("sql")
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    columns, rows = run_query(args.sql)
    total = len(rows)
    shown = rows[: args.limit]

    if args.json:
        data = [dict(zip(columns, [str(v) for v in row])) for row in shown]
        print(json.dumps({"columns": columns, "row_count": total, "rows": data}))
        return

    print(f"columns: {columns}")
    print(f"row_count: {total}" + (f" (showing first {len(shown)})" if total > len(shown) else ""))
    for row in shown:
        print(row)


if __name__ == "__main__":
    main()
