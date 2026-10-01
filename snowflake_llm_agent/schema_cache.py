#!/usr/bin/env python3
"""Builds and reuses a local cache of table schemas so we don't re-run
DESCRIBE TABLE against Snowflake (or reprint full schemas) for every question."""

import json
import os

from connection import get_connection, SNOWFLAKE_CONFIG

CACHE_PATH = os.path.join(os.path.dirname(__file__), "schema_cache.json")


def build_cache(force=False):
    if os.path.exists(CACHE_PATH) and not force:
        with open(CACHE_PATH) as f:
            return json.load(f)

    conn = get_connection()
    cur = conn.cursor()
    cur.execute(f"SHOW TABLES IN SCHEMA {SNOWFLAKE_CONFIG['database']}.{SNOWFLAKE_CONFIG['schema']}")
    table_rows = cur.fetchall()
    cols = [c[0] for c in cur.description]
    name_idx = cols.index("name")
    tables = [r[name_idx] for r in table_rows]

    cache = {}
    for t in tables:
        cur.execute(f"DESCRIBE TABLE {SNOWFLAKE_CONFIG['database']}.{SNOWFLAKE_CONFIG['schema']}.{t}")
        dcols = [c[0] for c in cur.description]
        n_idx, ty_idx = dcols.index("name"), dcols.index("type")
        cache[t] = [{"name": r[n_idx], "type": r[ty_idx]} for r in cur.fetchall()]

    with open(CACHE_PATH, "w") as f:
        json.dump(cache, f, indent=2)
    return cache


def get_table_columns(table_name):
    cache = build_cache()
    return cache.get(table_name.upper(), [])


if __name__ == "__main__":
    cache = build_cache(force=True)
    print(f"Cached schema for {len(cache)} tables -> {CACHE_PATH}")
