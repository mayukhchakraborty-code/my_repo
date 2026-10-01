#!/usr/bin/env python3
"""One-time build of the vessel -> (imo, customer_name) cache used by nlu.py.

This schema is multi-tenant (CUSTOMER_NAME varies per shipping company), so
we cache CUSTOMER_NAME alongside each vessel — resolving a vessel's tenant
from a global default would silently scope queries to the wrong customer.
Restricted to DATA_SOURCE = 'vessel_reporting' per the mandatory filter in
knowledge/lineage.md.
"""

import json
import os

from connection import run_query

CACHE_PATH = os.path.join(os.path.dirname(__file__), "vessel_cache.json")


def build():
    columns, rows = run_query(
        """
        SELECT DISTINCT VESSEL_NAME, IMO, CUSTOMER_NAME
        FROM PROD_ACCESS.MDA_REPORTS.REPORTS
        WHERE VESSEL_NAME IS NOT NULL
          AND DATA_SOURCE = 'vessel_reporting'
          AND DELETED <> TRUE
        """
    )
    data = [{"vessel_name": r[0], "imo": r[1], "customer_name": r[2]} for r in rows]
    with open(CACHE_PATH, "w") as f:
        json.dump(data, f, indent=2)
    print(f"vessels cached: {len(data)} -> {CACHE_PATH}")


if __name__ == "__main__":
    build()
