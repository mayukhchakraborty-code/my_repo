#!/usr/bin/env python3
"""Snowflake connection helper for PROD_ACCESS.MDA_REPORTS."""

import sys

try:
    import snowflake.connector
except ImportError:
    print("Error: 'snowflake-connector-python' is not installed.")
    print("Install it with: pip install snowflake-connector-python")
    sys.exit(1)

SNOWFLAKE_CONFIG = {
    "account": "SIPNVNH-YQ43144",
    "user": "MAYUKH.CHAKRABORTY@ZERONORTH.COM",
    "warehouse": "ETL_WH_XSMALL",
    "database": "PROD_ACCESS",
    "schema": "MDA_REPORTS",
    "role": "READER",
    "authenticator": "externalbrowser",
    # Caches the SSO token in the OS keychain (via `keyring`) so repeat
    # connections reuse it instead of opening a browser every time.
    "client_store_temporary_credential": True,
}

_conn = None


def get_connection():
    """Returns a live Snowflake connection, reusing one process-wide.

    First call this process (or first call ever, if no cached token) opens
    a browser for SSO. Subsequent calls reuse the cached token/connection.
    """
    global _conn
    if _conn is not None and not _conn.is_closed():
        return _conn
    print("Connecting to Snowflake (browser opens only if no cached SSO token)...")
    _conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
    print("Connected.")
    return _conn


def run_query(sql, params=None):
    """Runs SQL, returns (columns, rows). Reuses the cached connection."""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(sql, params)
    columns = [c[0] for c in cur.description]
    rows = cur.fetchall()
    return columns, rows
