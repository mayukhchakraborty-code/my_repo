"""
Veslink fleet lookup: fetch the fleet's vessel list and match CSV rows
against it by Vessel Code. Kept separate from slack_bot.py so the Veslink
API details aren't tangled up with Slack event handling.
"""

import io
import time

import pandas as pd
import requests

CACHE_TTL_SECONDS = 30 * 60

_cache = {"fetched_at": 0, "by_code": {}}


def veslink_url(fleet_code):
    return f"https://api.veslink.com/v1/vessels/{fleet_code}"


def fetch_vessel_lookup(api_token, fleet_code, force_refresh=False):
    """Fetch the fleet's vessel list and index it by vesselCode. Cached in-memory."""
    age = time.time() - _cache["fetched_at"]
    if not force_refresh and _cache["by_code"] and age < CACHE_TTL_SECONDS:
        return _cache["by_code"], age

    resp = requests.get(veslink_url(fleet_code), params={"apiToken": api_token}, timeout=30)
    resp.raise_for_status()
    vessels = resp.json()

    by_code = {}
    for v in vessels:
        code = str(v.get("vesselCode", "")).strip().upper()
        if code:
            by_code[code] = {
                "vessel_name": v.get("vesselName", ""),
                "imo": str(v.get("imoNumber", "")).strip(),
            }

    _cache["by_code"] = by_code
    _cache["fetched_at"] = time.time()
    return by_code, 0


def find_vessel_code_column(columns):
    for col in columns:
        normalized = str(col).strip().lower().replace("_", "").replace(" ", "")
        if normalized == "vesselcode":
            return col
    for col in columns:
        normalized = str(col).strip().lower()
        if "vessel" in normalized and "code" in normalized:
            return col
    return None


class LookupError(Exception):
    pass


def process_csv_bytes(csv_bytes, api_token, fleet_code, force_refresh=False):
    """Read a CSV, append Vessel Name + IMO columns, return (output_csv_bytes, stats)."""
    try:
        df = pd.read_csv(io.BytesIO(csv_bytes), dtype=str, keep_default_na=False)
    except Exception as exc:
        raise LookupError(f"Could not read CSV: {exc}") from exc

    if df.empty:
        raise LookupError("The CSV has no rows.")

    code_col = find_vessel_code_column(df.columns)
    if code_col is None:
        raise LookupError(
            f"Could not find a 'Vessel Code' column. Columns found: {', '.join(df.columns)}"
        )

    by_code, _ = fetch_vessel_lookup(api_token, fleet_code, force_refresh=force_refresh)

    vessel_names, imos, unmatched_codes = [], [], []
    for raw_code in df[code_col]:
        code = str(raw_code).strip().upper()
        match = by_code.get(code)
        if match:
            vessel_names.append(match["vessel_name"])
            imos.append(match["imo"])
        else:
            vessel_names.append("")
            imos.append("")
            if code:
                unmatched_codes.append(code)

    df["Vessel Name"] = vessel_names
    df["IMO"] = imos

    matched = sum(1 for v in vessel_names if v)
    total = len(df)

    output = df.to_csv(index=False).encode("utf-8")
    stats = {
        "total_rows": total,
        "matched": matched,
        "unmatched": total - matched,
        "unmatched_codes": sorted(set(unmatched_codes)),
    }
    return output, stats
