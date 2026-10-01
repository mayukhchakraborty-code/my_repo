"""Fetch Veracity Data Workbench query results and write them to CSV.

Credentials are read from environment variables (do not hard-code tokens):

    export VERACITY_SUBSCRIPTION_KEY="..."
    export VERACITY_BEARER_TOKEN="..."

Optional:

    export VERACITY_OUTPUT_CSV="dnv_issues.csv"
"""

from __future__ import annotations

import csv
import json
import os
import sys
from pathlib import Path
from typing import Any

import requests

BASE_URL = "https://api.veracity.com/veracity/dw/gateway/api/v2"
WORKSPACE_ID = "f8f94254-f3be-4c38-b61e-f24c8a62e94b"
DATASET_ID = "276c578b-f454-4d5f-85b5-16a35a11496b"
QUERY_URL = f"{BASE_URL}/workspaces/{WORKSPACE_ID}/datasets/{DATASET_ID}/query"

PAGE_SIZE = 500
DEFAULT_OUTPUT = Path(__file__).with_name("dnv_issues.csv")

QUERY_FILTERS = [
    {
        "column": "Severity",
        "filterType": "Equals",
        "filterValues": ["Issue"],
    }
]


def _required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise SystemExit(
            f"Missing {name}. Set it in the environment before running this script."
        )
    return value


def _flatten(value: Any) -> Any:
    """Keep CSV cells scalar; serialize nested objects as JSON."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return json.dumps(value, ensure_ascii=False)


def _headers() -> dict[str, str]:
    return {
        "Content-Type": "application/json",
        "Ocp-Apim-Subscription-Key": _required_env("VERACITY_SUBSCRIPTION_KEY"),
        "Authorization": f"Bearer {_required_env('VERACITY_BEARER_TOKEN')}",
    }


def fetch_page(session: requests.Session, page_index: int) -> dict[str, Any]:
    payload = {
        "pageIndex": page_index,
        "pageSize": PAGE_SIZE,
        "queryFilters": QUERY_FILTERS,
    }
    response = session.post(QUERY_URL, json=payload, timeout=60)
    if not response.ok:
        raise SystemExit(
            f"Query failed on page {page_index}: "
            f"{response.status_code} {response.text[:1000]}"
        )
    return response.json()


def fetch_all_rows() -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    page_index = 1
    total_pages = 1

    with requests.Session() as session:
        session.headers.update(_headers())
        while page_index <= total_pages:
            body = fetch_page(session, page_index)
            page_rows = body.get("data") or []
            if not isinstance(page_rows, list):
                raise SystemExit("Unexpected response: 'data' is not a list.")
            rows.extend(page_rows)

            pagination = body.get("pagination") or {}
            total_pages = int(pagination.get("totalPages") or page_index)
            total_count = pagination.get("totalCount")
            print(
                f"Fetched page {page_index}/{total_pages} "
                f"({len(page_rows)} rows"
                + (f", {total_count} total" if total_count is not None else "")
                + ")"
            )

            if not page_rows:
                break
            page_index += 1

    return rows


def write_csv(rows: list[dict[str, Any]], output_path: Path) -> None:
    if not rows:
        output_path.write_text("", encoding="utf-8")
        print(f"No rows returned. Wrote empty file: {output_path}")
        return

    fieldnames: list[str] = []
    seen: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            raise SystemExit("Unexpected row format: expected objects/dicts.")
        for key in row:
            if key not in seen:
                seen.add(key)
                fieldnames.append(key)

    with output_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: _flatten(row.get(key)) for key in fieldnames})

    print(f"Wrote {len(rows)} rows to {output_path}")


def main() -> None:
    output = Path(os.getenv("VERACITY_OUTPUT_CSV", DEFAULT_OUTPUT))
    rows = fetch_all_rows()
    write_csv(rows, output)


if __name__ == "__main__":
    try:
        main()
    except requests.RequestException as exc:
        print(f"Request error: {exc}", file=sys.stderr)
        raise SystemExit(1)
