import json
import csv
import os
import argparse
from datetime import date
from dateutil.parser import parse as parse_date

INPUT_FILE = os.path.join(os.path.dirname(__file__), "ZN-9731195-backup-from-online-2026-05-21T13_37_23.518Z.json")
OUTPUT_FILE = os.path.join(os.path.dirname(__file__), "ZN-9731195-reports.csv")

SKIP_SECTIONS = {"__UICONFIG__"}

TOP_LEVEL_FIELDS = [
    "imo", "type", "startDate", "finishDate",
    "startDateUTC", "finishDateUTC", "reportId", "referenceId",
]

META_FIELDS = [
    "creationDate", "submittedDate", "savedToS3Date",
    "version", "user", "onlineAppVersion", "browser", "browserVersion", "customReport",
]


def flatten(obj, prefix="", sep="."):
    """Recursively flatten a nested dict/list into dot-notation key-value pairs."""
    items = {}
    if isinstance(obj, dict):
        for k, v in obj.items():
            new_key = f"{prefix}{sep}{k}" if prefix else k
            items.update(flatten(v, new_key, sep))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            new_key = f"{prefix}{sep}{i}" if prefix else str(i)
            items.update(flatten(v, new_key, sep))
    else:
        items[prefix] = obj
    return items


def extract_report_row(report):
    row = {}

    for field in TOP_LEVEL_FIELDS:
        row[field] = report.get(field)

    meta = report.get("meta", {})
    for field in META_FIELDS:
        row[f"meta.{field}"] = meta.get(field)

    for section in report.get("sections", []):
        stype = section.get("type", "UNKNOWN")
        if stype in SKIP_SECTIONS:
            continue
        data = section.get("data", {})
        flat = flatten(data)
        for k, v in flat.items():
            row[f"{stype}.{k}"] = v

    return row


def parse_args():
    parser = argparse.ArgumentParser(description="Convert vessel report JSON backup to CSV.")
    parser.add_argument("--date-from", metavar="YYYY-MM-DD", help="Include reports with finishDate >= this date")
    parser.add_argument("--date-to",   metavar="YYYY-MM-DD", help="Include reports with finishDate <= this date")
    return parser.parse_args()


def in_date_range(report, date_from, date_to):
    raw = report.get("finishDate")
    if not raw:
        return True
    finish = parse_date(raw).date()
    if date_from and finish < date_from:
        return False
    if date_to and finish > date_to:
        return False
    return True


def main():
    args = parse_args()

    date_from = date.fromisoformat(args.date_from) if args.date_from else None
    date_to   = date.fromisoformat(args.date_to)   if args.date_to   else None

    if date_from or date_to:
        label = f"{date_from or 'start'} → {date_to or 'end'}"
        print(f"Date filter: finishDate in [{label}]")

    print(f"Loading {INPUT_FILE} ...")
    with open(INPUT_FILE, encoding="utf-8") as f:
        data = json.load(f)

    reports = data.get("report", [])
    active_reports = [r for r in reports if not r.get("deleted")]
    filtered = [r for r in active_reports if in_date_range(r, date_from, date_to)]
    print(f"Total reports: {len(reports)}, active: {len(active_reports)}, after date filter: {len(filtered)}")

    rows = [extract_report_row(r) for r in filtered]

    # Collect all columns in insertion order, preserving top-level fields first
    all_columns = list(dict.fromkeys(
        col for row in rows for col in row
    ))

    print(f"Writing {len(rows)} rows with {len(all_columns)} columns to {OUTPUT_FILE} ...")
    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=all_columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    print("Done.")


if __name__ == "__main__":
    main()
