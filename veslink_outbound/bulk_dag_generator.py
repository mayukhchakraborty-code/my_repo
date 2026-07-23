#!/usr/bin/env python3
"""
Snowflake Query & Replay Formatting Tool (CSV Processing Version)
Connects to Snowflake, reads inputs from a CSV file (Tenant, IMO, Reference_ID),
queries the raw reports table row-by-row, extracts external_message_id,
formats it into the replay JSON payload, and appends it to Column E.
"""

import json
import os
import sys
import re
import csv

# Try to import snowflake connector
try:
    import snowflake.connector
except ImportError:
    print("❌ Error: 'snowflake-connector-python' is not installed.")
    print("Please install it using: pip install snowflake-connector-python")
    sys.exit(1)

# Snowflake Connection Constants
SNOWFLAKE_CONFIG = {
    "account": "SIPNVNH-YQ43144",
    "user": "MAYUKH.CHAKRABORTY@ZERONORTH.COM",
    "warehouse": "ETL_WH_XSMALL",
    "database": "prod_customer_data",
    "schema": "veson_outbound",
    "role": "READER",
    "authenticator": "externalbrowser",
}


def get_snowflake_connection():
    """Establishes connection to Snowflake using constant configuration."""
    print("🔌 Connecting to Snowflake...")
    try:
        conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
        print("✅ Successfully connected to Snowflake!")
        return conn
    except Exception as e:
        print(f"❌ Connection failed: {e}")
        sys.exit(1)


def main():
    # 1. Ask for the CSV file path
    csv_path = input("Enter the CSV file path (default: table.csv): ").strip()
    if not csv_path:
        csv_path = "/Users/mayukh/Documents/My Repo/veslink_outbound/table.csv"

    if not os.path.exists(csv_path):
        print(f"❌ File not found: {csv_path}")
        sys.exit(1)

    print(f"📖 Reading CSV file: {csv_path}")
    
    # Read rows from CSV
    rows = []
    with open(csv_path, "r", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        header = next(reader)
        for row in reader:
            if row: # Skip empty rows
                rows.append(row)

    print(f"📊 Found {len(rows)} data rows. Header columns: {header}")

    # Determine column indexes (case-insensitive)
    # Expected columns: Company (Tenant), ID (IMO), Code (Reference ID)
    company_idx = -1
    id_idx = -1
    code_idx = -1

    for idx, col in enumerate(header):
        col_clean = col.lower().strip().replace("_", "").replace(" ", "")
        if "tenant" in col_clean or "company" in col_clean:
            company_idx = idx
        elif "reference" in col_clean or "code" in col_clean:
            code_idx = idx
        elif "imo" in col_clean or col_clean == "id":
            id_idx = idx

    # Validate column mapping
    if company_idx == -1 or id_idx == -1 or code_idx == -1:
        print("❌ Error: Could not automatically map columns from CSV header.")
        print(f"Expected column names matching 'Company'/'Tenant', 'ID'/'IMO', and 'Code'/'Reference ID'.")
        print(f"Actual headers: {header}")
        sys.exit(1)

    print(f"🔍 Mapping indices: Tenant={company_idx}, IMO={id_idx}, Reference ID={code_idx}")

    # Establish connection to Snowflake
    conn = get_snowflake_connection()
    cursor = conn.cursor()

    # Process each row
    updated_rows = []
    
    # Update header with "Payload" in column E (index 4)
    # Pad header to make sure it has at least 4 items, then append/set index 4
    new_header = list(header)
    while len(new_header) < 4:
        new_header.append("")
    
    if len(new_header) == 4:
        new_header.append("Payload")
    else:
        new_header[4] = "Payload"
        
    print("\n🚀 Starting query processing row-by-row...")

    try:
        for i, row in enumerate(rows, 1):
            tenant = row[company_idx].strip()
            imo_str = row[id_idx].strip()
            ref_id = row[code_idx].strip()

            # Parse IMO
            try:
                imo = int(imo_str)
            except ValueError:
                imo = imo_str

            print(f"[{i}/{len(rows)}] Querying: Tenant='{tenant}', IMO={imo}, Ref='{ref_id}'...")

            # SQL Query for this specific row
            query = """
            select
            external_message_id, tenant, reference_id, report_type, finish_date, voyage_number, imo, ingestion_time, submitted_date_utc, data
            from prod_customer_data.veson_outbound.VESSEL_REPORTING_RAW_REPORTS_FLATTENED flt
            where
            tenant = %s
            and imo = %s
            and reference_id = %s
            qualify(ROW_NUMBER() OVER(PARTITION BY reference_id, imo ORDER BY ingestion_time DESC) = 1)
            """
            
            external_message_ids = []
            try:
                cursor.execute(query, [tenant, imo, ref_id])
                query_rows = cursor.fetchall()
                columns = [desc[0].lower() for desc in cursor.description]
                
                # Map to dict and extract external_message_id
                records = [dict(zip(columns, qr)) for qr in query_rows]
                for rec in records:
                    ext_id = rec.get("external_message_id")
                    if ext_id is not None:
                        external_message_ids.append(str(ext_id))
                
                print(f"   Found {len(query_rows)} record(s). Extracted external IDs: {external_message_ids}")
            except Exception as q_err:
                print(f"   ⚠️ Query failed for this row: {q_err}")

            # Generate formatted payload
            inner_event = {
                "reports-replay": True,
                "tenant": tenant,
                "reference-ids": external_message_ids,
                "external-message-flag": True
            }
            outer_payload = {
                "event": json.dumps(inner_event)
            }
            payload_str = json.dumps(outer_payload)

            # Pad row if it has fewer than 4 columns, then append/set index 4 (column E)
            new_row = list(row)
            while len(new_row) < 4:
                new_row.append("")
            
            if len(new_row) == 4:
                new_row.append(payload_str)
            else:
                new_row[4] = payload_str
                
            updated_rows.append(new_row)

    finally:
        cursor.close()
        conn.close()
        print("\n🔒 Connection closed.")

    # 4. Write updated rows back to CSV (default: table_output.csv)
    output_path = "table_output.csv"
    print(f"\n✍️ Writing results to: {output_path}")
    
    with open(output_path, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(new_header)
        writer.writerows(updated_rows)

    print("✅ Completed successfully!")
    print(f"ℹ️ The final output CSV has been saved to '{output_path}'.")

    # Display the first few rows of output for confirmation
    print("\n👀 Preview of the first 3 rows of output:")
    for idx, row in enumerate(updated_rows[:3], 1):
        # Format for readability
        payload_preview = row[4][:80] + "..." if len(row[4]) > 80 else row[4]
        print(f"Row {idx}: Company={row[company_idx]}, ID={row[id_idx]}, Code={row[code_idx]} -> Payload={payload_preview}")


if __name__ == "__main__":
    main()
