#!/usr/bin/env python3
"""
Snowflake Query & Replay Formatting Tool
Connects to Snowflake, fetches records based on user-supplied tenant, imo, and reference IDs,
extracts external_message_id, and prints the formatted replay JSON payload.
"""

import json
import os
import sys
import re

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


def parse_reference_ids(raw_input):
    """
    Parses a string containing reference IDs (comma, space, or newline separated,
    with optional quotes) and returns a list of clean reference IDs.
    """
    if not raw_input:
        return []
    # Replace single/double quotes and brackets
    cleaned = re.sub(r"['\"\[\]()]+", "", raw_input)
    # Split by comma, semicolon, space, or newline
    tokens = re.split(r"[\s,;\n\r]+", cleaned)
    # Filter out empty strings
    return [t.strip() for t in tokens if t.strip()]


def main():
    # Connect to Snowflake
    conn = get_snowflake_connection()

    try:
        print("\n--- User Input Session ---")
        
        # 1. Get Tenant
        tenant = input("Enter Tenant (e.g., trafigura): ").strip()
        while not tenant:
            tenant = input("Tenant is required. Enter Tenant: ").strip()
        
        # 2. Get IMO
        imo_str = input("Enter IMO number (e.g., 9985681): ").strip()
        while not imo_str:
            imo_str = input("IMO is required. Enter IMO number: ").strip()
        try:
            imo = int(imo_str)
        except ValueError:
            # Fall back to string if not numeric
            imo = imo_str

        # 3. Get Reference ID(s)
        ref_input = input("Enter Reference ID(s) (comma-separated, e.g. 173k9xc-rk1, 173k27k-rk1): ").strip()
        while not ref_input:
            ref_input = input("At least one Reference ID is required: ").strip()
        
        reference_ids = parse_reference_ids(ref_input)
        print(f"Parsed {len(reference_ids)} reference ID(s): {reference_ids}")

        # Construct parameter placeholders for IN clause
        placeholders = ", ".join(["%s"] * len(reference_ids))
        
        # SQL Query as requested
        query = f"""
        select
        external_message_id, tenant, reference_id, report_type, finish_date, voyage_number, imo, ingestion_time, submitted_date_utc, data
        from prod_customer_data.veson_outbound.VESSEL_REPORTING_RAW_REPORTS_FLATTENED flt
        where
        tenant = %s
        and imo = %s
        and reference_id in ({placeholders})
        qualify(ROW_NUMBER() OVER(PARTITION BY reference_id, imo ORDER BY ingestion_time DESC) = 1)
        limit 100
        """
        
        # Parameters to bind safely
        params = [tenant, imo] + reference_ids

        print("\n🔍 Executing query in Snowflake...")
        cursor = conn.cursor()
        cursor.execute(query, params)
        
        # Fetch results
        rows = cursor.fetchall()
        columns = [desc[0].lower() for desc in cursor.description]
        print(f"✅ Query complete. Found {len(rows)} records.")

        # Map to dict list
        records = [dict(zip(columns, row)) for row in rows]

        # Extract external_message_id
        external_message_ids = []
        for rec in records:
            ext_id = rec.get("external_message_id")
            if ext_id is not None:
                external_message_ids.append(str(ext_id))

        if len(rows) == 0:
            print("\n⚠️ No records found matching the specified Tenant, IMO, and Reference ID combination.")
            print("🔍 Running diagnostic query to search for these Reference ID(s) globally...")
            diag_query = f"""
            select tenant, imo, reference_id, external_message_id, ingestion_time
            from prod_customer_data.veson_outbound.VESSEL_REPORTING_RAW_REPORTS_FLATTENED
            where reference_id in ({placeholders})
            order by ingestion_time desc
            limit 10
            """
            try:
                diag_cursor = conn.cursor()
                diag_cursor.execute(diag_query, reference_ids)
                diag_rows = diag_cursor.fetchall()
                if diag_rows:
                    print(f"💡 Found {len(diag_rows)} record(s) matching your Reference ID(s) globally:")
                    for d_row in diag_rows:
                        print(f"   - Reference ID: {d_row[2]} | Tenant in DB: '{d_row[0]}' | IMO in DB: {d_row[1]} | External Message ID: {d_row[3]}")
                    print("\n💡 Please check if you entered the correct Tenant and IMO filters.")
                else:
                    print("❌ Diagnostic: No records with these Reference ID(s) exist in the table at all.")
            except Exception as diag_err:
                print(f"⚠️ Diagnostic query failed: {diag_err}")
        else:
            print("\n📋 Retrieved Records Summary:")
            print(f"   {'Reference ID':<20} | {'External Message ID':<40} | {'Ingestion Time':<25}")
            print(f"   {'-'*90}")
            for rec in records:
                print(f"   {str(rec.get('reference_id')):<20} | {str(rec.get('external_message_id')):<40} | {str(rec.get('ingestion_time')):<25}")

        print(f"\n📥 Extracted {len(external_message_ids)} external_message_id(s): {external_message_ids}")

        # Format output payload as requested:
        inner_event = {
            "reports-replay": True,
            "tenant": tenant,
            "reference-ids": external_message_ids,
            "external-message-flag": True
        }
        
        outer_payload = {
            "event": json.dumps(inner_event)
        }

        print("\n✨ Formatted Output Payload:")
        print(json.dumps(outer_payload, indent=2))

    finally:
        conn.close()
        print("\n🔒 Connection closed.")


if __name__ == "__main__":
    main()
