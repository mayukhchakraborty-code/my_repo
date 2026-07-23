#!/usr/bin/env python3
"""
Phase 3: AI-Based Anomaly Validation
Maritime Noon Report Data Validator - Claude Haiku Integration

Reads Tier 2 soft rule anomalies from Snowflake and uses Claude Haiku to judge
each anomaly as either "valid_exception" (acceptable in maritime context) or
"data_error" (genuine data quality issue).

Usage:
    python phase3_ai_validator.py --limit 100 --batch-size 50
    python phase3_ai_validator.py --vessel-imo 1234567 --confidence 0.8
"""

import json
import os
import sys
import argparse
from datetime import datetime
from typing import Optional, List, Dict, Any
import logging

try:
    import anthropic
    from snowflake.connector import connect
    from snowflake.connector.pandas_tools import write_pandas
except ImportError as e:
    print(f"❌ Missing required package: {e}")
    print("Install with: pip install anthropic snowflake-connector-python")
    sys.exit(1)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# ============================================================================
# CONSTANTS
# ============================================================================

SNOWFLAKE_CONFIG = {
    'account': os.getenv('SNOWFLAKE_ACCOUNT', 'YOUR_ACCOUNT_ID'),
    'user': os.getenv('SNOWFLAKE_USER', 'YOUR_USERNAME'),
    'password': os.getenv('SNOWFLAKE_PASSWORD', 'YOUR_PASSWORD'),
    'warehouse': os.getenv('SNOWFLAKE_WAREHOUSE', 'COMPUTE_WH'),
    'database': 'dev_playground',
    'schema': 'hapag_lloyd_test',
}

CLAUDE_MODEL = 'claude-haiku-4-5-20251001'
DEFAULT_BATCH_SIZE = 50
DEFAULT_LIMIT = 1000

# Maritime context for Claude
MARITIME_CONTEXT = """You are an expert maritime data validator with deep knowledge of:
- International Maritime Organization (IMO) regulations
- Ship operations and navigation procedures
- Engine performance and fuel consumption patterns
- Weather systems and their effects on vessel operations
- Cargo handling and ballast operations
- Common data logging practices and sensor limitations

Your role is to judge maritime noon report anomalies in context. Some anomalies may be
perfectly valid due to maritime operations (storms, ballast, port maneuvers, sensor drift).
Others indicate genuine data quality issues that need correction."""

ANOMALY_EXAMPLES = {
    'NA-ANOM-01': {
        'name': 'Speed deviation > 2 knots',
        'description': 'Large difference between observed and logged speed',
        'valid_examples': [
            'Heavy sea state causing GPS drift while ship maintains consistent logged speed',
            'Current effects in narrow channel',
            'Sensor calibration drift (minor)',
        ],
        'error_examples': [
            'GPS failure with manual entry error',
            'Calculation error in speed conversion',
            'Duplicate/shifted timestamp causing false variance',
        ]
    },
    'NA-ANOM-02': {
        'name': 'Observed speed 3x above baseline',
        'description': 'Current voyage speed significantly exceeds historical average',
        'valid_examples': [
            'Strong favorable currents (e.g., Gulf Stream)',
            'Different route with better sea conditions',
            'Engine upgrade or optimization',
            'Lighter cargo load affecting performance',
        ],
        'error_examples': [
            'Unit conversion error (knots vs km/h)',
            'Duplicate speed values',
            'Data entry typo (2.5 entered as 25)',
        ]
    },
    'NA-ANOM-03': {
        'name': 'Heavy weather + minimal speed variance',
        'description': 'Beaufort > 5 but observed/logged speed very similar',
        'valid_examples': [
            'Storm approaching but wind direction prevents significant speed effect',
            'Protected waters despite high swell',
            'Modern ship stabilization systems',
        ],
        'error_examples': [
            'Speed logging failure (stuck at previous value)',
            'Beaufort scale misread or entered incorrectly',
        ]
    },
    'NA-ANOM-04': {
        'name': 'Draft change > 1m without ballast op',
        'description': 'Significant draft change without recorded ballast operation',
        'valid_examples': [
            'Natural settling of cargo/bunkers',
            'Fuel consumption reducing draft automatically',
            'Trim adjustment for efficiency (minor ballast)',
            'Sensor drift in draft gauges',
        ],
        'error_examples': [
            'Failed ballast operation logging',
            'Draft gauge sensor malfunction',
            'Data entry error or duplicate reading',
        ]
    },
    'CO-ANOM-01': {
        'name': 'Fuel consumption 3x baseline',
        'description': 'Current fuel consumption significantly exceeds historical average',
        'valid_examples': [
            'Heavy weather forcing increased power',
            'Route deviation requiring higher speeds',
            'Engine fouling/degradation (operational)',
            'Cold weather reducing fuel efficiency',
        ],
        'error_examples': [
            'Calculation error in consumption formula',
            'Unit conversion error',
            'Duplicate fuel transfer logged as consumption',
        ]
    },
    'CO-ANOM-02': {
        'name': 'Fuel consumption 20% above max',
        'description': 'Current fuel burn exceeds historical maximum by significant margin',
        'valid_examples': [
            'Maximum power operation for schedule recovery',
            'Extreme weather conditions',
            'Heavy cargo requiring extra power',
        ],
        'error_examples': [
            'Typo in consumption value (missing decimal)',
            'Accumulated error from previous reports',
        ]
    },
    'EN-ANOM-01': {
        'name': 'ME power reported but zero consumption',
        'description': 'Main engine shows power but no fuel consumption',
        'valid_examples': [
            'Short maneuvering period not yet reflected in consumption (timing)',
            'Towing or auxiliary power operation',
        ],
        'error_examples': [
            'Missing fuel consumption value in logging',
            'Separate ME data from consumption data (merge error)',
            'Calculation formula error',
        ]
    },
    'RE-ANOM-01': {
        'name': 'Report duration < 6 minutes',
        'description': 'Reporting period extremely short',
        'valid_examples': [
            'Port call with rapid departure',
            'Emergency maneuvering window',
        ],
        'error_examples': [
            'Time entry error (HH:MM swap)',
            'Duplicate report with wrong timestamp',
        ]
    },
    'RE-ANOM-02': {
        'name': 'Report duration > 24 hours',
        'description': 'Reporting period extends beyond standard 24-hour window',
        'valid_examples': [
            'Intentional extended reporting period',
            'Timezone handling in automated systems',
        ],
        'error_examples': [
            'Date entry error (date format misread)',
            'Manual report combining multiple days',
        ]
    },
}

# ============================================================================
# SNOWFLAKE CONNECTION
# ============================================================================

def connect_snowflake() -> 'snowflake.connector.SnowflakeConnection':
    """Establish Snowflake connection."""
    try:
        conn = connect(**SNOWFLAKE_CONFIG)
        logger.info("✅ Connected to Snowflake")
        return conn
    except Exception as e:
        logger.error(f"❌ Snowflake connection failed: {e}")
        sys.exit(1)

def fetch_anomalies(
    conn: 'snowflake.connector.SnowflakeConnection',
    limit: int = DEFAULT_LIMIT,
    min_confidence: float = 0.0,
    vessel_imo: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Fetch anomalies from Snowflake test_soft_rules_failures table."""

    query = """
    SELECT
        row_number,
        report_id,
        vessel_imo,
        report_type,
        rule_id,
        anomaly_confidence,
        error_message
    FROM dev_playground.test_results.test_soft_rules_failures
    WHERE anomaly_confidence >= ?
    """

    params = [min_confidence]

    if vessel_imo:
        query += " AND vessel_imo = ?"
        params.append(vessel_imo)

    query += f" ORDER BY anomaly_confidence DESC LIMIT {limit}"

    try:
        cursor = conn.cursor()
        cursor.execute(query, params)
        columns = [desc[0] for desc in cursor.description]

        anomalies = []
        for row in cursor.fetchall():
            anomalies.append(dict(zip(columns, row)))

        logger.info(f"✅ Fetched {len(anomalies)} anomalies from Snowflake")
        return anomalies
    except Exception as e:
        logger.error(f"❌ Failed to fetch anomalies: {e}")
        sys.exit(1)

# ============================================================================
# CLAUDE AI VALIDATION
# ============================================================================

def build_anomaly_prompt(anomalies: List[Dict[str, Any]]) -> str:
    """Build batch prompt for anomaly validation."""

    anomaly_descriptions = []

    for i, anom in enumerate(anomalies, 1):
        rule_id = anom['rule_id']
        context = ANOMALY_EXAMPLES.get(rule_id, {})

        desc = f"""
Anomaly #{i}:
  Row: {anom['row_number']}
  Report ID: {anom['report_id']}
  Vessel IMO: {anom['vessel_imo']}
  Report Type: {anom['report_type']}
  Rule: {rule_id}
  Confidence: {anom['anomaly_confidence']:.2f}
  Issue: {anom['error_message']}
"""

        if context:
            desc += f"""
  Rule Name: {context['name']}
  Description: {context['description']}
  Common Valid Cases: {', '.join(context.get('valid_examples', ['N/A']))}
  Common Error Cases: {', '.join(context.get('error_examples', ['N/A']))}
"""

        anomaly_descriptions.append(desc)

    prompt = f"""{MARITIME_CONTEXT}

You will evaluate {len(anomalies)} anomalies from maritime noon reports.

For each anomaly, respond with ONLY a JSON object (no markdown, no extra text):
{{
  "row_number": <number>,
  "verdict": "<valid_exception|data_error>",
  "confidence": <0.0-1.0>,
  "reasoning": "<brief explanation>"
}}

After all anomalies, add a JSON array:
[
  {{"row_number": ..., "verdict": ..., ...}},
  ...
]

Anomalies to evaluate:
{''.join(anomaly_descriptions)}

Evaluation criteria:
- "valid_exception": Anomaly is explainable by legitimate maritime operations
- "data_error": Anomaly indicates a data quality issue requiring correction

Consider context carefully. Minor anomalies in complex maritime operations are often valid.
Focus on significant deviations that suggest data entry errors or sensor failures.

Return ONLY the JSON array of verdicts, nothing else."""

    return prompt

def validate_anomalies_batch(
    anomalies: List[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Use Claude Haiku to validate a batch of anomalies."""

    if not anomalies:
        logger.warning("⚠️ No anomalies to validate")
        return []

    client = anthropic.Anthropic(api_key=os.getenv('ANTHROPIC_API_KEY'))

    prompt = build_anomaly_prompt(anomalies)

    try:
        logger.info(f"📡 Sending {len(anomalies)} anomalies to Claude Haiku...")

        message = client.messages.create(
            model=CLAUDE_MODEL,
            max_tokens=2000,
            messages=[
                {"role": "user", "content": prompt}
            ]
        )

        response_text = message.content[0].text.strip()

        # Extract JSON from response
        # Try to find JSON array
        try:
            # Look for [ ... ]
            start_idx = response_text.find('[')
            end_idx = response_text.rfind(']') + 1

            if start_idx >= 0 and end_idx > start_idx:
                json_str = response_text[start_idx:end_idx]
                verdicts = json.loads(json_str)
            else:
                logger.error(f"❌ Could not find JSON array in response:\n{response_text}")
                return []
        except json.JSONDecodeError as e:
            logger.error(f"❌ Failed to parse Claude response as JSON: {e}")
            logger.error(f"Response:\n{response_text}")
            return []

        logger.info(f"✅ Claude Haiku validated {len(verdicts)} anomalies")
        return verdicts

    except Exception as e:
        logger.error(f"❌ Claude API call failed: {e}")
        return []

# ============================================================================
# SNOWFLAKE RESULTS STORAGE
# ============================================================================

def store_verdicts(
    conn: 'snowflake.connector.SnowflakeConnection',
    verdicts: List[Dict[str, Any]]
) -> bool:
    """Store AI verdicts back to Snowflake."""

    if not verdicts:
        logger.warning("⚠️ No verdicts to store")
        return False

    try:
        cursor = conn.cursor()

        for verdict in verdicts:
            update_query = """
            UPDATE dev_playground.test_results.test_soft_rules_failures
            SET
                ai_verdict = %s,
                ai_confidence = %s,
                ai_reasoning = %s,
                validated_at = CURRENT_TIMESTAMP()
            WHERE row_number = %s
            """

            cursor.execute(update_query, [
                verdict.get('verdict', 'unknown'),
                float(verdict.get('confidence', 0.0)),
                verdict.get('reasoning', ''),
                int(verdict.get('row_number', 0))
            ])

        conn.commit()
        logger.info(f"✅ Stored {len(verdicts)} verdicts in Snowflake")
        return True

    except Exception as e:
        logger.error(f"❌ Failed to store verdicts: {e}")
        return False

# ============================================================================
# REPORTING
# ============================================================================

def generate_report(
    conn: 'snowflake.connector.SnowflakeConnection',
    total_processed: int,
    total_valid: int,
    total_errors: int
) -> None:
    """Generate validation summary report."""

    print("\n" + "="*80)
    print("PHASE 3: AI VALIDATION RESULTS")
    print("="*80)

    print(f"\n📊 Summary Statistics:")
    print(f"   Total Anomalies Processed: {total_processed}")
    print(f"   Valid Exceptions: {total_valid} ({100*total_valid/max(1, total_processed):.1f}%)")
    print(f"   Data Errors: {total_errors} ({100*total_errors/max(1, total_processed):.1f}%)")

    # Query Snowflake for detailed breakdown
    try:
        cursor = conn.cursor()

        cursor.execute("""
        SELECT
            rule_id,
            COUNT(*) as total,
            SUM(CASE WHEN ai_verdict = 'valid_exception' THEN 1 ELSE 0 END) as valid_count,
            SUM(CASE WHEN ai_verdict = 'data_error' THEN 1 ELSE 0 END) as error_count,
            ROUND(AVG(ai_confidence), 2) as avg_ai_confidence
        FROM dev_playground.test_results.test_soft_rules_failures
        WHERE ai_verdict IS NOT NULL
        GROUP BY rule_id
        ORDER BY total DESC
        """)

        results = cursor.fetchall()

        if results:
            print(f"\n📋 Breakdown by Anomaly Type:")
            print(f"   {'Rule':<15} {'Total':<8} {'Valid':<8} {'Errors':<8} {'Avg Conf':<10}")
            print(f"   {'-'*60}")

            for row in results:
                rule_id, total, valid_count, error_count, avg_conf = row
                print(f"   {rule_id:<15} {total:<8} {valid_count or 0:<8} {error_count or 0:<8} {avg_conf or 0:<10.2f}")

    except Exception as e:
        logger.error(f"Failed to generate detailed report: {e}")

    print("\n" + "="*80)
    print("Phase 3 Complete! AI Validation Results stored in Snowflake.")
    print("="*80 + "\n")

# ============================================================================
# MAIN EXECUTION
# ============================================================================

def main():
    """Main execution flow."""

    parser = argparse.ArgumentParser(
        description='Phase 3: AI-Based Anomaly Validation for Maritime Reports'
    )
    parser.add_argument(
        '--limit',
        type=int,
        default=DEFAULT_LIMIT,
        help=f'Maximum anomalies to process (default: {DEFAULT_LIMIT})'
    )
    parser.add_argument(
        '--batch-size',
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f'Anomalies per Claude call (default: {DEFAULT_BATCH_SIZE})'
    )
    parser.add_argument(
        '--min-confidence',
        type=float,
        default=0.0,
        help='Only process anomalies with confidence >= this value (default: 0.0)'
    )
    parser.add_argument(
        '--vessel-imo',
        type=str,
        default=None,
        help='Filter by specific vessel IMO (optional)'
    )

    args = parser.parse_args()

    logger.info(f"🚀 Starting Phase 3 AI Validation")
    logger.info(f"   Limit: {args.limit}")
    logger.info(f"   Batch size: {args.batch_size}")
    logger.info(f"   Min confidence: {args.min_confidence}")

    # Connect to Snowflake
    conn = connect_snowflake()

    # Fetch anomalies
    anomalies = fetch_anomalies(
        conn,
        limit=args.limit,
        min_confidence=args.min_confidence,
        vessel_imo=args.vessel_imo
    )

    if not anomalies:
        logger.warning("⚠️ No anomalies found to validate")
        conn.close()
        return

    # Process in batches
    total_processed = 0
    total_valid = 0
    total_errors = 0

    for i in range(0, len(anomalies), args.batch_size):
        batch = anomalies[i:i + args.batch_size]
        batch_num = (i // args.batch_size) + 1
        total_batches = (len(anomalies) + args.batch_size - 1) // args.batch_size

        logger.info(f"\n📦 Processing batch {batch_num}/{total_batches} ({len(batch)} anomalies)...")

        # Validate batch with Claude
        verdicts = validate_anomalies_batch(batch)

        if verdicts:
            # Store results
            store_verdicts(conn, verdicts)

            # Track statistics
            total_processed += len(verdicts)
            valid_count = sum(1 for v in verdicts if v.get('verdict') == 'valid_exception')
            error_count = sum(1 for v in verdicts if v.get('verdict') == 'data_error')

            total_valid += valid_count
            total_errors += error_count

            logger.info(f"   ✅ {valid_count} valid exceptions, {error_count} data errors")

    # Generate report
    generate_report(conn, total_processed, total_valid, total_errors)

    # Close connection
    conn.close()
    logger.info("✅ Phase 3 complete!")

if __name__ == '__main__':
    main()
