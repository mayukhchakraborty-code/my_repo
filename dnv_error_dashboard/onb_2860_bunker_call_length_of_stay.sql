-- ONB-2860: Ultranav — Average Length of Stay for Bunker Calls
-- https://linear.app/zeronorth/issue/ONB-2860
--
-- Tenant: ultranav (ticket title says "Ultrabulk" but the tenant confirmed
-- with the requester is 'ultranav' — 'ultrabulk' has almost no data and none
-- at these ports).
-- Ports: Algeciras, Gibraltar, Las Palmas (grouping known name variants below;
-- excludes 'Las Palmas (Arg)' / 'Rio Parana De Las Palmas', which are a
-- different port in Argentina, not Las Palmas de Gran Canaria).
-- Period: 2025-12-01 to 2026-02-28 (by arrival date).
-- Purpose: BUNKERING, per r.CURRENT_PORT_PURPOSE / r.CONDITION_PORT_STAY_REASON
-- on the ARRIVAL report.
--
-- Method: pairs each ARRIVAL with the next DEPARTURE for the same vessel
-- (same pattern as the idle_stay_detection golden query), keeping only
-- completed stays (a DEPARTURE was actually reported) at the target ports
-- with a bunkering purpose.

WITH port_events AS (
    SELECT
        r.IMO,
        r.VESSEL_NAME,
        r.REPORT_TYPE,
        COALESCE(r.CURRENT_PORT, r.ORIGIN_PORT) AS port,
        r.CURRENT_PORT_PURPOSE,
        r.CONDITION_PORT_STAY_REASON,
        r.DATETIME_GMT AS event_time,
        LEAD(r.REPORT_TYPE)  OVER (PARTITION BY r.IMO ORDER BY r.DATETIME_GMT) AS next_type,
        LEAD(r.DATETIME_GMT) OVER (PARTITION BY r.IMO ORDER BY r.DATETIME_GMT) AS next_time
    FROM prod_access.mda_reports.reports r
    WHERE r.DATA_SOURCE = 'vessel_reporting'
      AND r.CUSTOMER_NAME = 'ultranav'
      AND r.REPORT_TYPE IN ('ARRIVAL', 'DEPARTURE')
      AND r.DELETED <> TRUE
),
bunker_calls AS (
    SELECT
        IMO,
        VESSEL_NAME,
        CASE
            WHEN port = 'Algeciras'                              THEN 'Algeciras'
            WHEN port IN ('Gibraltar', 'Offshore Gibraltar')      THEN 'Gibraltar'
            WHEN port IN ('Las Palmas', 'Puerto De La Luz Y Las Palmas') THEN 'Las Palmas'
        END AS port_group,
        event_time AS arrived_at,
        next_time  AS departed_at,
        DATEDIFF('hour', event_time, next_time) / 24.0 AS length_of_stay_days
    FROM port_events
    WHERE REPORT_TYPE = 'ARRIVAL'
      AND next_type = 'DEPARTURE'                     -- completed stays only
      AND (CURRENT_PORT_PURPOSE = 'BUNKERING' OR CONDITION_PORT_STAY_REASON = 'BUNKERING')
      AND port IN ('Algeciras', 'Gibraltar', 'Offshore Gibraltar',
                    'Las Palmas', 'Puerto De La Luz Y Las Palmas')
      AND event_time >= '2025-12-01' AND event_time < '2026-03-01'
)
SELECT
    port_group AS port,
    COUNT(*)                              AS bunker_calls,
    AVG(length_of_stay_days)              AS avg_length_of_stay_days,
    MIN(length_of_stay_days)              AS min_length_of_stay_days,
    MAX(length_of_stay_days)              AS max_length_of_stay_days
FROM bunker_calls
GROUP BY port_group

UNION ALL

SELECT
    'ALL PORTS (OVERALL)' AS port,
    COUNT(*),
    AVG(length_of_stay_days),
    MIN(length_of_stay_days),
    MAX(length_of_stay_days)
FROM bunker_calls

ORDER BY port;
