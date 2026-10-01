-- Purpose: manual reference query to pull report data needed to fill in the
-- VesLink "Add Voyage" form by hand (start/end dates, port call arrival/departure).
--
-- Edit before running:
--   r.CUSTOMER_NAME  -> the tenant/customer name
--   (no IMO filter: covers all distinct IMOs under this customer/data_source)
--
-- Report-level PERIOD_START_GMT/PERIOD_END_GMT (the report's own reporting
-- period) are kept separate from OPERATING_CONDITION_INFO's own
-- PERIOD_START_GMT/PERIOD_END_GMT (the finer-grained window within that report
-- during which a given operating condition, e.g. NORMAL SAILING, BERTHING,
-- MANOEUVRING, applied) — one row per operating-condition window per report.
-- A report with no OPERATING_CONDITION_INFO rows still appears once, with the
-- oci.* columns NULL.

SELECT
    r.VESSEL_NAME,
    r.IMO,
    r.REPORT_TYPE,
    r.DATETIME_GMT,
    r.DATETIME_LOCAL,
    r.PERIOD_START_GMT          AS REPORT_PERIOD_START_GMT,
    r.PERIOD_END_GMT            AS REPORT_PERIOD_END_GMT,
    oci.OPERATING_CONDITION,
    oci.PERIOD_START_GMT        AS OPERATING_CONDITION_PERIOD_START_GMT,
    oci.PERIOD_END_GMT          AS OPERATING_CONDITION_PERIOD_END_GMT
FROM PROD_ACCESS.MDA_REPORTS.REPORTS r
LEFT JOIN PROD_ACCESS.MDA_REPORTS.OPERATING_CONDITION_INFO oci
    ON oci.REPORT_ID = r.REPORT_ID
WHERE r.DATA_SOURCE = 'vessel_reporting'
  AND r.CUSTOMER_NAME = 'ultranav'
  AND r.DELETED <> TRUE
ORDER BY r.IMO ASC, r.DATETIME_GMT ASC, oci.PERIOD_START_GMT ASC;
