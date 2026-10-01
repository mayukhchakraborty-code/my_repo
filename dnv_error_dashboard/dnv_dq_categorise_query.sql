WITH src AS (

    SELECT
        ROW_NUMBER() OVER (ORDER BY 1) AS ROW_ID,   -- swap in your real PK if you have one
        CHECK_NUMBER,
        CHECK_NAME,
        DETAILS
    FROM prod_customer_data.dnv_integration.enriched_dnv_errors

)
-- ---------------------------------------------------------------------------
-- STEP 0.  Undo DNV's truncation.
-- DETAILS is cut at 1500 / 4000 characters, mid-sentence. Drop that dangling
-- fragment, otherwise every cut-off point becomes its own category.
-- Short messages that simply end without a full stop are left alone.
-- ---------------------------------------------------------------------------
, s0 AS (
    SELECT
        ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        CASE
            WHEN LENGTH(DETAILS) >= 1500
             AND RIGHT(RTRIM(DETAILS), 1) <> '.'
             AND POSITION(' .' IN REVERSE(DETAILS)) > 0
            THEN LEFT(DETAILS, LENGTH(DETAILS) - POSITION(' .' IN REVERSE(DETAILS)))
            ELSE DETAILS
        END AS T
    FROM src
)
    -- 1. collapse all whitespace to single spaces
    , s1 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\s+', ' ', 1, 0, 'c') AS T FROM s0)
    -- 2. ROB is missing for BDN Number ___ on ___
    , s2 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(ROB is missing for BDN Number )([^.<>]|\\.[^ <>])*( on )([^.<>]|\\.[^ <>])*(\\.)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s1)
    -- 3. BDN ___ is reported in more than one ROB column at event ___
    , s3 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( is reported in more than one ROB column at event )([^.<>]|\\.[^ <>])*(\\.)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s2)
    -- 4. Invalid fuel type reported on BDN ___  (id may contain dots)
    , s4 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Invalid fuel type reported on BDN )([^.<>]|\\.[^ <>])*(\\.)', '\\1<bdn_id>\\3', 1, 0, 'c') AS T FROM s3)
    -- 5. list of failing events
    , s5 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Events failing: )([^.<>]|\\.[^ <>])*(\\.)', '\\1<event_list>\\3', 1, 0, 'c') AS T FROM s4)
    -- 6. ROB value for ___ is missing on ___. Please double check
    , s6 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(ROB value for )([^.<>]|\\.[^ <>])*( is missing on )([^.<>]|\\.[^ <>])*(\\.)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s5)
    -- 7. BDN Number ___ was reported without corresponding consumption on ___
    , s7 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN Number )([^.<>]|\\.[^ <>])*( was reported without corresponding consumption on )([^.<>]|\\.[^ <>])*(\\.)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s6)
    -- 8. BDN ___ reported on ___ does not exist in the Bunker Report
    , s8 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( reported on )([^.<>]|\\.[^ <>])*( does not exist in the Bunker Report)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s7)
    -- 9. BDN ___ reported ___ does not exist in bunker record list
    , s9 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( reported )([^.<>]|\\.[^ <>])*( does not exist in bunker record list)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s8)
    -- 10. BDN ___ bunkered on ___ does not have unique BDN number
    , s10 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( bunkered on )([^.<>]|\\.[^ <>])*( does not have unique BDN number)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s9)
    -- 11. Invalid fuel type reported on BDN ___
    , s11 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Invalid fuel type reported on BDN )([^.<>]|\\.[^ <>])+', '\\1<bdn_id>', 1, 0, 'c') AS T FROM s10)
    -- 12. fuel lot before 'contained in consumed BDN'
    , s12 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '[A-Za-z0-9][A-Za-z0-9 ._%+-]*( contained in consumed BDN )', '<bdn_lot>\\1', 1, 0, 'c') AS T FROM s11)
    -- 13. consumed BDN ___
    , s13 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(consumed BDN )[^<>\\s]+', '\\1<bdn_id>', 1, 0, 'c') AS T FROM s12)
    -- 14. collapse repeated unapproved-BDN lines into one
    , s14 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(<bdn_lot> contained in consumed BDN <bdn_id> )(<bdn_lot> contained in consumed BDN <bdn_id> )+', '\\1', 1, 0, 'c') AS T FROM s13)
    -- 15. unapproved BDN listed bare
    , s15 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Your unapproved BDN\\(s\\) are: )[^<>]*( Please use either)', '\\1<bdn_id>\\2', 1, 0, 'c') AS T FROM s14)
    -- 16. bare id trailing the structured lines
    , s16 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(consumed BDN <bdn_id> )[^<>]+( Please use either)', '\\1<bdn_id>\\2', 1, 0, 'c') AS T FROM s15)
    -- 17. ROB value for ___ is missing  (fallback)
    , s17 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(ROB value for )([^.<>]|\\.[^ <>])*( is missing)', '\\1<bdn_id>\\3', 1, 0, 'c') AS T FROM s16)
    -- 18. BDN Number ___ was reported  (fallback)
    , s18 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN Number )([^.<>]|\\.[^ <>])*( was reported)', '\\1<bdn_id>\\3', 1, 0, 'c') AS T FROM s17)
    -- 19. BDN ___ + known verb phrase  (fallback)
    , s19 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( reported on| bunkered on| does not exist| does not have| was reported)', '\\1<bdn_id>\\3', 1, 0, 'c') AS T FROM s18)
    -- 20. reported on BDN ___.  (fallback)
    , s20 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(on BDN )([^.<>]|\\.[^ <>])+', '\\1<bdn_id>', 1, 0, 'c') AS T FROM s19)
    -- 21. date with a time
    , s21 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\d{4}[-/]\\d{2}[-/]\\d{2}[ T]\\d{2}:\\d{2}(:\\d{2})?', '<date>', 1, 0, 'c') AS T FROM s20)
    -- 22. date without a time
    , s22 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\d{4}[-/]\\d{2}[-/]\\d{2}', '<date>', 1, 0, 'c') AS T FROM s21)
    -- 23. date, 13Aug2025 style
    , s23 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\d{1,2}[A-Za-z]{3}\\d{4}', '<date>', 1, 0, 'c') AS T FROM s22)
    -- 24. latitude / longitude pair
    , s24 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, 'position -?\\d+\\.\\d+ and -?\\d+\\.\\d+', 'position <lat> and <lon>', 1, 0, 'c') AS T FROM s23)
    -- 25. fuel after 'Fuel type:'
    , s25 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Fuel type: )(HFO|LFO|VLSFO|ULSFO|HSFO|LSFO|MDOMGO|MDO|MGO|LNG|LPGP|LPGB|LPG|MEOH|METHANOL|ETHANOL|BIO[A-Z_]*|B100[A-Z_]*|DMA|DMB|DMZ|RME|RMG|UNKNOWN)', '\\1<fuel>', 1, 0, 'c') AS T FROM s24)
    -- 26. fuel list after 'margin for'
    , s26 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(margin for )[A-Za-z0-9;, ]*(\\. Please)', '\\1<fuel_list>\\2', 1, 0, 'c') AS T FROM s25)
    -- 27. fuel list after 'Monitoring Plan:'
    , s27 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Monitoring Plan: )[A-Za-z0-9;, ]*(\\. Please)', '\\1<fuel_list>\\2', 1, 0, 'c') AS T FROM s26)
    -- 28. fuel in 'total ___ consumption'
    , s28 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(total )(HFO|LFO|VLSFO|ULSFO|HSFO|LSFO|MDOMGO|MDO|MGO|LNG|LPGP|LPGB|LPG|MEOH|METHANOL|ETHANOL|BIO[A-Z_]*|B100[A-Z_]*|DMA|DMB|DMZ|RME|RMG|UNKNOWN)( consumption)', '\\1<fuel>\\3', 1, 0, 'c') AS T FROM s27)
    -- 29. UNLOCODE ___ at / is / does
    , s29 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(UNLOCODE )([A-Z0-9]{2,}|\\?)( at | is | does )', '\\1<unlocode>\\3', 1, 0, 'c') AS T FROM s28)
    -- 30. UN/LOCODE of ___
    , s30 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(UN/LOCODE of )([A-Z0-9]{2,}|\\?)', '\\1<unlocode>', 1, 0, 'c') AS T FROM s29)
    -- 31. previous UNLOCODE ___
    , s31 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(previous UNLOCODE )([A-Z0-9]{2,}|\\?)', '\\1<unlocode>', 1, 0, 'c') AS T FROM s30)
    -- 32. port code in brackets, e.g. Departure port (SGSI)  - catches 2-4 letter codes
    , s32 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '((Departure|Destination|Arrival)[a-z ]* \\()[A-Z0-9?]{2,}(\\))', '\\1<unlocode>\\3', 1, 0, 'c') AS T FROM s31)
    -- 33. event type in '___ report on <date> has duration'
    , s33 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\b([A-Z]{4,})( report on )', '<event_type>\\2', 1, 0, 'c') AS T FROM s32)
    -- 34. protect ordinary 5-letter words
    , s34 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\b(NOTES|TOTAL|OTHER|UKMRV|START|MIXED|FIRST|MONTH|SHIPS|PORTS|EVENT|VALUE)\\b', 'zz\\1zz', 1, 0, 'c') AS T FROM s33)
    -- 35. UN/LOCODE
    , s35 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\b[A-Z]{5}\\b', '<unlocode>', 1, 0, 'c') AS T FROM s34)
    -- 36. un-protect
    , s36 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, 'zz([A-Z]{5})zz', '\\1', 1, 0, 'c') AS T FROM s35)
    -- 37. literal N/A port code
    , s37 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(port code )N/A', '\\1<unlocode>', 1, 0, 'c') AS T FROM s36)
    -- 38. missing-field list
    , s38 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(missing/incomplete: )[^.]+', '\\1<field_list>', 1, 0, 'c') AS T FROM s37)
    -- 39. percentage
    , s39 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '-?\\d+(\\.\\d+)? ?%', '<pct>', 1, 0, 'c') AS T FROM s38)
    -- 40. any remaining number
    , s40 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '-?\\d+(\\.\\d+)?', '<number>', 1, 0, 'c') AS T FROM s39)
    -- 41. leftover NaN sits in a numeric slot
    , s41 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\bNaN\\b', '<number>', 1, 0, 'c') AS T FROM s40)
    -- 42. ';' and '|' used as sentence separators
    , s42 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '[;|]\\s*([A-Z<])', '. \\1', 1, 0, 'c') AS T FROM s41)
    -- 43. squash double spaces
    , s43 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, ' +', ' ', 1, 0, 'c') AS T FROM s42)

    , masked AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS, TRIM(T) AS DETAILS_TEMPLATE FROM s43)
-- ---------------------------------------------------------------------------
-- Split into sentences, strip the trailing full stop (so "X" mid-message and
-- "X." at the end are recognised as the same sentence), drop duplicates,
-- and glue back together in the original order.
-- ---------------------------------------------------------------------------
, sentences AS (
    SELECT
        m.ROW_ID, m.CHECK_NUMBER, m.CHECK_NAME, m.DETAILS,
        f.INDEX                              AS SEQ,
        RTRIM(TRIM(f.VALUE::STRING), '.')    AS SENT
    FROM masked m,
         LATERAL FLATTEN(INPUT => SPLIT(m.DETAILS_TEMPLATE, '. ')) f
    WHERE RTRIM(TRIM(f.VALUE::STRING), '.') <> ''
)

-- ---------------------------------------------------------------------------
-- Issue split starts here. Everything above is the production chain, unchanged.
-- ---------------------------------------------------------------------------

-- keep the first occurrence of each sentence within a report, in original order
, deduped AS (
    SELECT
        ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS, SENT,
        ROW_NUMBER() OVER (PARTITION BY ROW_ID ORDER BY SEQ) AS RN
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (PARTITION BY s.ROW_ID, s.SENT ORDER BY s.SEQ) AS DUP
        FROM sentences s
    )
    WHERE DUP = 1
)

-- a sentence that is ever seen opening a report is an OPENER
, openers AS (
    SELECT DISTINCT SENT FROM deduped WHERE RN = 1
)

-- number the issues: each opener starts a new one
, flagged AS (
    SELECT
        d.*,
        IFF(d.RN = 1 OR o.SENT IS NOT NULL, 1, 0) AS IS_OPENER
    FROM deduped d
    LEFT JOIN openers o ON o.SENT = d.SENT
)
, numbered AS (
    SELECT
        f.*,
        SUM(IS_OPENER) OVER (
            PARTITION BY ROW_ID ORDER BY RN
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS ISSUE_NO
    FROM flagged f
)

-- one row per issue
, issue AS (
    SELECT
        ROW_ID,
        CHECK_NUMBER,
        CHECK_NAME,
        ISSUE_NO,
        ANY_VALUE(DETAILS) AS DETAILS,
        ARRAY_TO_STRING(ARRAY_AGG(SENT) WITHIN GROUP (ORDER BY RN), '. ') || '.' AS CATEGORY
    FROM numbered
    GROUP BY ROW_ID, CHECK_NUMBER, CHECK_NAME, ISSUE_NO
)

-- ---------------------------------------------------------------------------
-- OUTPUT: one row per distinct issue, with its own count.
-- ---------------------------------------------------------------------------
SELECT
    CHECK_NUMBER,
    CHECK_NAME,
    CATEGORY,
    COUNT(*)                                                                                    AS OCCURRENCES,
    SUM(COUNT(*)) OVER (PARTITION BY CHECK_NUMBER)                                              AS CHECK_TOTAL,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)                                          AS PCT_OF_ALL,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY CHECK_NUMBER), 2)                 AS PCT_OF_CHECK,
    ROUND(100.0 * SUM(COUNT(*)) OVER (PARTITION BY CHECK_NUMBER)/ SUM(COUNT(*)) OVER (), 2)     AS CHECK_PCT_OF_ALL,
    COUNT(DISTINCT ROW_ID)                                                                      AS REPORTS_AFFECTED,
    ANY_VALUE(DETAILS)                                                                          AS EXAMPLE_RAW
FROM issue
GROUP BY 1, 2, 3
ORDER BY CHECK_TOTAL DESC, OCCURRENCES DESC;

