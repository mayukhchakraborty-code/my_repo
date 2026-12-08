-- =====================================================================================
-- Deploy the Veslink KPI dashboard as a Streamlit app in Snowsight.
-- NOT run by Claude. Run it yourself when you decide to deploy; it creates objects
-- (a stage and a Streamlit app). The app itself only runs SELECT queries.
-- Fill in the 3 placeholders: <APP_DB>, <APP_SCHEMA>, <WAREHOUSE>.
-- The owning role needs SELECT on:
--   PROD_CUSTOMER_DATA.VESSEL_REPORTING.{VESLINK_SUBMIT, VESON_OUTBOUND_INTERNAL_ERROR_LOGS,
--                                         RAW_REPORTS_FLATTENED_BOOKKEEPING}
--   PROD_CUSTOMER_DATA.VESON_OUTBOUND.VESSEL_REPORTING_RAW_REPORTS_FLATTENED
-- =====================================================================================

create stage if not exists <APP_DB>.<APP_SCHEMA>.veslink_kpi_stage
  directory = (enable = true);

-- Upload the files (from this folder, with SnowSQL or `snow stage copy`; or use the
-- Snowsight stage UI: Data > <APP_DB> > <APP_SCHEMA> > Stages > veslink_kpi_stage > + Files,
-- keeping the utils/ folder):
-- PUT file://streamlit_app.py           @<APP_DB>.<APP_SCHEMA>.veslink_kpi_stage/        overwrite=true auto_compress=false;
-- PUT file://environment.yml            @<APP_DB>.<APP_SCHEMA>.veslink_kpi_stage/        overwrite=true auto_compress=false;
-- PUT file://utils/__init__.py          @<APP_DB>.<APP_SCHEMA>.veslink_kpi_stage/utils/  overwrite=true auto_compress=false;
-- PUT file://utils/snowflake_session.py @<APP_DB>.<APP_SCHEMA>.veslink_kpi_stage/utils/  overwrite=true auto_compress=false;
-- PUT file://utils/kpi_utils.py         @<APP_DB>.<APP_SCHEMA>.veslink_kpi_stage/utils/  overwrite=true auto_compress=false;
-- PUT file://utils/pdf_report.py        @<APP_DB>.<APP_SCHEMA>.veslink_kpi_stage/utils/  overwrite=true auto_compress=false;

create or replace streamlit <APP_DB>.<APP_SCHEMA>.veslink_kpi_dashboard
  root_location   = '@<APP_DB>.<APP_SCHEMA>.veslink_kpi_stage'
  main_file       = 'streamlit_app.py'
  query_warehouse = <WAREHOUSE>
  title           = 'Veslink Outbound KPIs';

-- Open it: Snowsight > Projects > Streamlit > Veslink Outbound KPIs
-- Share it: grant usage on streamlit <APP_DB>.<APP_SCHEMA>.veslink_kpi_dashboard to role <ROLE>;
