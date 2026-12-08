---
title: "Which Snowflake database holds what"
description: "Guide to the Snowflake databases, so the agent picks the right one"
mode: ambient
---

# Snowflake databases: what is where

STATUS: PROD_ACCESS.MDA_REPORTS is documented below; other databases are not filled in yet. Until it is, discover with the listDatabases, listSchemas and listTables tools.
Prefer DEV_/STAGE_ databases while testing. Never guess table or column names; always check with listTables first.

## Documented
- **PROD_ACCESS.MDA_REPORTS**: vessel noon reports. Tables: reports (header), consumption, bunker, forob, cargo,
  equipment, equipment_consumption, sub_consumption, reports_electrical_consumption, main_engine, navigation,
  weather, operating_condition_info. See the per-table documents and 00-how-to-use-these-tables.

## Add entries like this

- **DEV_ZAP / STAGE_ZAP / PROD_ZAP**: (describe what these hold)
- **PROD_EMISSION**: (e.g. emissions calculations per vessel and voyage)
- **PROD_VESSEL_REPORTING**: (e.g. noon reports and vessel reporting data)
