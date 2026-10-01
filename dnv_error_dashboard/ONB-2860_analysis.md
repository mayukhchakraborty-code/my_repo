# ONB-2860 — Ultranav: Average Length of Stay for Bunker Calls

**Ticket:** https://linear.app/zeronorth/issue/ONB-2860/ultrabulk-data-extraction-average-length-of-stay-for-bunker-calls
**Requested by:** Sachin Chavan · **Assignee:** Mayukh Chakraborty · **Team:** Onboarding

## 1. Request recap
Average length of stay for vessels calling at **Algeciras, Gibraltar, and Las Palmas** specifically **for bunkering**, over **1 Dec 2025 – 28 Feb 2026**, broken out per port plus an overall average, based on Noon Report data.

## 2. Tenant clarification (important)
The ticket title says "Ultrabulk," but that tenant has almost no data in `prod_access.mda_reports` — only 116 reports across 3 vessels (Jul 2025–Jan 2026), none touching these ports. Confirmed with the requester that the correct tenant is **`ultranav`**, and this analysis was run against that.

## 3. Data source & method
- **Table:** `prod_access.mda_reports.reports` (`data_source = 'vessel_reporting'`, `customer_name = 'ultranav'`, `deleted <> TRUE`)
- **Port-stay detection:** each `ARRIVAL` report is paired with the vessel's next `DEPARTURE` report (window function, partitioned by IMO, ordered by `datetime_gmt`) — the same approach as our existing idle-stay-detection golden query. Only **completed** stays (a matching departure was actually reported) are counted; a stay still open at query time is excluded rather than treated as partial.
- **Bunkering purpose:** kept only arrivals flagged `current_port_purpose = 'BUNKERING'` or `condition_port_stay_reason = 'BUNKERING'`.
- **Port matching:** port names in the source data aren't standardized, so variants were grouped by UN/LOCODE:

  | Grouped as | Raw `current_port` values | UN/LOCODE |
  |---|---|---|
  | Algeciras | `Algeciras` | ESALG |
  | Gibraltar | `Gibraltar`, `Offshore Gibraltar` | — |
  | Las Palmas | `Las Palmas`, `Puerto De La Luz Y Las Palmas` | **ESLPA** |

  Two other matches for "Las Palmas" were **excluded** as a different port: `Las Palmas (Arg)` (UN/LOCODE `ARLPS`) and `Rio Parana De Las Palmas` (no code) — both on the Río Paraná in Argentina, not Las Palmas de Gran Canaria.
- **Length of stay** = `departed_at − arrived_at`, in days (hours ÷ 24).

## 4. Results

| Port | Bunker calls | Avg stay (days) | Min (days) | Max (days) |
|---|---:|---:|---:|---:|
| Algeciras | 5 | 0.75 | 0.38 | 1.04 |
| Gibraltar | 19 | 1.54 | 0.54 | 3.54 |
| Las Palmas | 11 | 1.14 | 0.46 | 2.04 |
| **All 3 ports (overall)** | **35** | **1.30** | **0.38** | **3.54** |

35 bunker calls across **32 distinct vessels** in the window. Gibraltar accounts for over half the calls and has both the longest average and longest single stay (`FASSA`, 3.54 days, 11–15 Feb 2026).

## 5. Per-call detail

<details>
<summary>Algeciras (5 calls)</summary>

| Vessel | IMO | Arrived (GMT) | Departed (GMT) | Stay (days) |
|---|---|---|---|---:|
| YASA SAPPHIRE | 9949182 | 2025-12-17 16:00 | 2025-12-18 13:00 | 0.88 |
| STRAIT PEARL | 9607576 | 2026-01-02 07:15 | 2026-01-03 08:40 | 1.04 |
| ONE ENERGY | 9592123 | 2026-01-10 07:00 | 2026-01-10 19:00 | 0.50 |
| TURBO S | 9951886 | 2026-02-20 13:06 | 2026-02-20 22:00 | 0.38 |
| FIRST SKY | 9782247 | 2026-02-20 20:00 | 2026-02-21 19:30 | 0.96 |

</details>

<details>
<summary>Gibraltar (19 calls)</summary>

| Vessel | IMO | Arrived (GMT) | Departed (GMT) | Stay (days) |
|---|---|---|---|---:|
| DSI PYXIS | 9800635 | 2025-12-05 12:00 | 2025-12-06 01:30 | 0.54 |
| NING TAI HAI | 9751341 | 2025-12-05 12:20 | 2025-12-06 22:10 | 1.42 |
| F. F GLORY | 9196307 | 2025-12-11 17:48 | 2025-12-12 20:24 | 1.13 |
| AFRICAN TEAL | 9691046 | 2025-12-20 17:00 | 2025-12-23 09:24 | 2.67 |
| PARALOS | 9325099 | 2026-01-01 12:00 | 2026-01-02 10:00 | 0.92 |
| NORD CHESAPEAKE | 9767778 | 2026-01-04 08:30 | 2026-01-05 17:00 | 1.38 |
| GANT FLAIR | 9554066 | 2026-01-08 22:30 | 2026-01-09 12:30 | 0.58 |
| ULTRA ENDURANCE | 1024479 | 2026-01-09 05:18 | 2026-01-09 19:30 | 0.58 |
| YILDIZLAR 4 | 9502568 | 2026-01-09 08:00 | 2026-01-11 16:20 | 2.33 |
| ULTRA LEOPARD | 9758428 | 2026-01-16 01:42 | 2026-01-17 17:00 | 1.67 |
| ULTRA MARGAY | 9871206 | 2026-01-16 14:00 | 2026-01-19 06:30 | 2.67 |
| YASA SAPPHIRE | 9949182 | 2026-01-17 15:00 | 2026-01-19 00:00 | 1.38 |
| ZY YULONG | 1049807 | 2026-01-20 06:12 | 2026-01-21 01:00 | 0.79 |
| ULTRA LEOPARD | 9758428 | 2026-02-10 14:36 | 2026-02-13 01:54 | 2.46 |
| FASSA | 9313503 | 2026-02-11 17:42 | 2026-02-15 06:00 | 3.54 |
| ITAMOS | 9929352 | 2026-02-20 10:00 | 2026-02-21 02:30 | 0.67 |
| ZY YULONG | 1049807 | 2026-02-22 01:12 | 2026-02-23 06:42 | 1.21 |
| JERA | 9610884 | 2026-02-27 12:30 | 2026-02-28 23:30 | 1.46 |
| ADVENTURER | 9577898 | 2026-02-27 13:30 | 2026-03-01 11:00 | 1.92 |

</details>

<details>
<summary>Las Palmas (11 calls)</summary>

| Vessel | IMO | Arrived (GMT) | Departed (GMT) | Stay (days) |
|---|---|---|---|---:|
| YU LONG LING | 9505431 | 2025-12-24 13:12 | 2025-12-25 12:30 | 0.96 |
| ARGO | 9421128 | 2025-12-29 11:30 | 2025-12-30 00:00 | 0.54 |
| ULTRA LANIN | 9984493 | 2026-01-02 02:00 | 2026-01-03 14:12 | 1.50 |
| NAVA DIONYSSOS | 9608673 | 2026-01-13 07:00 | 2026-01-14 10:30 | 1.13 |
| CLIPPER BARI-STAR | 9792711 | 2026-01-31 22:00 | 2026-02-01 10:30 | 0.50 |
| STRATEGIC VENTURE | 9648104 | 2026-02-01 15:12 | 2026-02-03 02:12 | 1.46 |
| AP DUBRAVA | 9694684 | 2026-02-01 23:00 | 2026-02-04 00:00 | 2.04 |
| KHOI VENTURES | 9633288 | 2026-02-07 12:00 | 2026-02-08 16:30 | 1.17 |
| SAKIZAYA TREASURE | 9861328 | 2026-02-08 08:42 | 2026-02-09 12:00 | 1.17 |
| PRIME STAR | 9612284 | 2026-02-15 06:50 | 2026-02-16 22:12 | 1.67 |
| DEVBULK KAYA | 9530711 | 2026-02-17 09:00 | 2026-02-17 20:30 | 0.46 |

</details>

## 6. Caveats / limitations
- Figures are derived from **Noon Report** data only, as requested — not from AIS or port authority records, so any bunkering call not accompanied by an `ARRIVAL`/`DEPARTURE` report pair in the vessel's noon reporting (e.g. reporting gaps) will not appear here.
- A stay is counted only if a `DEPARTURE` was actually reported afterward; any bunkering arrival still open (no departure yet reported) at the time of the query is excluded rather than shown as partial/ongoing.
- "Bunkering purpose" relies on the master's own port-purpose entry (`current_port_purpose` / `condition_port_stay_reason`); it does not cross-check against actual bunker delivery records in the `bunker` table. If ONB wants that cross-validation, it's a straightforward follow-up join.
- ONB-2860's title references "Ultrabulk" — this analysis is against tenant `ultranav`, per the correction confirmed during this work. Worth a title/description update on the ticket to avoid confusion later.

## 7. Query
See [`dnv_error_dashboard/onb_2860_bunker_call_length_of_stay.sql`](../dnv_error_dashboard/onb_2860_bunker_call_length_of_stay.sql) in the repo for the runnable query (summary + per-call detail versions).
