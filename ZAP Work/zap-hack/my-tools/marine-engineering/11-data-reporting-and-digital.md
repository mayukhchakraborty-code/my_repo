# 11 — Data, Reporting & Digital Tools

This file explains the data that moves from ship to shore, what each field means, and how to sanity-check it.
It is general industry knowledge, not tied to any one company's schema.

## 1. Reports a ship produces
| Report | Frequency | Purpose |
|---|---|---|
| **Noon report** | Daily at local noon | Position, speed, distance, consumption, weather, ROB — operational & performance monitoring |
| **Departure / arrival report** | Port calls | Time, draught, ROB, cargo, distance since last report |
| **Port report** | Per port stay | Fuel consumed in port (cargo ops, boiler, gensets), idle time |
| **Bunker report / BDN** | Per bunkering | Quantity, grade, density, sulphur, supplier |
| **Event reports** (ECA entry/exit, fuel changeover, noon-to-noon splits, off-hire, STS) | Event | Compliance and splits |
| **IMO DCS data** | Annual | Fuel by type, distance, hours — submitted to flag/RO |
| **EU MRV data** | Per voyage, annual verification | CO2/CH4/N2O, fuel, distance, cargo, time at sea/berth |
| **FuelEU report** | Annual | Energy by fuel pathway (WtW intensity) |
| **CII calculation** | Annual (tracked monthly/YTD) | Attained vs required CII |
| **Engine performance report** | Monthly | Indicator data, scavenge pressure, exhaust temps, turbo speeds |
| **Lube oil & fuel analysis** | Periodic | Condition monitoring |

## 2. Noon-report fields (typical)
- **Identification:** vessel name, IMO number, voyage no., report date/time (UTC offset).
- **Position:** latitude/longitude, course, speed over ground (SOG), speed through water (STW), distance since last noon (nm, observed), distance to go, ETA/RTA.
- **Draught/trim & cargo:** fore/aft/mid draughts, displacement, cargo quantity, ballast quantity, condition (laden/ballast).
- **Weather:** wind force/direction (Beaufort), sea state/ swell height & direction, current (kn/direction), air/sea temperature.
- **Machinery:** main-engine RPM, load %, **shaft power (kW)**, fuel index, scavenge pressure, exhaust temperatures, turbo RPM, **SFOC**, running hours, slip.
- **Fuel consumption (MT/24h) by consumer:** main engine, generators/auxiliaries, boiler, incinerator; by grade (HFO, VLSFO, MGO, LNG, methanol…).
- **ROB (remaining on board):** each grade, lube oil, fresh water; **received/ delivered (bunkered, de-bunkered, sludge landed)**.
- **Operational mode:** at sea, at anchor, drifting, in port (loading/discharging), manoeuvring, in ECA.
- **Remarks:** deviations, repairs, delays, weather routing, speed instructions.

## 3. Sensors & measurement
- **Flow meters (fuel):** Coriolis (mass, preferred), positive displacement, ultrasonic; corrected for temperature/density; **drain/return line measurement** for engines with return flow.
- **Shaft power meter:** strain gauge or magnetostrictive; accuracy ±1–2%. Without it, power estimated from fuel index/ SFOC curves (±5–10%).
- **Speed log:** EM log or Doppler (STW), GNSS (SOG); calibrate and compare; **current** = SOG − STW (along-track).
- **Weather:** anemometer relative → true wind; Beaufort observed vs forecast; wave radar.
- **Tank soundings/ullages:** pneumatic/radar; ROB computed from sounding tables with trim/list corrections.
- **Inclinometers, draught gauges**, **GNSS compass**, **VDR data**.
- **Emissions monitors:** CEMS for scrubbers; NOx sensors (SCR), **onboard CO2 measurement** to verify fuel-based method.

## 4. Data quality checks (rules of thumb)
| Check | Rule / reasonableness |
|---|---|
| **Fuel balance** | ROB(prev) + received − consumed − sludge ≈ ROB(now), tolerance ≤ ~1–2% of tank volume |
| **Speed vs distance** | Distance ≈ SOG × hours (±2–3%); STW ≈ SOG ± current |
| **Daily fuel vs power** | fuel/day ≈ SFOC × P × 24 / 10⁶; deviation > 10% flags error |
| **SFOC range** | Main engine slow-speed 155–195 g/kWh; outside → check meter/ power |
| **ME load** | 10–110% of MCR; negative or > 120% → entry error |
| **Slip** | −5% to +15% typical; large negative = current/ log error |
| **Draught** | within load line limits; **trim** within ±3 m for most ships |
| **Time/duration** | Sum of mode durations = 24 h (or report period) |
| **Units** | MT vs kg; kW vs MW; kn vs m/s; local vs UTC |
| **Consumers sum** | ME + AE + boiler + other = total by grade |
| **ECA compliance** | Low-S fuel used inside ECA; change-over times logged |
| **Duplicates / gaps** | Missing days, duplicate reports; check report numbering |
| **Weather plausibility** | Wind force vs wave height (Beaufort relation) |

## 5. Mapping fuel to CO2 and CII
1. Convert fuel consumption (MT) by grade: **CO2 = FC × CF** (see file 06 for CFs).
2. Sum for the year/voyage (include all consumers: ME, AE, boilers, incinerator for CII/DCS).
3. Distance: sum of observed distance (SOG-based "distance travelled over ground").
4. **CII** = CO2 / (capacity × distance); compare with required CII for the year (see file 08).
5. **EU ETS/MRV:** apply voyage scope rules (intra-EU 100%, extra-EU 50%, berth 100%), emission factors per fuel, **emission factors for biofuels** with sustainability proof.
6. **FuelEU:** WtW intensity per fuel × energy (MJ) (MT × LCV), weighted across the energy in scope; compare with limit.

## 6. Systems & standards
- **Onboard data collection:** automation system historian, noon-report apps, **IoT gateways**, satellite transmission (store-and-forward), **edge analytics**.
- **Ashore:** performance platforms (e.g., from ship managers, software vendors), **data lakes**, **BI tools**, **ETL pipelines**, **APIs** (REST), **data catalogues**.
- **Standards:** **ISO 19030** (hull/propeller performance), **ISO 19848** (ship data naming/format — shipboard data server), **ISO 8217** (fuels), **ISO 3046** (engine performance), **NMEA**, **IEC 61162**, **IEC 61850** (power systems), **IHO S-100** (nautical data), **IMO e-navigation**, **FAL Convention electronic data exchange (single window mandatory since 1 Jan 2024)**.
- **Reporting portals:** **THETIS-MRV / THETIS-FuelEU (EMSA)**, **IMO GISIS (DCS)**, **flag/RO DCS portals**, **Port-State portals (PSC databases)**.
- **Digital twin / AI:** engine performance models (hybrid physics + ML), anomaly detection, predictive maintenance, voyage optimisation, **LLM assistants** for compliance and operations (guardrails needed: hallucination risk, data privacy, OT security).

## 7. Typical pitfalls in marine data
- Manual entry errors (decimal point, unit confusion).
- Different time bases (UTC vs ship's time) leading to double-counting or gaps across noon boundaries.
- **Fuel meter malfunction** → switch to tank-sounding method and note in remarks.
- **Dual definitions:** "distance" (observed vs engine distance), "at sea" vs "at anchor", "ECA" boundaries.
- **Bunker changes:** double-counting received fuel; negative consumption from sounding errors.
- **Biofuel declaration:** blend % and CF must follow approved guidance, otherwise regulators/verifiers will reject.
- **Port reports missing:** causes underreported in-port consumption → DCS/ETS mismatch.
- **Late corrections** after submission to verifier/flag need audit trail.
