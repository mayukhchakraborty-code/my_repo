# 10 — Operations, Maintenance & Safety

## 1. The engine department
- **Chief Engineer (C/E)** — overall responsible for machinery, budget, compliance, spares.
- **Second Engineer (2/E)** — day-to-day maintenance, main engine, planning, supervises watchkeepers.
- **Third Engineer (3/E)** — auxiliaries, boilers, generators, purifiers, fuel/lube purifiers (varies).
- **Fourth Engineer (4/E)** — auxiliaries, pumps, air compressors, workshop.
- **ETO (Electro-Technical Officer)** — electrical/electronic systems and automation.
- **Engine ratings:** Motorman/oiler, fitter, wiper, **Engine Rating Forming Part of Watch (ERFPW)**; **Rating** under STCW.
- **Watch system:** typically 4-on/8-off (e.g., 0–4, 4–8, 8–12 for officers) with **UMS** (unmanned machinery space) at night; duty engineer on call; **hours of rest** records mandatory.

## 2. Engine room routine (watchkeeping)
- **Take-over:** read log/orders, check alarms, running machinery status, tanks levels, bilge, boiler, standby equipment, any ongoing work.
- **Rounds:** temperatures/pressures (cooling water, lube oil, scavenge), leaks, abnormal noise/vibration/smell, purifiers, compressor, incinerator, steering gear, bilge level, sludge/ bilge tank levels, fuel changeover.
- **Log keeping:** engine room log (readings every 1–4 h), **oil record book** (Part I), **garbage record**, **bunker log**, **ballast water record**, **E/R work permits**, **cargo/ballast** data for stability.
- **Handover**: notable events, pending jobs, next-watch tasks.
- **Standing orders** (Chief's night orders): when to call C/E, minimal speed/ load, fuel changeover points.
- **ECA procedure:** pre-flush/changeover to low-sulphur fuel before the ECA boundary; record time, quantities, tank, and position in the logbook.

## 3. Manoeuvring & port operations
- **Engine standby ("F.W.E." = finished with engines):** pre-checks: starting air, lube/ jacket temperature, preheating, blow-through/turning, change to MGO if required, standby generators, steering gear test (all pumps), thrusters.
- **Bunkering ops:** stability check, transfer procedure, communication (VHF/UHF), emergency shutdown, sample procedures, MFM reading, records.
- **Port stay:** maintenance, spare receipts, **PSC/class/flag inspections**, **vetting inspections (SIRE/CDI)**, **cargo ops support**, **boiler operation**.
- **Drydock/repair period:** repair specification, tendering, **hot work permits**, **enclosed space entry**, **lock-out/tag-out**, safety supervisors.

## 4. Planned maintenance system (PMS)
- Based on **running hours**, **calendar intervals**, or **condition**; typical intervals for main engine overhauls: injector 4,000–8,000 h; exhaust valve 12,000–16,000 h; piston overhaul 16,000–24,000 h (makers guidance & CBM); auxiliary engine overhauls 6,000–24,000 h; turbocharger cleaning 100–300 h; purifier overhaul 2,000 h typical.
- **PMS software:** AMOS, Spectec, DANAOS, ShipNet, Mariapps, Veson; tasks, spares, job history, **critical spares list**, **work orders**, **running-hour counters**.
- **Condition-based maintenance (CBM):** vibration analysis, thermography, oil analysis, cylinder pressure/ignition analysis (**Pmax, Pcomp, indicator**), **borescope inspection** (liner, piston rings), **crankcase inspection**, **bearing clearances (bridge gauge, feeler gauges)**.
- **Predictive maintenance:** ML models on sensor data (EGT, vibration, scavenge pressure, oil pressure) to detect anomalies; **digital twins**.
- **Spares management:** critical spares onboard (e.g., fuel pump, injector, turbo cartridge), **stock levels**, **class-approved spares**, **OEM genuine vs compatible**.
- **Dry-dock maintenance:** hull blasting, coating, propeller polish, shaft draw/inspection (tailshaft), sea chest cleaning, anodes renewal, rudder inspection, **class surveys**.

## 5. Typical overhaul procedures (main engine, outline)
1. Obtain permits and notify bridge; lock-out engine (turning gear engaged, starting air isolated).
2. Drain cooling water/oil as required; remove cylinder cover (hydraulic tools), piston, check liner wear (wear rate mm/1,000 h limit per maker), rings (gap, groove clearance), skirt, crosshead guides.
3. Clean and inspect; measure with micrometers/ gauges; replace worn parts per maker tables.
4. Reassemble with new gaskets/seals, torque/hydraulic tightening sequence, run-in procedures.
5. Test: turning gear rotation, leak test, running-in with load increase profile, record readings; sign-off.
- **Never** exceed the maker's limits for liner wear, ring end gap and bearing clearances. Typical healthy liner wear on a slow-speed 2-stroke is roughly **0.03–0.10 mm per 1,000 running hours**; a rate well above the maker's guidance (or a sudden rise) indicates a lubrication, fuel-quality (cat-fines) or cooling problem. Use the maker's wear table, not this rule of thumb, for decisions.

## 6. Troubleshooting guide (common symptoms)
| Symptom | Likely causes | Actions |
|---|---|---|
| High exhaust temp on one cylinder | Faulty injector/fuel pump, exhaust valve leak, timing | Check indicator card, change injector, inspect valve |
| High all-cylinder exhaust temps | Fouled turbo/air cooler, high scavenge temp, overload, dirty hull | Clean turbo/cooler, reduce load, check hull |
| Low scavenge pressure | Dirty air filter, turbo fouling, blower fault | Wash turbo, clean filter, check blowers |
| Turbocharger surging | Dirty compressor, fouled nozzle ring, misfiring cylinder | Wash, check cylinders, inspect |
| Scavenge fire | Excess cylinder oil, leaking rings, dirty scavenge space | Reduce load, increase cooling, extinguish with steam/CO2 per plan |
| Cylinder liner scuffing | Poor lubrication, low BN, overload, cold running | Increase feed, check oil, adjust cooling |
| Crankcase oil mist alarm | Overheated bearing/piston, hot spot | Slow down immediately; stop; don't open crankcase for 20+ minutes |
| Low lube oil pressure | Strainer clogged, pump worn, low level | Check filters, pumps, level; stop engine if critical |
| High jacket water temperature | Scaling/fouling, thermostat fault, low flow, air lock | Check pumps, vents, clean cooler |
| Black smoke | Overload, poor combustion, fouled turbo, wrong injector, low air | Inspect, reduce load |
| White smoke | Water in fuel, low load, cold start | Check fuel, drain, warm engine |
| Blue smoke | Lube oil burning (rings/liners) | Check rings, oil feed |
| Blackout | Overload, governor/AVR fault, fuel failure, wrong changeover | Start standby generators, restore bus; use emergency gen; investigate |
| Steering gear failure | Pump failure, hydraulic leak, control fault | Change over to standby, local control, notify bridge |
| Boiler flame failure | Fuel quality, burner dirty, water in fuel | Purge furnace, clean burner, check fuel |

## 7. Safety on board
- **Permit-to-work system:** hot work, enclosed space entry, working aloft/overside, electrical isolation, machinery maintenance, working with chemicals.
- **Enclosed-space entry:** test atmosphere (O2 20.9%, LEL < 1%, H2S, CO), ventilate, standby person, rescue plan, communications.
- **Lock-out/tag-out (LOTO)** for machinery.
- **PPE:** boiler suit, safety shoes, helmet, gloves, goggles, ear defenders (noise > 85 dB), fall protection; **chemical handling (MSDS/SDS)**.
- **Lifting & rigging:** SWL, inspection, signals; dropped objects.
- **Fatigue management & mental health:** STCW rest hours; **mental health policies**; **isolation**; **MLC provisions**.
- **Drills:** fire, abandon ship (monthly), enclosed-space rescue (every 2 months), oil spill, blackout, steering gear failure, man overboard, security.
- **Safety meetings & near-miss reporting**, **risk assessment**, **toolbox talks**, **SMS non-conformity** and **corrective actions**.
- **Incident categories:** LTI (lost-time injury), LTIF (per million hours), TRCF, near miss, unsafe act/condition; **marine casualty investigation** (IMO Casualty Investigation Code, flag State, MAIB/NTSB/TSB).

## 8. Common incidents & lessons
- **Crankcase explosion:** hot spot + oil mist; prevention: oil mist detector, relief valves, correct response (do not open crankcase doors, stop engine, wait ≥ 20 min).
- **Blackout in confined waters:** grounded/collision; prevention: two generators online in restricted waters, tested change-over, redundancy, **PMS blackout test**.
- **Engine-room fire:** fuel spray on hot surfaces; prevention: insulation, shielded pipes, spray shields, drip trays, quick-closing valves.
- **Boiler explosion:** furnace gas buildup or low water; prevention: purge, flame scanner, alarm tests.
- **Steering failure:** hydraulic leak/electrical; prevention: regular tests, spares, procedures.
- **Fuel contamination damage (cat-fines/ off-spec):** prevention: bunker testing, purifier maintenance, supplier selection.
- **Pollution incidents:** overflow during bunkering/transfer; prevention: plug scuppers, tank alarms, procedures, supervision.
- **Cargo/hull incidents:** cracks, grounding, container loss, heavy weather damage.

## 9. Ship management & commercial context
- **Owner → manager (technical manager, crew manager) → ship**; **charterer** (time charter, voyage charter, bareboat).
- **OPEX vs CAPEX**: crew, repairs, lubes, spares, stores, insurance, management fees.
- **Charter-party performance warranties:** speed/consumption claims (good weather, Beaufort ≤ 4, sea state ≤ 3), **performance analysis** by charterer; **bunker consumption claims**; **CII/ETS/FuelEU clauses**.
- **Off-hire events**, **breakdown**, **deviation**, **laytime & demurrage**, **bunker adjustment** — impact engineers' record-keeping.
- **Vetting (oil majors, SIRE 2.0 for tankers, CDI)**; **RightShip GHG rating** (A–G).

## 10. Emergency procedures (outline)
- **Fire in engine room:** raise alarm, isolate fuel/oil supply (quick-closing valves), stop fans, close fire dampers/doors, boundary cooling, CO2 release (after head count, ER sealed), muster.
- **Flooding:** identify source, start bilge/ballast pumps, close watertight doors, damage control plan, stability assessment, notify bridge.
- **Collision/grounding:** damage assessment, sounding of tanks, stability check, notify flag/class/P&I/MRCC.
- **Blackout:** start emergency generator, restore main bus, steering/propulsion recovery order (stepwise), investigate cause.
- **Abandon ship:** muster, lifejackets, immersion suits, boats; engineers stop machinery and secure fuel before leaving per master's order.
- **Man overboard:** Williamson/Anderson/Scharnow turn, alert crew, rescue boat.
