# Marine Engineering Reference Library

A structured, plain-language reference covering marine engineering from first principles to current regulation.
Written as a learning aid and as LLM-consumable knowledge (short sections, explicit units, defined terms).

**Last regulatory update:** mid-November 2026. Rules in section 08 change often — always verify against the primary source
(IMO, EU Official Journal, class society) before relying on a number for a compliance decision.

## Contents

| File | Topic |
|---|---|
| 01-ship-types-hull-naval-architecture.md | Ship types, hull form, stability, strength, resistance, seakeeping, tonnage, load lines |
| 02-main-engines-and-propulsion-plants.md | Diesel (2- and 4-stroke), dual-fuel, turbines, electric/hybrid, fuel cells, wind-assist; engine theory |
| 03-transmission-propellers-steering.md | Shafting, gearboxes, propellers, thrusters, rudders, energy-saving devices |
| 04-auxiliary-machinery-and-ship-systems.md | Boilers, generators, pumps, compressors, heat exchangers, purifiers, HVAC, deck machinery, fire & safety systems |
| 05-electrical-automation-and-controls.md | Power generation/distribution, drives, alarms, automation, navigation & comms, cyber |
| 06-fuels-lubricants-and-alternative-fuels.md | HFO/MGO, LNG, methanol, ammonia, hydrogen, biofuels, nuclear, lubricants, bunkering, fuel quality |
| 07-emissions-environment-and-pollution-control.md | MARPOL annexes, NOx/SOx, scrubbers, SCR/EGR, ballast water, ECAs, underwater noise, biofouling |
| 08-regulations-and-compliance-2026.md | SOLAS, STCW, MLC, ISM, class/PSC; EEXI, CII, SEEMP, DCS, EU MRV/ETS, FuelEU, IMO Net-Zero Framework |
| 09-performance-energy-efficiency-and-calculations.md | Formulas, worked examples, hull/propeller performance, voyage optimisation, CII calculation |
| 10-operations-maintenance-and-safety.md | Watchkeeping, engine-room operations, PMS, condition monitoring, surveys, drydock, emergencies, incidents |
| 11-data-reporting-and-digital.md | Noon/DCS/MRV data fields, sensors, units, data-quality checks, digital tools |
| 12-careers-training-glossary.md | Ranks, certificates, training path, glossary and abbreviations |

## How to use this with ZAP (optional)

These files are plain reference text. ZAP domains can carry LLM-readable prose under `zap/knowledge/` (see the zap-sources
README). If you want the agent to draw on this material, copy the relevant files into `zap-hack/zap/knowledge/` — that is
a separate step and has not been done.

## What was and was not checked

- **Web-checked in Nov 2026 (secondary sources):** IMO Net-Zero Framework status, EU ETS maritime phase-in, CII 2027–2030 reduction factors, MEPC 84 outcomes. Marked ⚠ in file 08 where sources disagreed or only a secondary source was found. Source links are at the end of file 08.
- **Written from general engineering knowledge, NOT web-checked:** everything else, including engine product names and "first delivery" dates (e.g. ammonia engines in file 06), FuelEU targets beyond 2025, ECA effective dates for the Canadian Arctic / Norwegian Sea / Mediterranean NECA, typical percentages (ESD savings, fouling penalties), maintenance intervals and wear rates, and carbon-capture pilot names.
- **Known simplifications:** CII reference-line constants and rating boundaries vary by ship type and size and are not tabulated; worked examples are illustrative.
- Corrected during review: a starting-air requirement, a liner-wear rule of thumb, a mean-effective-pressure formula, and a hydrogen energy-density line.

## Honest scope note

"Everything about marine engineering" is larger than any single document set. This library aims for broad, accurate
coverage of concepts, equipment, regulation and calculation — it is not a substitute for class rules, OEM manuals,
the IMO conventions themselves, or STCW-approved training.
