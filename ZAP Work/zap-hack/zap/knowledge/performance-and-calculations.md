---
title: "Performance and efficiency calculations"
description: "Fuel and power formulas, speed laws, CII calculation, hull performance, voyage optimisation"
mode: ambient
---

# 09 — Performance, Energy Efficiency & Calculations

All worked examples are illustrative; use real ship data and class-approved methods for decisions.

## 1. Units & conversions
| Quantity | Conversion |
|---|---|
| 1 knot | 1 nautical mile/hour = 0.5144 m/s = 1.852 km/h |
| 1 nautical mile (nm) | 1,852 m |
| 1 kW | 1.341 hp (mechanical); 1 metric hp (PS) = 0.7355 kW |
| 1 MT fuel | 1,000 kg; HFO density ≈ 0.99 kg/L @ 15 °C → ~1.01 m³/t |
| CO2 from fuel | CO2 (t) = fuel (t) × CF (HFO 3.114; MGO 3.206; LNG 2.750; methanol 1.375) |
| Energy | 1 MJ = 0.2778 kWh; 1 kWh = 3.6 MJ |
| SFOC | g/kWh; (fuel kg/h) = SFOC × P(kW) / 1000 |

## 2. Fundamental performance relations
- **Fuel per day (t)** = SFOC (g/kWh) × P (kW) × 24 / 10⁶.
  - Example: P = 10,000 kW, SFOC = 170 g/kWh → 40.8 t/day.
- **Fuel per nautical mile** = fuel per day / (speed × 24).
  - Example: 40.8 t/day at 13 kn → 40.8 / (13×24) = 0.131 t/nm (131 kg/nm).
- **Cubic law:** P₂/P₁ ≈ (V₂/V₁)³. Fuel/day ∝ V³; fuel/nm ∝ V².
  - Example: reduce speed 14 → 12 kn (−14.3%): daily fuel ≈ (12/14)³ = 0.63 (−37%); per nm ≈ (12/14)² = 0.73 (−27%).
  - Real exponent is **between 2.5 and 3.5+** depending on speed range; engine loading and SFOC shift matter.
- **Admiralty coefficient** Ac = Δ^(2/3) × V³ / P (use for comparing like conditions).
- **Fuel coefficient** Fc = Δ^(2/3) × V³ / (fuel per day).
- **Propeller curve** (light-running/heavy): P = c × n³ (c rising with fouling/weather).
- **Slip** = 1 − (Vs × 1852 / 3600) / (P × n/60) for apparent slip (pitch P in m, n in rpm). True slip uses Va (wake adjusted).
- **Energy Efficiency Operational Indicator (EEOI)** = Σ(fuel_i × CF_i) / (cargo carried × distance) — gCO2/(t·nm) per voyage (IMO MEPC.1/Circ.684).

## 3. CII (Carbon Intensity Indicator) calculation
**Attained annual operational CII** = M / (W) where
- **M** = total CO2 emitted in the year (g) = Σ over fuels (FC_j × CF_j) (from DCS, includes all fuel burned by the ship).
- **W** = transport work = **capacity × distance** (capacity = DWT for most types; GT for cruise, ro-pax, ro-ro (≥ certain size) and vehicle carriers; **distance = total distance travelled over ground in nm** — from DCS).
- **CII_attained = (Σ FC_j × CF_j × 10⁶) / (Capacity × Distance)** [g CO2 per capacity-nm, FC in tonnes].
- **Required CII** = (1 − Z/100) × CII_ref; **CII_ref = a × Capacity^(−c)**, where a, c depend on ship type and size.
- **Rating:** ratio r = attained / required; compare with boundaries: A (superior) r ≤ d1; B (lower) r ≤ d2; C (moderate) r ≤ d3; D (upper) r ≤ d4; E (inferior) > d4.

**Worked example (illustrative, not exact reference values):**
- Bulk carrier 82,000 DWT, year fuel 7,000 t HFO (CF 3.114) + 400 t MGO (CF 3.206) → CO2 = 21,798 + 1,282 = 23,080 t = 2.308 × 10¹⁰ g.
- Distance = 55,000 nm; transport work = 82,000 × 55,000 = 4.51 × 10⁹.
- Attained CII = 2.308 × 10¹⁰ / 4.51 × 10⁹ = **5.12 gCO2/(dwt·nm)**.
- Required CII = reference × (1 − Z) — compare to find rating (if required = 5.4 with d3 = 1.06 ⇒ upper-moderate limit 5.72 ⇒ rating C).

**Ways to improve CII (ordered by typical impact):**
1. **Speed reduction / "just-in-time" arrival** (largest lever).
2. **Hull and propeller cleaning/polishing**, advanced coatings.
3. **Weather routing & voyage optimisation**, trim/draft optimisation.
4. **Minimising ballast voyages** and port waiting at anchor with engines running.
5. **Fuel switching** (biofuels reduce CF in DCS counting if declared via approved methods; LNG/methanol lower CF per tonne).
6. **ESDs**, WHR, wind-assist (claimed via technology factor f_eff in EEXI/CII).
7. **Main-engine tuning** (derating), propeller redesign.
8. **Cargo allocation**: higher utilisation increases W.
9. **Avoid unnecessary slow-steaming damage** — don't run below minimum engine load.

## 4. Hull & propeller performance monitoring
- **Speed-through-water (STW) vs shaft power** with corrections for wind, waves, current, draught, trim → **fouling index**.
- **ISO 19030** — measuring changes in hull & propeller performance (DP-based methods; reference conditions; performance index (%)).
- **Typical degradation:** 5–8% power increase per year with poor coating or fouling; polishing and cleaning recovers 2–8%.
- **Trim optimisation:** typical fuel savings 1–3% by adjusting trim (model tests/CFD/ sea-trial data per ship).
- **Draught/displacement:** lower draught reduces wetted surface but may increase propeller ventilation/slamming.
- **Slip & power vs rpm** diagnostics: high slip + high power = fouled hull; high slip + low power = fouled propeller or sea state; low slip + high power = dense water (shallow).

## 5. Voyage optimisation
- **Weather routing:** minimise fuel/time subject to safety; uses forecasts of wind/wave/current, ship response model, ETA constraints. Savings 2–5% typical on ocean routes (varies).
- **Just-in-time (virtual arrival):** reduces speed to arrive at berth window; reduces waiting at anchor; supported by **GIA (Global Industry Alliance) JIT guidelines** and **BIMCO Virtual Arrival Clause**.
- **Ship routing for ECAs:** plan for fuel change-over; 0.10% fuel consumption within ECA.
- **Speed and power planning:** engine layout vs propeller; **sweet spot** with lowest SFOC; keep above minimum load; avoid barred speed zones.
- **Fleet-level optimisation:** speed allocation across vessels to meet CII, ETS and charter commitments.

## 6. Engine performance calculations
- **Mean effective pressure** pme (bar) = 1200 × P(kW) / (Vs × n) for a **2-stroke** engine, where Vs = total swept volume of all cylinders in m³ and n in rpm (a 4-stroke engine uses 600 in place of 1200). Check against the engine maker's formula before relying on it.
- **Mechanical efficiency** ηm = BHP/IHP (0.85–0.95 for slow-speed).
- **Specific fuel consumption correction (ISO 3046)**: reference conditions 25 °C air, 25 °C charge-air coolant, 100 kPa; LCV 42,700 kJ/kg → SFOC_ISO. Convert from actual fuel LCV: **SFOC_actual = SFOC_ISO × 42,700 / LCV_actual**.
- **Air–fuel ratio (λ)** typical 2.0–3.0 for diesels (excess air).
- **Exhaust gas temperature deviation** between cylinders ±15 °C acceptable; larger → injector/valve problem.
- **Cooling water heat load:** Q = ṁ × cp × ΔT (kW), cp (fresh water) ≈ 4.18 kJ/kg·K.
- **Turbocharger efficiency** ηTC = ηT × ηC × ηm — total ≥ 65–70% for modern units.

## 7. Efficiency metrics summary
| Metric | Formula | Notes |
|---|---|---|
| **AER (Annual Efficiency Ratio)** | CO2 / (DWT × distance) | Poseidon Principles uses AER |
| **EEOI** | Σ fuel × CF / (cargo × distance) | Voyage-based |
| **CII** | CO2 / (capacity × distance) | Regulated, annual |
| **EEDI/EEXI** | Design-based index at reference condition | Not operational |
| **Fuel per TEU-nm** | Container ship KPI | Depends on utilisation |
| **kWh per passenger-night** | Cruise KPI | Hotel loads included |
| **gCO2e/MJ (WtW)** | FuelEU/GFI | Fuel-based metric |

## 8. Bunker & cost calculations
- **Voyage cost** = bunker + port + canal + ETS allowance + FuelEU penalties/pooling + charter hire.
- **EU ETS cost** = emissions in scope (t CO2) × phase-in % × EUA price. Example: 10,000 t CO2 in scope × 100% × €70 = €700,000.
- **Scrubber payback** = (spread HSFO vs VLSFO × annual fuel use) / capex (ignoring operating cost, sludge, downtime).
- **Speed optimisation equation:** total cost (fuel + time charter) minimised at optimum speed V* where d(Fuel+Hire)/dV = 0; with cubic fuel law V* = (hire/(2k·price))^(1/3) (k = fuel coefficient).

## 9. Common mistakes
- Using speed over ground instead of speed through water for performance analysis (current effect).
- Ignoring **sea-state correction** → blaming hull when it's weather.
- Treating DWT as fixed in CII (it's design deadweight — not actual cargo).
- Mixing **MT vs t**, **kW vs hp**, **kn vs m/s**.
- Not correcting SFOC for LCV, density, shaft generator losses.
