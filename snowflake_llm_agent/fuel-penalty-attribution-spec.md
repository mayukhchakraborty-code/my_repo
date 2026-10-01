# Fuel Penalty Attribution — Build Specification

**Version:** 1.0
**Target:** Hackathon build, 7 days, single developer
**Audience for this document:** Claude Code (implementation agent)

---

## 1. What we are building

A tool that takes a vessel's daily reports and answers one question:

> The ship is burning more fuel than she used to. **How much of that is the hull, how much is the engine, and how much is the bunkers?**

Today this is a single number ("+3 t/day") and everyone guesses at the cause. The default guess is "dirty hull," which leads to hull cleans that don't fix the problem. This tool splits the number into causes, names the likely fault, and prices the fix.

**Primary output:** for a given vessel and date, a decomposition of excess fuel consumption into named causes, each with a tonnes/day figure, a diagnosis, a recommended action, and a payback period.

**Secondary output (fleet scan):** across a fleet and a historical window, how many vessels currently show unexplained machinery drift, for how long, and how many tonnes of fuel that represents.

---

## 2. The physics — read this before writing any code

Do not skip this section. The whole product is a correct implementation of one idea, and it is easy to implement it subtly wrong.

A ship is two machines in series:

```
Fuel  →  [ ENGINE ]  →  Power  →  [ HULL ]  →  Speed
```

A noon report gives us fuel at one end and speed at the other. That is why cause attribution is impossible from a noon report alone: the two machines are conflated.

Introducing **shaft power** as an intermediate measurement splits the chain:

- **Power required at a given speed** is a property of the hull and propeller ONLY. The engine cannot influence it. This is why ISO 19030 uses delivered power rather than fuel consumption as its hull-performance metric.
- **Fuel per unit of power (SFOC)** is a property of the engine and the fuel ONLY. The hull cannot influence it.

Two independent ratios, from one extra data point.

### 2.1 The exact decomposition identity

Let `F` = fuel rate (t/day), `S` = SFOC (g/kWh), `P` = shaft power (kW). Subscript `b` = baseline, `a` = actual.

```
F = S · P · 24 / 1e6
```

Therefore:

```
F_a − F_b  =  S_b·(P_a − P_b)·24/1e6   +   P_a·(S_a − S_b)·24/1e6
              └──────────────────────┘       └──────────────────────┘
                    HULL TERM                       ENGINE TERM
```

This is an algebraic identity, not an approximation. **It must reconcile to within floating-point error.** Write a test that asserts this. If the two terms do not sum to the observed excess, there is a bug.

Note the asymmetry, and implement it exactly as written:
- The hull term uses **baseline** SFOC (`S_b`)
- The engine term uses **actual** power (`P_a`)

Swapping these produces a residual that looks like a small physical effect but is a maths error.

### 2.2 Splitting the engine term further

The engine term is not all "the engine's fault." Split `ΔS = S_a − S_b` into four components, in this order. Order matters — the ambient sensitivity coefficient is expressed against a reference fuel, so LCV must be removed first or the two corrections double-count a slice.

**Step 1 — Fuel energy content (not a fault, cannot be fixed by maintenance)**

Poorer fuel means more mass for the same energy.

```
ΔS_lcv = S_a · (1 − LCV_actual / LCV_ref)
```

`LCV_ref` is the baseline period's fuel LCV. If LCV is not reported, estimate from density and sulphur, and set `lcv_estimated = True` on the record.

**Step 2 — Genuine ambient (not a fault)**

The engine loses efficiency when the air entering it is hotter. But only the portion of the scavenge-air temperature rise that is explained by warmer seawater is genuinely ambient.

```
ΔS_ambient = k_T · (T_seawater_actual − T_seawater_baseline)
```

`k_T` default `0.4` g/kWh/°C, configurable, valid range 0.3–0.5.

**Step 3 — Air cooler condition (a fault, fixable)**

Any scavenge-air temperature rise NOT explained by seawater is the charge air cooler failing to cool.

```
excess_scav_rise = (T_scav_actual − T_scav_baseline) − (T_seawater_actual − T_seawater_baseline)
ΔS_cooler = k_T · max(0, excess_scav_rise)
```

**This step is the core insight of the product.** Standard practice corrects SFOC for scavenge air temperature and moves on — which silently charges a fouled cooler to the weather. We separate them by checking seawater temperature. Make sure this is visible in the UI, not buried in a calculation.

**Step 4 — Residual machinery (a fault, fixable)**

```
ΔS_residual = ΔS_total − ΔS_lcv − ΔS_ambient − ΔS_cooler
```

This is turbocharger condition, injection, combustion, cylinder condition. Section 6 identifies which.

Convert every component to tonnes/day with the same factor:

```
t_per_day = ΔS_component · P_a · 24 / 1e6
```

### 2.3 The circularity trap — critical guard

If shaft power is derived from the fuel pump index, then `SFOC = fuel / power` becomes self-referential and the drift cancels itself out. The tool would report a healthy engine on a degrading one.

Implement `power_source` as an enum with a strict preference order:

| Priority | Source | `sfoc_valid` |
|---|---|---|
| 1 | `TORSIONMETER` — measured shaft power | `True` |
| 2 | `INDICATED` — from Pmax/mep and rpm, × mech. efficiency (default 0.92) | `True` |
| 3 | `TC_RPM_CURVE` — turbocharger rpm against shop test curve | `True` (flag as estimated) |
| 4 | `FUEL_INDEX` — derived from fuel rack position | **`False`** |

When `sfoc_valid == False`, the engine-side attribution **must not be computed or displayed**. Show hull-side attribution only, with an explicit banner explaining why. Do not silently degrade. Add a test asserting that a `FUEL_INDEX` record raises or returns a null engine attribution.

---

## 3. Input data schema

Define with `pydantic`. One row per vessel per reporting period.

### 3.1 Required fields

| Field | Type | Unit | Notes |
|---|---|---|---|
| `vessel_id` | str | — | IMO number preferred |
| `report_id` | str | — | unique |
| `period_start` | datetime | UTC | |
| `period_end` | datetime | UTC | |
| `steaming_hours` | float | h | ME running hours in period |
| `speed_through_water` | float | kn | **not** speed over ground |
| `shaft_power_kw` | float | kW | see §2.3 for fallbacks |
| `power_source` | enum | — | see §2.3 |
| `me_fuel_consumed` | float | tonnes | main engine only, exclude aux/boiler |
| `me_rpm` | float | rpm | |
| `draft_fwd` | float | m | |
| `draft_aft` | float | m | |
| `wind_force_bft` | int | Beaufort | |
| `fuel_grade` | str | — | e.g. VLSFO, HFO, MGO |

### 3.2 Required for engine diagnosis

| Field | Type | Unit | Notes |
|---|---|---|---|
| `scav_air_pressure` | float | bar | |
| `scav_air_temp` | float | °C | after cooler, at receiver |
| `seawater_temp` | float | °C | **do not substitute engine room ambient** |
| `exh_temp_after_tc` | float | °C | |
| `fuel_lcv` | float | kJ/kg | from bunker lab report |

### 3.3 Optional — improves diagnosis, degrade gracefully if absent

| Field | Type | Unit |
|---|---|---|
| `cyl_exh_temps` | list[float] | °C, one per cylinder |
| `exh_temp_before_tc` | float | °C |
| `tc_rpm` | float | rpm |
| `pmax` | float | bar |
| `pcomp` | float | bar |
| `cooler_air_in_temp` | float | °C |
| `cooler_air_out_temp` | float | °C |
| `fuel_pump_index` | float | — |
| `sea_state_douglas` | int | — |
| `swell_height` | float | m |
| `current_speed` | float | kn |
| `fuel_density_15c` | float | kg/m³ |
| `fuel_sulphur` | float | % m/m |
| `bunker_tank_in_use` | str | — |
| `manoeuvring_flag` | bool | — |

### 3.4 Vessel reference data (one record per vessel)

| Field | Notes |
|---|---|
| `mcr_kw` | Maximum continuous rating |
| `mcr_rpm` | |
| `shop_test_sfoc_curve` | list of (load_pct, sfoc_g_kwh); optional |
| `sea_trial_power_speed` | list of (speed_kn, power_kw, draft_m); optional |
| `n_cylinders` | int |
| `last_drydock_date` | date — useful default for baseline period start |
| `last_hull_clean_date` | date |
| `k_temp_sensitivity` | default 0.4 |
| `mech_efficiency` | default 0.92 |

Shop test and sea trial data are **optional**. If absent, derive the baseline empirically (§5). Do not block on them — most vessels will not have them available for a hackathon build.

---

## 4. Comparability filter

Attribution is only valid between comparable operating points. Applying it to unfiltered reports produces noise, not signal.

Implement as a chain of predicates, each recording a rejection reason so the UI can show *why* reports were dropped.

| Gate | Default | Configurable |
|---|---|---|
| Loading condition matches baseline (laden/ballast) | exact | no |
| Mean draft within tolerance of baseline | ±0.5 m | yes |
| Trim within tolerance of baseline | ±0.3 m | yes |
| Wind force | ≤ 4 Bft | yes |
| Steady steaming | `steaming_hours ≥ 20` and not `manoeuvring_flag` | yes |
| Speed band | within ±0.5 kn of comparison point | yes |
| Fuel grade matches baseline | exact | yes |
| `shaft_power_kw` present and > 0 | required | no |
| `speed_through_water` present | required | no |

Loading condition is derived: `mean_draft > vessel.laden_draft_threshold → LADEN`, else `BALLAST`. If no threshold is configured, cluster the draft distribution into two groups.

**Expect to discard 60–85% of reports. This is correct behaviour.** Surface the count prominently — "17 comparable reports from 94 total" is a credibility signal, not a weakness. Log rejection reasons as a histogram.

If fewer than 8 comparable reports survive, return a `INSUFFICIENT_DATA` result rather than a low-confidence number.

---

## 5. Baseline construction

The baseline is the vessel's own healthy reference. Two curves, both fitted per loading condition.

### 5.1 Baseline period selection

In priority order:
1. User-specified date range
2. First 60 days after `last_drydock_date`
3. Earliest 60 days of available data

Apply the §4 filter to the baseline period as well.

### 5.2 Hull baseline — power vs speed

Fit per loading condition:

```
P = a · V^b
```

Fit in log space (`ln P = ln a + b · ln V`) with robust regression (Huber or RANSAC) to resist outliers. Expect `b` in the range 2.5–4.0; if the fitted exponent falls outside 2.0–5.0, reject the fit and warn — it indicates contaminated data.

Require ≥ 8 points spanning ≥ 1.5 kn. Below that, fall back to nearest-speed-bin comparison rather than a fitted curve, and mark confidence as LOW.

`P_expected(V) = a · V^b`

### 5.3 Engine baseline — SFOC vs load

If `shop_test_sfoc_curve` exists, use it, corrected to ISO 3046-1 reference conditions (25 °C air, 100 kPa, 25 °C charge air coolant).

Otherwise fit a quadratic to the baseline period:

```
SFOC(L) = c0 + c1·L + c2·L²      where L = P / MCR (as %)
```

Require ≥ 8 points. Constrain the fit to be convex (`c2 > 0`) — SFOC-vs-load is a bowl shape with a minimum around 70–85% MCR. If the fit comes out concave, fall back to a flat mean SFOC over the load band and mark confidence LOW.

Also store baseline `T_scav`, `T_seawater`, `scav_air_pressure`, `tc_rpm`, `exh_temp_after_tc` as functions of load (linear fit is sufficient) — these are the reference values for the diagnostic rules in §6.

### 5.4 Overfitting guard

With 8–20 points, do not fit anything with more than 3 parameters. Report R² and the residual standard deviation. If residual σ exceeds 3% of mean, mark the baseline as noisy and widen the detection threshold accordingly.

---

## 6. Diagnostic rules

After attribution, name the fault. Implement as a declarative rule table in `config/rules.yaml`, evaluated against load-normalised deltas from baseline. Multiple rules may fire; rank by the magnitude of fuel penalty each explains.

| ID | Fault | Conditions (all must hold) | Action | Indicative cost |
|---|---|---|---|---|
| R1 | Charge air cooler fouling | `ΔS_cooler > 1.0 g/kWh` | Clean air cooler, check air-side ΔP | $2,000–5,000, at sea |
| R2 | Turbocharger fouling | `scav_pressure_delta_pct < −3%` AND `tc_rpm_delta_pct < −2%` AND `exh_temp_after_tc_delta > +10 °C` | Water-wash compressor and turbine | $1,000–3,000, at sea |
| R3 | Afterburning / injection timing | `abs(scav_pressure_delta_pct) < 2%` AND `mean_cyl_exh_temp_delta > +15 °C` | Check injection timing, fuel valves, VIT | $5,000–15,000 |
| R4 | Single cylinder fault | any `cyl_exh_temp` deviates > 30 °C from cylinder mean | Overhaul indicated unit — fuel valve or exhaust valve | $10,000–30,000 |
| R5 | Compression loss | `pcomp_delta_pct < −5%` | Piston rings, liner wear, exhaust valve seat | Drydock / at-sea overhaul |
| R6 | Hull and propeller fouling | `hull_excess_power_pct > 3%` | Hull clean and/or propeller polish | $60,000–100,000 |
| R7 | Propeller only | `hull_excess_power_pct > 3%` AND `me_rpm_delta_pct > +2% at same speed` | Propeller polish first — much cheaper | $5,000–15,000 |
| R8 | Poor fuel quality | `ΔS_lcv > 1.5 g/kWh` | Informational — not a maintenance item. Flag the bunker stem. | — |

R7 is worth implementing carefully: a fouled propeller shows as higher rpm for the same speed, whereas hull fouling alone raises power at roughly constant rpm-speed relationship. Separating them turns a $80k recommendation into a $10k one.

Each rule returns: `fault_id`, `title`, `confidence` (HIGH/MEDIUM/LOW based on how many optional fields were available), `evidence` (list of the specific parameter deltas that triggered it), `recommended_action`, `estimated_cost_range`, `fuel_saved_t_per_day`, `payback_days`.

Confidence downgrades one level for each required-but-missing optional field.

---

## 7. Economics module

Configurable constants in `config/economics.yaml`:

```yaml
fuel_price_usd_per_tonne: 560
eua_price_eur_per_tonne: 78
eur_usd: 1.08
eu_exposure_fraction: 0.40   # share of voyages in EU ETS scope
sea_days_per_year: 250
co2_factor:                   # MEPC.364(79) Cf, t CO2 per t fuel
  HFO: 3.114
  VLSFO: 3.151
  LFO: 3.151
  MGO: 3.206
  MDO: 3.206
```

For each fixable fault:

```
daily_saving_usd   = fuel_saved_t_per_day × fuel_price
annual_saving_usd  = daily_saving_usd × sea_days_per_year
co2_avoided_t      = fuel_saved_t_per_day × co2_factor[fuel_grade] × sea_days_per_year
carbon_saving_usd  = co2_avoided_t × eu_exposure_fraction × eua_price × eur_usd
payback_days       = midpoint(estimated_cost_range) / daily_saving_usd
```

Present the fault list sorted by `payback_days` ascending. That ordering is the product's argument: the cheap fix that saves the most appears first, and the expensive hull clean sinks to the bottom where it belongs.

---

## 8. Fleet scan module

A separate entry point that runs the attribution across a whole fleet and a historical window, and answers: **how much money is currently leaking?**

```
scan(fleet, start_date, end_date, drift_threshold_g_kwh, min_persistence_days)
```

For each vessel, compute the machinery-attributable SFOC delta (`ΔS_cooler + ΔS_residual`) per comparable report, smooth with a 14-day rolling median, and identify episodes where the smoothed value exceeded `drift_threshold` (default 2% of baseline SFOC) for at least `min_persistence_days` (default 60).

Output per episode: vessel, start, end, duration, mean drift, tonnes of fuel attributable, USD, and the fault the rules identify.

Aggregate output — this is the pitch slide:

> "Across N vessels and M months, X vessels showed unexplained machinery drift above 2% persisting more than 60 days. Total attributable fuel: Y tonnes, $Z."

Build this **early** (day 2–3), not late. It is the number that carries the pitch, and if it comes back small you need to know before building the UI.

---

## 9. Golden test case

Implement this as `tests/test_golden_case.py`. All values are exact — assert to 3 decimal places.

**Vessel:** MR tanker, MCR 10,000 kW, VLSFO, `k_T = 0.4`

| Parameter | Baseline | Actual |
|---|---|---|
| `speed_through_water` | 13.0 kn | 13.0 kn |
| `shaft_power_kw` | 7,500 | 7,650 |
| `me_fuel_consumed` (per 24 h) | 30.600 t | 33.600 t |
| `fuel_lcv` | 40,800 kJ/kg | 40,300 kJ/kg |
| `scav_air_pressure` | 1.85 bar | 1.72 bar |
| `scav_air_temp` | 42 °C | 52 °C |
| `seawater_temp` | 28 °C | 29 °C |
| `tc_rpm` | 11,200 | 10,700 |
| `exh_temp_after_tc` | 285 °C | 305 °C |

**Expected intermediate values:**

```
SFOC_baseline = 30.600e6 / (7500 × 24)         = 170.000 g/kWh
SFOC_actual   = 33.600e6 / (7650 × 24)         = 183.007 g/kWh
ΔS_total                                        =  13.007 g/kWh
excess_fuel_observed                            =   3.000 t/day
```

**Expected attribution:**

```
hull_term    = 170.000 × (7650 − 7500) × 24 / 1e6  = 0.612 t/day
engine_term  = 13.007 × 7650 × 24 / 1e6            = 2.388 t/day
RECONCILE:     0.612 + 2.388 = 3.000               ✓ must equal excess_fuel_observed
```

**Expected engine-term split:**

```
ΔS_lcv      = 183.007 × (1 − 40300/40800)  =  2.243 g/kWh  → 0.412 t/day
ΔS_ambient  = 0.4 × (29 − 28)              =  0.400 g/kWh  → 0.073 t/day
ΔS_cooler   = 0.4 × ((52−42) − (29−28))    =  3.600 g/kWh  → 0.661 t/day
ΔS_residual = 13.007 − 2.243 − 0.4 − 3.6   =  6.764 g/kWh  → 1.242 t/day
                                              sum = 2.388  ✓
```

**Expected rules fired:** R1 (cooler, `ΔS_cooler = 3.6 > 1.0`), R2 (turbocharger — scav pressure −7.0%, tc_rpm −4.5%, exh temp +20 °C), R6 (hull, +2.0% power → below the 3% threshold, so R6 should **not** fire).

**Expected economics** at $560/t, 250 sea days:

```
fixable = ΔS_cooler + ΔS_residual = 1.903 t/day ≈ $1,066/day ≈ $266,400/yr
hull    = 0.612 t/day ≈ $343/day
hull clean payback  = 80,000 / 343   ≈ 233 sea days
T/C + cooler payback = 4,000 / 1,066 ≈ 3.8 sea days
```

Also write `tests/test_reconciliation.py` — a property test over randomly generated (P_b, P_a, S_b, S_a) tuples asserting the identity in §2.1 holds to 1e-9.

---

## 10. Synthetic data generator

Real data may not be available on day one. Build `data/synthetic/generate.py` first so development is never blocked.

Generate 18 months of daily reports for a configurable fleet, with:

- A realistic power-speed curve plus Gaussian noise (σ ≈ 2%)
- Slow linear hull fouling (+0.02%/day power), reset to zero at injected hull-clean events
- **Injected machinery faults** with known ground truth: a turbocharger fouling ramp, a step change in cooler performance, a single-cylinder exhaust temperature excursion
- Bunker stems every ~30 days with LCV drawn from N(40,600, 400)
- Seasonal seawater temperature (sinusoidal, 8–32 °C)
- Weather: Beaufort sampled so ~35% of reports pass the ≤4 gate
- Port stays, manoeuvring periods, and ballast/laden legs
- Deliberate data quality defects: ~5% missing `scav_air_temp`, ~10% of vessels with `power_source = FUEL_INDEX`

Write ground truth to a sidecar file. Then write `tests/test_detection.py` asserting the tool recovers the injected faults within ±20% of their true magnitude and within 21 days of onset. **This is how you know the tool works before you ever see real data.**

---

## 11. Technical stack and layout

Python 3.11. Dependencies via `pyproject.toml`.

```
pandas, numpy, scipy, pydantic, pyyaml, streamlit, altair, pytest
snowflake-connector-python  # optional extra
```

```
fuel-penalty-attribution/
├── README.md
├── pyproject.toml
├── config/
│   ├── economics.yaml
│   ├── filters.yaml
│   ├── rules.yaml
│   └── vessels.yaml
├── src/fpa/
│   ├── schema.py          # pydantic models, enums, validation
│   ├── ingest.py          # load + normalise + unit conversion
│   ├── filters.py         # §4 comparability gates, rejection reasons
│   ├── baseline.py        # §5 curve fitting
│   ├── attribution.py     # §2 decomposition — the core
│   ├── diagnostics.py     # §6 rule engine
│   ├── economics.py       # §7
│   ├── fleet_scan.py      # §8
│   └── adapters/
│       ├── csv_adapter.py
│       └── snowflake_adapter.py
├── app/
│   └── streamlit_app.py
├── data/synthetic/generate.py
└── tests/
```

**Design constraints:**

- `attribution.py` must be pure — pandas in, dataclass out, no I/O, no config reads. It is the part that has to be provably correct.
- Data access goes through an adapter interface so CSV works locally and Snowflake works in the demo environment without touching the core.
- Every computed value carries provenance: which fields it used, whether any were estimated, and the confidence level. The UI displays this.
- Never silently impute a missing value into a calculation that affects attribution. Either degrade the output explicitly or exclude the report.

---

## 12. UI specification

Streamlit, three pages.

### Page 1 — Vessel attribution (the demo screen)

Vessel selector, date selector, baseline period selector.

**Hero line:** "Excess consumption: **+3.0 t/day** vs baseline"

**The waterfall.** A horizontal stacked bar breaking 3.0 t/day into: Hull (0.61) · Fuel quality (0.41) · Ambient (0.07) · Air cooler (0.66) · Turbocharger & combustion (1.24). Colour the fixable segments differently from the non-fixable ones. This chart is the product — make it the largest element on the page.

**Diagnosis cards**, sorted by payback ascending. Each shows fault title, confidence, the evidence (actual parameter deltas — "scav air pressure 1.72 bar vs 1.85 expected"), recommended action, cost, daily saving, payback in days.

**The comparison callout**, rendered as a distinct panel:

> Hull clean: $80,000 → saves $343/day → **233 days to pay back**
> Turbocharger wash + cooler clean: $4,000 → saves $1,066/day → **4 days to pay back**

**Data quality footer:** "17 of 94 reports comparable" with an expandable rejection-reason breakdown, and the `power_source` for this vessel.

### Page 2 — Trend

Time series of the four SFOC components stacked, plus hull excess power, over the selected window. Vertical markers for drydock, hull clean, and bunker stem changes. The goal is that a viewer can see the moment a fault began.

### Page 3 — Fleet scan

Table of drift episodes, sorted by attributable USD. Aggregate headline figure at the top. CSV export.

**UI rules:** no scores out of 100, no gauges, no invented indices. Every number on screen is either a physical quantity in its natural unit or a currency amount. If a value is estimated rather than measured, say so next to it.

---

## 13. Build order

| Day | Deliverable | Gate |
|---|---|---|
| 1 | Schema, ingest, synthetic generator, golden test **passing** | §9 test green |
| 1 (parallel) | **Audit real data availability** — how many vessels report shaft power, scav air temp, seawater temp, LCV? | Determines everything below |
| 2 | Filters, baseline fitting, attribution core | Reconciliation property test green |
| 3 | Fleet scan on real historical data | **The headline number exists** |
| 4 | Diagnostic rule engine, economics | Detection test on synthetic faults green |
| 5 | Streamlit page 1 | Demo path works end to end |
| 6 | Pages 2–3, polish, pitch preparation | Rehearsed demo that cannot break |
| 7 | Buffer | — |

**Day 1 is a go/no-go.** If shaft power is unavailable across the fleet, the engine side cannot be computed and the concept needs rescoping to hull-only, or to indicated-power estimation. Find this out on Monday morning.

---

## 14. Non-goals

Explicitly out of scope. Do not build these.

- Real-time or high-frequency sensor ingestion — daily reports only
- Machine learning of any kind. The value is that the method is physically explainable and a chief engineer can check it by hand.
- Maintenance scheduling, work order generation, CMMS integration
- Charter party performance claim calculation (adjacent product, different tool)
- Auxiliary engines, boilers, shaft generators — main engine only
- Weather routing or voyage optimisation
- Full ISO 3046 correction chain including humidity and barometric pressure — v2
- Anything requiring OEM proprietary data the vessel does not already hold

---

## 15. Acceptance criteria

The build is done when:

1. Golden test (§9) passes with exact expected values
2. Reconciliation property test passes over 10,000 random inputs
3. Synthetic detection test recovers injected faults within ±20% magnitude and 21 days of onset
4. A `FUEL_INDEX` power source produces a null engine attribution and a visible warning, never a number
5. Fewer than 8 comparable reports produces `INSUFFICIENT_DATA`, never a low-confidence guess
6. Fleet scan runs over the full historical dataset and produces the aggregate figure
7. The demo path — select vessel, see waterfall, see payback comparison — completes in under 10 seconds
8. Every displayed number can be traced to its input fields via the provenance record

---

## 16. Notes for the implementer

- The single most likely failure mode is a plausible-looking attribution built on a subtly wrong decomposition. The reconciliation identity is the guard. Test it first, test it hard.
- The second most likely failure mode is the circularity trap in §2.3. It produces no error and no warning — just a flat line and a false conclusion.
- Resist the urge to add fields, scores, or model complexity. The product's credibility comes from a chief engineer being able to check the arithmetic on paper. Every added layer of sophistication reduces that.
- When a physical quantity is missing, prefer excluding the report over imputing the value. A smaller honest dataset beats a larger fabricated one, and the audience for this tool will notice the difference.
