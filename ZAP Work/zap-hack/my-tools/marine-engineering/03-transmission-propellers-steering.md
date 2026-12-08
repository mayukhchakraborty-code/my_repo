# 03 — Transmission, Propellers & Steering

## 1. Shafting arrangement
Engine → (gearbox) → **thrust shaft** (thrust block) → **intermediate shaft(s)** with bearings → **tail (propeller) shaft** → propeller.
- **Thrust block (Michell tilting-pad):** transmits propeller thrust to the hull. In many 2-strokes it is integral with the engine bedplate.
- **Intermediate shaft bearings:** white-metal or roller; lubricated by oil, cooled by oil/water.
- **Stern tube:** oil-lubricated (white-metal bearings, forward and aft seals) or water-lubricated (polymer/rubber bearings). Environmentally Acceptable Lubricants (EAL) used under USCG VGP/VIDA.
- **Seals:** lip seals, face seals; failure → oil leakage (pollution) or water ingress.
- **Shaft earthing:** brushes/slip rings prevent galvanic damage to bearings.
- **Torsionmeter / shaft power meter:** strain-gauge or magneto-elastic torque measurement. Power P = 2π × N(rpm)/60 × Q(kN·m). Used for CII, shaft-power-limit (EPL/ShaPoLi) verification, performance analysis.
- **Torsional/whirling/axial vibration** analyses define **barred speed ranges**.
- **Shaft power limitation (ShaPoLi/EPL)**: engine power limited by system to meet EEXI; override only for safety (record in log).
- **Shaft locking / turning gear / shaft brake** for maintenance and sailing without engine.
- **Reduction gearbox:** single/double reduction, with multiple PTO inputs/outputs; clutch (hydraulic, friction), quill shaft, oil cooler, filters.
- **Flexible couplings & dampers:** reduce torsional stress (elastomeric, rubber, spring, viscous).

## 2. Propellers
**Types:**
- **Fixed-pitch (FPP):** cast, one piece; simplest, most efficient for fixed design point. Direct-drive 2-stroke ships.
- **Controllable-pitch (CPP):** hub houses mechanism; pitch hydraulic; allows constant rpm for shaft generator; fast response; slightly lower efficiency; more maintenance.
- **Ducted (Kort nozzle):** tugs, fishing, trawlers — high thrust at low speed.
- **Contra-rotating (CRP), tandem, surface-piercing, waterjet, Voith-Schneider, azimuthing pods, Z-drives.**
- **Pump-jets** (naval).

**Geometry & terms:**
- **Diameter D**, **pitch P**, **P/D ratio**, **expanded area ratio (EAR/AE/A0)**, **blade count Z (3–7)**, **rake**, **skew** (reduces vibration), **hub ratio**, **boss cap fin (PBCF)**.
- **Pitch** = theoretical advance per revolution (m); **slip** apparent S_a = (P·n − V_s)/(P·n) (relative to ship speed); true slip uses wake-adjusted speed Va.
- **Advance ratio J = Va / (n·D)**; thrust coefficient KT = T/(ρ n² D⁴); torque coefficient KQ = Q/(ρ n² D⁵); open-water efficiency ηO = (J/2π)(KT/KQ).
- **Cavitation:** local pressure falls below vapour pressure → bubbles collapse → erosion, noise, vibration, thrust loss. Mitigate: increase blade area, lower tip speed, skew, optimise pitch. **Cavitation number σ**, Burrill diagram.
- **Materials:** nickel-aluminium bronze (NAB/CuNiAl), manganese-aluminium bronze (MAB), stainless steel; coated or polished for roughness control.
- **Polishing & cleaning:** frequent in-water brushing prevents roughness; **propeller polishing can give ~2–4% power savings**.
- **Efficiency trend:** larger diameter, slower rpm = higher ηO (limited by draught, hull clearance, engine rpm).

**Wake & hull interaction:** nominal wake fraction w_n ≈ 0.25–0.40 for full-form ships; thrust deduction t ≈ 0.15–0.25. ηH = (1−t)/(1−w) can exceed 1.

## 3. Energy-saving devices (ESDs)
| Device | Principle | Typical saving |
|---|---|---|
| Pre-swirl duct / Mewis duct | Improves flow into propeller | 3–6% |
| Pre-swirl stators | Counter propeller rotation | 2–5% |
| Propeller boss cap fins (PBCF) | Reduce hub vortex | 1–3% |
| Rudder bulb / twisted rudder / costa bulb | Recover rotational energy | 2–4% |
| Post-swirl fins | Fins on rudder | 1–3% |
| Contra-rotating propellers | Counter-rotating rear propeller | 6–12% |
| Air lubrication (hull) | Air bubbles under flat bottom | 3–10% |
| Hull coatings (silicone, SPC) | Lower roughness | 1–5% |
| Wind-assist (rotor/wing sails) | Aero thrust | 5–20% |
| Optimised bulb/bow retrofit | Cut wave resistance at actual draught | 2–6% |
- Real savings vary by route, ship type, loading, and verification method (model test vs CFD vs sea trial; IMO MEPC.1/Circ.896 on innovative technology).

## 4. Steering systems
- **Rudder types:** simple plate, streamlined, semi-balanced, **spade (balanced)**, flap rudders (Becker), Schilling, twisted leading edge, rudder with bulb.
- **Steering gear:** **hydraulic ram (four-ram, two-ram)**, **rotary vane**; two independent power units required (SOLAS II-1): main and auxiliary; steering gear must turn rudder from 35° one side to 35° other in ≤ 28 s at deepest draught/full speed; auxiliary ≥ 15°/60 s at half speed.
- **Control:** bridge telemotor, helm/wheel, autopilot, follow-up, non-follow-up (NFU); emergency control from steering compartment; alarm (low oil level, motor overload, power failure, hydraulic lock).
- **Rudder angle indicator**, **rudder stock**, **bearings**, **tiller**, **steering gear room emergency procedures** (changeover, local control).
- **Azimuth thrusters (ASD tugs, Azipods)** — 360° steering, no rudder.
- **Tunnel (bow/stern) thrusters:** 2–4 MW typical; used for berthing, DP; powered by electric motor/hydraulics/engine; cause ship vibration and can overload gensets.

## 5. Common faults
- Stern-tube oil leakage (seal damage), high bearing temperature, shaft misalignment, propeller damage by debris/grounding, cavitation erosion, propeller singing, torsional vibration, hunting steering gear, hydraulic oil contamination, rudder stock leakage, rudder carrier bearing wear.

## 6. Key calculations
- **Shaft power** PS = 2π·n·Q (kW with Q in kN·m, n in rps).
- **Slip** = 1 − (Vs·0.5144)/(P·n/60·...) — use consistent units. Practical apparent slip 0–10% in fair weather; rising slip is a fouling indicator.
- **Admiralty coefficient** Ac = Δ^(2/3) · V³ / P; **Fuel coefficient** Fc = Δ^(2/3) · V³ / F (per day). Use for quick comparisons across similar ships.
- **Propeller law:** P ∝ n³; torque ∝ n²; thrust ∝ n². Used to check engine loading vs rpm (propeller curve).
- **Bollard pull** ≈ 0.1–0.3 tonne per kW for tugs depending on nozzle and propeller.
