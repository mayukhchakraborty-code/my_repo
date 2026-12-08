# 02 — Main Engines & Propulsion Plants

## 1. Propulsion plant options
| Plant | Where used | Pros | Cons |
|---|---|---|---|
| Slow-speed 2-stroke diesel, direct drive | Bulkers, tankers, containerships | Best efficiency (~50% thermal), burns cheap fuel, reversible, directly coupled | Large/tall, heavy, noisy low-freq vibration |
| Medium-speed 4-stroke + gearbox | Ferries, ro-ro, offshore, small cargo | Compact, redundancy with multiple engines, CPP-friendly | Higher SFOC, more maintenance |
| Diesel-electric | Cruise, DP offshore, icebreakers, shuttle tankers | Flexible layout, redundancy, easy hybrid/battery, quiet | Conversion losses (~8–10%), costly |
| Steam turbine | Older LNG carriers | Uses boil-off gas, reliable | Low efficiency (~30%) |
| Gas turbine / COGAG/CODAG | Fast ferries, naval | Very high power density | Poor part-load SFOC, premium fuel |
| Hybrid (diesel + battery/shaft gen) | Tugs, ferries, PSV | Peak shaving, zero-emission ports | Battery cost, space, fire safety |
| Fuel cells | Pilots, small ferries | Very low emissions | Cost, durability, fuel storage |
| Wind-assist / auxiliary | Retrofit on bulkers/tankers/ro-ro | Fuel saving | Route-dependent, deck space |

## 2. Diesel engine fundamentals
**Four-stroke cycle:** intake → compression → power → exhaust (2 crank revolutions per cycle).
**Two-stroke cycle:** compression/power in one revolution; scavenging via ports (uniflow with exhaust valve in large marine engines).
- **Mean effective pressure (MEP):** P = pme × Vswept × n × z / (60 × k) → power from pressure, swept volume, speed, cylinders, k = 1 (2-stroke) or 2 (4-stroke).
- **Mean piston speed** = 2 × stroke × rpm / 60 (m/s). Limit ~8–9 m/s slow-speed, ~10–11 m/s medium-speed.
- **Compression ratio** ~ 14–22:1. Peak firing pressure 130–200+ bar in modern engines.
- **Thermal efficiency:** 45–52% for large 2-stroke at best load; heat balance ≈ 50% shaft, 25–30% exhaust, 15% jacket/air cooler/lube, 5% radiation.
- **SFOC** (specific fuel oil consumption) in g/kWh; **specific energy** SEC; **BMEP**; **IMEP** from indicator diagram; **pmax, pcomp** monitoring.

### Slow-speed two-stroke (crosshead) — MAN B&W, WinGD (Wärtsilä Sulzer), Mitsubishi UEC
- **Crosshead** separates side thrust from piston rod; lube oil systems: **system oil** for bearings/crosshead, **cylinder oil** for liner lubrication (separate).
- **Uniflow scavenging:** scavenge air through ports in the lower liner; exhaust through hydraulically actuated exhaust valve in cylinder cover.
- **Electronic engines:** MAN **ME/ME-C/ME-GI**, WinGD **X, X-DF, RT-flex**: electronically controlled fuel injection and exhaust valve timing (hydraulic power supply), allow Tier II/III modes and flexible optimisation. Older **MC** engines use mechanical cams.
- **Common-rail** (RT-flex) vs **ME hydraulic-electronic** (intensifier) injection.
- **Engine families:** MAN ME-C, ME-GI (gas), ME-LGIM (methanol), ME-LGIA (ammonia); WinGD X-DF/X-DF-A (ammonia); WinGD X-DF-M (methanol); Wärtsilä 4-stroke 31, 46, 46DF, 31DF.
- **Components:** bedplate, A-frame, entablature (tie rods), cylinder liner + cover, piston (crown, rod, skirt), crosshead, connecting rod, crankshaft (semi-built / welded), thrust bearing, camshaft or hydraulic power supply, turbocharger(s), scavenge air cooler, auxiliary blowers.
- **Bore sizes:** 250 mm to 1,000 mm; **power** 3 MW to 80+ MW per engine; **speed** 55–250 rpm.
- **Lubrication:** **cylinder oil BN** (base number) matched to fuel sulphur (BN 15–25 for low-S fuels; 70–100 for HFO historically); feed-rate dosing in g/kWh (~0.6–1.2); acid neutralisation and scuffing control.
- **Typical faults:** scuffing / cold corrosion, ring sticking, exhaust valve leakage, turbocharger fouling/surging, fuel valve problems, crosshead bearing wear, bearing damage from vibration, liner wear (cat-fines), crankcase explosions (oil mist detector, relief valves).
- **Torsional vibration & axial vibration** — dampers, tuning, barred-speed range (mark on tachometer; do not dwell).

### Medium-speed four-stroke (trunk piston) — Wärtsilä, MAN, Caterpillar/MaK, Hyundai, Yanmar, Daihatsu, Cummins
- Speed 500–1,200 rpm; 0.5–20 MW; drives gearbox or generator.
- Trunk piston lubricated by single oil system; liners with cooling; V and inline.
- Used as **auxiliary generators (gensets)** on virtually all ships; as main engines on ferries, tugs, ro-ro.

## 3. Forced induction & air system
- **Turbocharger:** exhaust-gas turbine drives compressor; boosts air density. Constant pressure vs pulse turbocharging. VTG/VTA variable geometry, **power turbine (TCS/PTO)**, **cut-out** operation, **waste-gate**, **turbo-compound system (TCS)** + generator.
- **Scavenge air cooler** + **water separator** (condensate).
- **Auxiliary blowers** for low-load operation.
- **Surging** — unstable compressor operation; causes: dirty filter, fouled turbine, damaged nozzle ring, engine misfiring.
- **Washing:** water-wash compressor/turbine online (intervals per maker).

## 4. Fuel injection, combustion & performance
- Injection pump → HP pipe → injector (fuel valve). Cooling of fuel valve in some designs.
- **Fuel viscosity at injector:** ~10–15 cSt (HFO heated to 120–150 °C); **viscorator** regulation.
- **Combustion phases:** ignition delay, premix, diffusion, late burning.
- **Indicator cards, pcomp/pmax, exhaust temperature deviations**: analysis for cylinder balancing.
- **Variable Injection Timing (VIT)**, **Variable Compression Ratio (VCR)** (WinGD), **cylinder bypass** (Tier II at low load).
- **Engine modes:** Tier II / Tier III (NOx), low-load, ECO, **economy mode** (delta tuning/part-load tuning), **EGB (exhaust gas bypass)**, **EGR (exhaust gas recirculation)**.
- **Load:** ~**75–85% MCR** usually best SFOC; **NCR (normal continuous rating)** vs **MCR**; **overload** 110% for 1 h/12 h typical.

## 5. Dual-fuel and alternative-fuel engines
| Concept | How it works | Notes |
|---|---|---|
| **Low-pressure DF (Otto cycle)** — Wärtsilä 46DF/50DF, WinGD X-DF | Premixed gas–air + pilot diesel ignition | Methane slip (needs mitigation), Tier III compliant in gas mode |
| **High-pressure DF (diesel cycle)** — MAN ME-GI | Gas injected at ~300 bar near TDC with pilot oil | Little methane slip; needs HP gas compressors/pumps |
| **Methanol** (MAN ME-LGIM, Wärtsilä 32M, WinGD X-DF-M) | Liquid injection | Toxic/low flash point (12 °C), needs safety systems, **pilot oil** |
| **Ethane / LPG** (ME-LGIE / LGIP) | Liquid-gas injection | Used on gas carriers |
| **Ammonia** (MAN ME-LGIA, WinGD X-DF-A, Wärtsilä 25 Ammonia) | Ammonia + pilot; N2O/ammonia slip management (SCR) | Toxic, corrosion; **IMO interim guidelines** for ammonia (MSC.1/Circ.1687) |
| **Hydrogen** (ICE / fuel cell) | H2 burn or electrochemical | Very low density; mostly pilots |
| **Biofuels (FAME/HVO/B20-B100)** | Drop-in or blends | See fuels file; check ISO 8217, stability, cold flow |
- **Methane slip:** unburnt CH4 (GWP ≈ 28–30 over 100 years; ≈ 80+ over 20 years) can offset LNG's CO2 advantage; typical low-pressure DF slip 2–5% of fuel energy historically; improved designs lower it.

## 6. Steam & gas turbines, electric and hybrid
- **Steam turbine plants:** boiler → HP/LP turbines → reduction gear → shaft. Used in older LNG carriers (boil-off as fuel). Newer LNG carriers use **ME-GI, X-DF, or DFDE**.
- **Gas turbines** — COGAG, CODAG, CODLAG; aero-derivative on fast ferries, naval.
- **Diesel-electric:** gensets → switchboard → **VFD (variable-frequency drive)** → electric propulsion motors; or **azimuth pods** (Azipod, Mermaid). Voltage 690 V, 3.3 kV, 6.6 kV, 11 kV. **Power management system (PMS)** shares load, blackout prevention.
- **Shaft generator / PTO / PTI / PTH:** PTO (take-off generates), PTI (take-in boost), "take-me-home" emergency. **Constant frequency** via CPP + gearbox or inverter.
- **Battery hybrid:** peak shaving, spinning reserve, zero-emission harbour mode; **DC grid** options; fire/thermal-runaway risk (class notation BATTERY(SAFE)/ESS).
- **Shore power / cold ironing (OPS):** connect to grid in port; HV (6.6/11 kV, IEC/IEEE 80005-1) or LV (80005-3).
- **Fuel cells:** PEM (hydrogen), SOFC (high-temp, various fuels), methanol-reformer; efficiency ~ 45–60%.
- **Nuclear:** icebreakers, naval; commercial marine nuclear (microreactors, MSR) under study — regulatory framework absent.

## 7. Engine ratings & operating limits
- **SMCR (specified MCR)** = contract power and speed point; **layout diagram** shows rating field (L1–L4).
- **Engine margin** ~10–15% for weather; **sea margin** ~15–20% (power) for added resistance.
- **Light running margin (propeller)** — 3–7% to compensate for fouling and weather; running "heavy" overloads engine.
- **Torque limit**, **turbocharger limit**, **speed limit**, **fuel index limit**, **scavenge air pressure limit** (governor).
- **Cooling system temperatures:** HT jacket ~80–90 °C outlet; LT ~35–40 °C; scavenge air out ~40–50 °C; lube oil inlet ~45 °C; exhaust gas out ~ 300–450 °C.
- **Minimum load** to avoid cylinder wear/fouling: ~20–30% MCR continuous.

## 8. Starting, manoeuvring & shutdown
- **Starting air:** 30 bar; air start valves; non-return valves and flame arrestors. SOLAS requires starting-air capacity for at least **12 consecutive starts** of a reversible main engine (alternating ahead/astern) and **6** for a non-reversible one (CPP or gearbox-driven).
- **Turning gear / blow-through / slow-turn** before start; indicator cocks open historically.
- **Reversing:** 2-stroke direct reverse by change of timing; CPP changes pitch; medium-speed drives gearbox/CPP.
- **Shutdowns/slowdowns:** high crankcase oil mist, low lube oil pressure, overspeed, high jacket temp; SOLAS and class require independent safety system.
- **Manoeuvring (full ahead → finished with engines):** pre-warm (jacket, lube), change over to MDO/MGO in ECA and for low load; **engine telegraph** and **bridge control**.

## 9. Typical efficiency figures
| Engine | Thermal efficiency | SFOC (g/kWh) |
|---|---|---|
| Large 2-stroke (ME-C) | 49–53% | 155–170 |
| Medium-speed 4-stroke | 42–47% | 175–195 |
| LNG DF Otto engine | 45–48% | ~7,500 kJ/kWh |
| Steam turbine plant | 28–33% | — |
| Fuel cell (PEM) | 45–55% | — |
