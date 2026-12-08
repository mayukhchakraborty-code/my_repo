# 01 — Ship Types, Hull & Naval Architecture

## 1. What marine engineering covers
- **Naval architecture** — the ship as a floating structure: form, stability, strength, resistance, seakeeping.
- **Marine engineering** — the machinery that propels the ship and supports life aboard: engines, shafting, auxiliaries, electrics, controls.
- **Ocean / offshore engineering** — platforms, subsea, moorings.
- **Shipboard operations engineering** — operating, maintaining and optimising the plant, within regulation.

## 2. Ship types (commercial)
| Group | Types | Notes |
|---|---|---|
| Dry bulk | Handysize, Handymax/Supramax, Panamax/Kamsarmax, Capesize, VLOC | Cargo holds, hatch covers, bulk cargo (iron ore, coal, grain). Size class by DWT. |
| Tankers | Product, Aframax, Suezmax, VLCC/ULCC, chemical, asphalt | Cargo tanks, pumps, inert gas (IGS), COW. Double hull (MARPOL Annex I). |
| Gas carriers | LNG (membrane / Moss), LPG (pressurised, semi-ref, fully-ref), ethylene, CO2 | Cryogenic cargo, boil-off handled by reliq., burning in engines, or GCU. |
| Container | Feeder to ULCV (24,000+ TEU) | Cell guides, lashing, reefer plugs, high speed → high power. |
| General / multipurpose | General cargo, heavy lift, project, ro-ro, ro-pax, PCTC (car carrier) | Cranes/ramps; large windage on PCTC. |
| Passenger | Cruise, ferries, ro-pax | Hotel load large; SOLAS safe-return-to-port, stringent stability (damage). |
| Offshore | PSV, AHTS, OSV, drillships, FPSO, cable-layers, SOV/CTV | DP (dynamic positioning), diesel-electric common. |
| Service / special | Tugs (ASD/Voith), dredgers, icebreakers, research, fishing | Bollard-pull, high manoeuvrability. |
| Naval | Frigates, destroyers, submarines, carriers | Separate rules; not covered here. |

**Size limits shaping design:** Suez / Panama (neo-Panamax locks) / Malacca (Malaccamax) / St Lawrence Seaway (Seawaymax).

## 3. Principal dimensions & coefficients
- **LOA** length overall; **LBP** length between perpendiculars; **LWL** waterline length.
- **B** beam (moulded breadth); **D** depth (to main deck); **T** draught; **freeboard** = D − T (+ deck thickness).
- **Displacement (Δ)** = weight of water displaced = ship weight (tonnes).
- **Block coefficient Cb** = ∇ / (L·B·T). Full forms (tankers/bulkers) 0.80–0.88; fine forms (container/ferry) 0.55–0.70.
- **Prismatic Cp**, **midship Cm**, **waterplane Cwp** — fullness of ends/section/waterplane.
- **Froude number Fn** = V / √(g·L). Wave-making resistance grows rapidly above Fn ≈ 0.25–0.30.
- **Hull speed** (displacement) ≈ 1.34·√LWL(ft) knots (rule of thumb).

## 4. Tonnage & weights
- **GT (gross tonnage)** — dimensionless volume measure (Convention 1969). Basis for many rules and port dues.
- **NT (net tonnage)** — cargo-earning volume.
- **DWT (deadweight)** — cargo + fuel + water + stores + crew at the design draught. DWT = Displacement − Lightship.
- **Lightship** — empty ship weight (hull, machinery, outfit).
- **TEU** — 20-ft container equivalent; **CBM** — cargo volume; **LDT** — lightship (recycling value).

## 5. Hydrostatics & stability
Key points on stability (intact):
- **G** centre of gravity, **B** centre of buoyancy, **M** metacentre, **K** keel.
- **KM** = KB + BM; **BM = I / ∇** (I = waterplane second moment). **GM = KM − KG.**
- **GM (metacentric height)** positive = initially stable. Large GM → stiff, short roll period, uncomfortable, high cargo/lashing loads. Small GM → tender, long roll period, danger of capsize.
- **GZ curve (righting lever):** GZ ≈ GM·sin θ for small angles. Intact criteria (IMO 2008 IS Code): area under GZ 0–30° ≥ 0.055 m·rad, 0–40° ≥ 0.09, 30–40° ≥ 0.03; max GZ ≥ 0.20 m at ≥ 25°; initial GM ≥ 0.15 m.
- **Free-surface effect:** slack tanks reduce effective GM (GG' = ρ_liquid·i / Δ). Keep tanks full or empty; use baffles.
- **Heel:** angle of loll (negative GM), list (off-centre G), wind heeling and turning heel.
- **Trim & draught:** change of trim moment (MCT 1 cm, TPC). Longitudinal centres LCB/LCF.
- **Damage stability:** floodable length, permeability, SOLAS probabilistic regime (Attained index A ≥ Required index R), margin line.
- **Dynamic stability issues:** parametric rolling, pure loss of stability on wave crest, broaching/surf-riding, dead-ship condition → IMO Second-Generation Intact Stability Criteria.
- **Grain, timber, container deck-cargo, towing/pulling cases** have specific stability codes.
- **Loading computer** performs stability/strength checks against approved limits.

## 6. Longitudinal & local strength
- Hull girder: hogging (crest amidships) / sagging (trough amidships). **Still-water bending moment** from loading + **wave bending moment** from sea state; **SWBM limits** set by class.
- Section modulus (Z = I/y) sets stress: σ = M/Z. Shear force and torsion matter for open-hatch containerships.
- **Structural arrangement:** longitudinal framing (tankers/bulkers deck & bottom), transverse framing (small ships), double bottom, wing tanks, hopper/topside tanks, corrugated bulkheads.
- **Materials:** mild steel (A/B/D/E grades), higher-tensile steels (AH32/36/40, EH grades), stainless steel, aluminium (fast craft, superstructure), GRP/composites (small craft).
- **Failure modes:** fatigue cracking (hatch corners, longitudinal end connections), corrosion, buckling, brittle fracture (cold), slamming damage, grounding.
- **Classification rules (IACS Common Structural Rules, CSR)** for bulk carriers and double-hull tankers: net-scantling approach, corrosion margins.
- **Corrosion control:** coatings (PSPC for ballast tanks), cathodic protection (sacrificial anodes, ICCP), structural renewal criteria.

## 7. Resistance & powering
Total resistance R_T = R_F (frictional) + R_R (residuary: wave, form, eddy) + R_A (air, appendage, roughness).
- **Frictional resistance** via ITTC-1957 line: Cf = 0.075 / (log10(Re) − 2)². Dominant for slow full ships (70–85%).
- **Wave resistance** dominant for fast fine ships. Bulbous bows reduce wave making at design speed.
- **Appendage resistance:** rudder, bilge keels, thruster tunnels, sea chests, shafts/struts.
- **Added resistance** in waves/wind; **hull roughness & fouling** raise frictional resistance, often 10–30%+ if neglected.
- **Model testing** (towing tank): Froude scaling for residuary resistance, ITTC extrapolation, form factor (1+k), correlation allowance Ca. **CFD** increasingly complements tanks.
- **Power chain:** Effective power PE = R_T·V → Delivered PD = PE/ηD (QPC) → Shaft PS → Brake BHP at engine. Efficiencies: hull (1−t)/(1−w), relative-rotative ηR, open-water ηO, shaft ηS (≈ 0.98), gearbox ηG (≈ 0.97).
- **Propeller–hull interaction:** wake fraction w, thrust deduction t.
- **Speed–power law:** for a ship at constant conditions, P ∝ V³ (approximately; exponent often 3–4 above design speed). Fuel per day ∝ V³; fuel per nm ∝ V². This underlies **slow steaming**.

## 8. Seakeeping & manoeuvring
- Six degrees of freedom: surge, sway, heave, roll, pitch, yaw. Roll period T ≈ 2·C·B/√GM (C ≈ 0.4 for loaded; formula in IS Code).
- **Seakeeping ills:** slamming, deck wetness, propeller racing, large accelerations, parametric roll. Mitigation: heading/speed changes, stabilisers (fins, tanks), voyage optimisation.
- **Stabilisers:** fin (active), anti-roll tanks (passive/active), bilge keels, gyroscopic.
- **Manoeuvring:** turning circle (advance, transfer, tactical diameter), zig-zag test, crash-stop, stopping distance; IMO standards (MSC.137(76)): advance ≤ 4.5 L, tactical diameter ≤ 5 L, stopping ≤ 15 L.
- **Shallow-water / bank effects:** squat (stern settles, speed increases draft), interaction between ships, canal effect; keep UKC margin.
- **Dynamic positioning (DP):** thruster allocation, DP classes 1/2/3 by redundancy.

## 9. Load lines & freeboard
- International Convention on Load Lines (1966, as amended). Marks: Tropical (T), Fresh (F), Summer (S), Winter (W), Winter North Atlantic (WNA), Timber variants.
- Assigns minimum freeboard to protect reserve buoyancy; Plimsoll mark on the side; zones by region and season.
- Class/flag survey checks hull, hatch covers, ventilators, air pipes, freeing ports, weathertight integrity.

## 10. Hull design trends
- Longer, slender hulls, bulbous bow optimisation, wave-piercing "X-bow" for offshore.
- Air lubrication (micro-bubble carpets) to reduce friction; hull coatings (silicone foul-release, self-polishing copolymer).
- Weight reduction (high tensile steel, aluminium), battery space.
- **Wind-assist:** rotor sails (Flettner), rigid/wing sails, suction wings, kites; typical savings 5–20% depending on route and ship.
- Ammonia/methanol/hydrogen tank volumes make design changes (larger fuel tanks, safe distances).
- **Shipbuilding sequence:** concept → contract design → class approval → steel cutting → block build → launch → outfitting → sea trials → delivery. Sea trial checks: speed, bollard/crash-stop, steering, anchors, endurance, noise/vibration, emissions.

## 11. Common numbers for sanity checks
| Item | Typical value |
|---|---|
| VLCC | ~300,000 DWT, ~330 m LOA, ~11–14 kn service speed, ~25–30 MW |
| Capesize | ~180,000 DWT, ~290 m, ~13–14 kn, ~11–16 MW |
| 14,000 TEU container | ~370 m, ~22 kn max, ~60–65 MW |
| Cruise ship (large) | ~5,000 pax, ~20 kn, 60–80 MW diesel-electric |
| Slow-speed 2-stroke SFOC | ~160–180 g/kWh at best-point load |
| Hull friction share (loaded VLCC, 14 kn) | ~70–80% of total resistance |
