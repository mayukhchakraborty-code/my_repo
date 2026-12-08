# 05 — Electrical, Automation & Controls

## 1. Ship power system
- **Generation:** diesel gensets (typically 2–6 units), shaft generator (PTO), steam turbo-generator, waste-heat generators, batteries, fuel cells, shore power. Emergency generator (see 04).
- **Voltage levels:** 230/440/690 V AC (LV); **3.3/6.6/11 kV (HV)** on large power plants (cruise, DP, LNG carriers). Frequency **60 Hz** (most deep-sea) or **50 Hz**.
- **Main switchboard (MSB)** with busbar sections, bus-tie breakers, generator circuit breakers, feeders, protective relays. **Emergency switchboard (ESB)** interlocked to MSB.
- **Transformers** (440/230 V lighting), **UPS** for navigation/automation, **battery chargers**, **DC supplies (24 V)**.
- **Distribution:** feeder panels, motor control centres (MCC), group starters, **earth fault monitoring** (insulation monitoring on IT systems), **ELCB**.
- **Protection:** overcurrent, short-circuit, reverse power (generator motoring), under/over-voltage, under/over-frequency, loss of excitation, differential (HV), **preferential trip** for non-essential loads, **blackout restart** (auto-start standby generator; dead-bus closing).
- **Power management system (PMS):** auto-start/stop of gensets by load, load sharing (isochronous/droop), **load-dependent start/stop**, **blackout prevention**, **heavy consumer interlocks** (thrusters).
- **Harmonics:** VFDs/drives distort waveform; filters (passive/active), 12/18-pulse drives; classification limit THD ≤ 5% typical.

## 2. Motors & drives
- **AC induction motors** (most), **synchronous** (propulsion), **permanent magnet** (high efficiency/pods), **DC** (older winches).
- **Starting methods:** DOL, star-delta, soft starter, VFD.
- **Variable-frequency drives (VFD):** pumps/fans energy saving (affinity laws), propulsion converters (PWM, 12-pulse), **DC link**.
- **Insulation:** IP rating, class F/H, insulation resistance test (megger); **cleaning/drying** before start after wet.
- **Maintenance:** bearings (grease), winding resistance, **thermography**, **vibration analysis**.

## 3. Cables, earthing, hazardous areas
- **Marine cables:** halogen-free, flame-retardant (IEC 60092); **fire-resistant cables** for essential services.
- **Earthing:** IT (insulated neutral) systems common on LV; **neutral earthing resistor** (HV).
- **Hazardous areas (Ex):** zones 0/1/2, equipment certified Ex d/e/i/p; tanker/gas carriers: intrinsically safe lamps, radios.
- **Lightning protection**, **cathodic protection** (ICCP), **shaft earthing**.

## 4. Automation & control
- **Automation levels (class notations):** UMS/ACCU/E0 (periodically unattended machinery space); **unattended ER alarm** → engineer's call.
- **Alarm & monitoring system (AMS):** sensors (temperature RTD/PT100, thermocouple, pressure transmitters 4–20 mA, level, flow, vibration) → PLC/DCS → HMI (**IAS = integrated automation system**) → alarm printer/log, bridge display, extension alarm to cabins.
- **Safety system (shutdown/slowdown):** independent from control (**SIL** levels, class requirements).
- **Control loops:** PID for temperature (3-way valves), pressure, level, viscosity; **cascade**, **feed-forward**.
- **Engine control system (ECS):** governor (speed/load), fuel limiters, scavenge-pressure limiters, **ME-ECS**, **WinGD WiCE**; **remote control** from bridge/ECR/local, with **change-over** procedure and "emergency manoeuvring".
- **Condition monitoring:** cylinder pressure (CBM), vibration, oil quality, bearing temp; **data historian** and **performance analytics**.
- **Maintenance & configuration:** access control, software versioning, backup of configuration — **cyber risk** (see below).

## 5. Navigation & communication (for engineers)
- **Bridge equipment:** radar (X/S band), ECDIS, GNSS (GPS), gyrocompass, magnetic compass, autopilot, echosounder, speed log (Doppler/EM), **AIS**, **VDR/S-VDR**, **BNWAS** (bridge navigational watch alarm), **GMDSS** (VHF DSC, MF/HF, Inmarsat/Iridium, EPIRB, SART, NAVTEX).
- **Satellite comms:** VSAT (Ku/Ka band), Starlink/OneWeb/LEO terminals, Inmarsat FleetBroadband; used for **crew welfare, remote diagnostics, data reporting**.
- **Interfaces:** **NMEA 0183/2000**, **IEC 61162**, **Modbus**, **OPC UA**, **CAN bus**, **Profibus**.

## 6. Cyber security
- **IMO Resolution MSC.428(98):** cyber risk to be addressed in the **ISM Code Safety Management System** from first annual verification after 1 Jan 2021.
- **IACS UR E26 (ship cyber resilience) and E27 (on-board systems and equipment)** apply to new ships contracted for construction on or after **1 July 2024**; class notations CyberSafe, CYBER SECURE etc.
- **Typical controls:** network segmentation (OT/IT), firewalls/data diodes, USB control, patching policy, secure remote access, backups, incident response, crew awareness (phishing).
- **Threats:** ransomware, GNSS spoofing/jamming, compromised ECDIS updates, supply-chain malware, insecure remote vendor sessions.

## 7. Batteries & energy storage
- **Chemistries:** Li-ion NMC/LFP/LTO; **BMS** (battery management system), **cell balancing**, **thermal management**, off-gas detection, DC fault protection.
- **Fire safety:** thermal runaway cannot be extinguished by CO2 alone; use water-based cooling, class rules (DNV BATTERY(SAFE), ABS ESS, LR). **IMO interim guidelines** for ESS in progress.
- **Applications:** peak shaving, spinning reserve, zero-emission operation, DP redundancy, shore-power/battery-only port stays.

## 8. Common electrical faults
- Generator tripping (reverse power, overload, frequency dips), **blackout** (all sources lost), tripped breakers from short-circuit, insulation resistance drops (damp, salt), **earth faults** (single earth on IT does not trip; second earth does), motor overheating from poor cooling or voltage imbalance, harmonics heating transformers, flickering lights from load swings, failed UPS batteries.

## 9. Key formulae
- **Three-phase power:** P = √3·V·I·cos φ (kW, V line-to-line, I line current).
- **Apparent power S = √3·V·I** (kVA); **reactive Q = √3·V·I·sin φ** (kVAr).
- **Synchronous speed** n_s = 120 f / p (rpm); slip s = (n_s − n) / n_s.
- **Generator load sharing:** droop = frequency fall from no-load to full-load (3–5%); isochronous with load-sharing line.
- **Motor starting current** DOL ≈ 6–8× full-load current.
- **Insulation resistance minimum:** ≥ 1 MΩ typical (class rules), > 10 MΩ for HV; polarisation index PI ≥ 2.
- **Specific electrical consumption:** ~ 5–10% of ship's fuel consumed by electrical (varies with ship; cruise 30–50%; reefer ships high).
