# Dataset Analysis

## Table of Contents
1. [Data Source Classification](#1-data-source-classification)
2. [EDA Findings](#2-eda-findings)

---

## 1. Data Source Classification

### Assumption & Approach

This dataset was likely not built this way from the start. My assumption is that an analyst pulled data from multiple independent systems — a ship registry, an AIS feed, and an internal port matching service — and merged them into a single flat table for convenience.

That means each column has a different origin, update frequency, and ownership. Treating the whole table as one entity leads to confusion: some fields are permanent facts about a vessel, others change every voyage, and others are real-time sensor readings.

The goal of this section is to classify each column back to its original source, understand its lifecycle, and use that to propose a properly normalized data model — one that makes identity resolution, change tracking, and search significantly cleaner.

### 1.1 Static Ship Registry

**Data Ownership:**
- **IMO (International Maritime Organization):** Maintains GISIS (Global Integrated Shipping Information System). Publicly searchable but no bulk API — not suitable for automated ingestion.
- **Commercial providers (IHS Markit / Verisk, Lloyd's Register):** Offer paid APIs with structured vessel data. This is likely the source of registry columns in this dataset.
- **Flag state maritime authorities:** Each country maintains its own vessel register. Quality and accessibility vary widely.

**How data reaches our system:**

```
[IHS Markit / Lloyd's Register API]
        │
        │ Scheduled batch pull (daily or weekly)
        ▼
   Our ETL job (validate, deduplicate)
        │
        ▼
   vessel_registry table
```

No real-time stream exists. Updates are pull-based and periodic. If a vessel is re-flagged today, our registry table may not reflect it until the next scheduled sync.

**Auto-acquirable concern:** There is no single free, real-time central registry. Auto-acquisition is only realistic if you maintain a commercial subscription (IHS Markit, etc.). Without it, registry data must be manually sourced and periodically batch-synced — which means it will drift from ground truth over time.

| Column | Description | Granularity | Lifecycle | Auto-acquirable |
|--------|-------------|-------------|-----------|-----------------|
| `imo` | Permanent vessel ID | Per vessel | Never changes | Yes — public GISIS (search only, no bulk API) |
| `builtYear` / `launchYear` | Build & launch year | Per vessel | Never changes | Yes — commercial API |
| `shipBuilder` / `hullNumber` | Shipyard & hull ID | Per vessel | Never changes | Yes — commercial API |
| `grossTonnage` / `netTonnage` / `deadweight` | Registered tonnage | Per vessel | Rarely (major refit) | Yes — commercial API |
| `lengthOverall` / `beamMoulded` / `depth` / `airDraught` | Physical dimensions | Per vessel | Never changes | Yes — commercial API |
| `hullTypeCode` | Hull structure type (e.g. DH = double hull) | Per vessel | Never changes | Yes — commercial API |
| `tpcmi` | Tonnes per cm immersion — physical constant | Per vessel | Never changes | Yes — commercial API |
| `mainEngineCount` / `mainEngineDesigner` / `engineDesignation` | Engine specs | Per vessel | Rarely (engine swap) | Partial — inconsistently reported |
| `propulsionType` / `propellerCount` / `propellerType` | Propulsion specs | Per vessel | Rarely | Partial — inconsistently reported |
| `berthCount` | Passenger berths (passenger ships only) | Per vessel | Rarely | Partial |
| `deadYear` | Decommission year | Per vessel | Once (end of life) | Partial |

**Note:** ~60% of engine/propulsion columns are NULL in this dataset — a typical pattern when relying on voluntary registry reporting.

---

### 1.2 AIS Static Data

**Data Ownership:**
- **Vessel owner / operator:** Programs the transponder. They control when and whether name, MMSI, or callsign gets updated after a re-sale.
- **National maritime authorities & commercial AIS networks (MarineTraffic, VesselFinder, Spire, Orbcomm):** Aggregate and redistribute AIS signals.

**How AIS data reaches our system:**

The vessel broadcasts blindly over VHF radio. It doesn't know who receives it. The signal is captured by receivers and flows like this:

```
[Vessel VHF broadcast]
        │
        ├──► T-AIS shore stations (port authorities, coast guards)
        └──► S-AIS satellites (Spire, Orbcomm, ExactEarth)
                        │
               Commercial AIS aggregators
               (collect from thousands of receivers globally)
                        │
               Streaming API / WebSocket  ◄── we subscribe here
                        │
               Our Kafka topic → processing pipeline
```

From our system's perspective, this is a standard pub/sub subscription to the aggregator's stream.

**Design assumption:** We assume a subscription to a global AIS aggregator (e.g. Spire Maritime). This gives us near-global vessel coverage via S-AIS.

| Mode | Coverage | Update latency |
|------|----------|----------------|
| **T-AIS only** (own receivers) | Coastal / port areas only | Seconds when in range; days/weeks otherwise |
| **Global aggregator + S-AIS** (assumed) | Near-global | ~90 min max (satellite pass interval) |

**Implication for identity management:**
- With a global aggregator, AIS static changes (name, MMSI, flag) are detected within ~90 minutes anywhere in the world — not "when the vessel comes to port."
- The staleness risk is reduced to the satellite pass interval, not voyage duration.
- However, `staticData_updateTimestamp` still reflects *when we received the signal*, not *when the crew reprogrammed the transponder*. A transponder change with no immediately following AIS broadcast would still go undetected until the next message arrives.

✎ = manually entered into transponder by vessel owner/operator — no system-level validation

| Column | Description | Granularity | Lifecycle | Auto-acquirable |
|--------|-------------|-------------|-----------|-----------------|
| `imo` ✎ | IMO number as broadcast by vessel | Per vessel | Never changes (but can be mistyped) | Yes — via aggregator stream |
| `mmsi` ✎ | Radio communication ID | Per registration | Changes on re-sale / re-flagging | Yes — via aggregator stream |
| `name` ✎ | Vessel name as programmed in transponder | Per registration | Changes on re-sale | Yes — via aggregator stream |
| `callsign` ✎ | Radio callsign | Per registration | Changes on re-flagging | Yes — via aggregator stream |
| `aisClass` | A = commercial (mandatory), B = small/recreational | Per vessel | Rarely | Yes — via aggregator stream |
| `vessel_type` ✎ | ITU vessel type code | Per registration | Rarely | Yes — via aggregator stream |
| `flag` | Flag state — derivable from MMSI prefix (MID) | Per registration | Changes on re-flagging | Yes — derived from MMSI |
| `length` ✎ / `width` ✎ | Dimensions encoded in AIS message | Per vessel | Rarely | Yes — via aggregator stream |
| `draught` ✎ | Design/maximum draught as entered in transponder | Per vessel | Rarely | Yes — via aggregator stream |
| `staticData_updateTimestamp` | When this static block was last received | Per AIS message | Per reception | Yes — system timestamp |

> **Why INVALID IMOs exist:** `imo` here is broadcast from the transponder, not pulled from a verified registry. Crew can enter any number — there is no checksum validation at the transponder level. This explains the 6.6% invalid rate in the dataset.

**Key identity event:** When a vessel is sold, `name` + `flag` + `mmsi` + `callsign` often change together. This is not a conflict — it is a lifecycle transition. With a global aggregator subscription, we detect this within ~90 minutes of the vessel's next AIS broadcast.

---

### 1.3 AIS Dynamic Data (Real-time Position)

**Data Ownership:** Same as AIS Static — vessel broadcasts, aggregated by terrestrial/satellite AIS networks.

**Reception timing:** Same range constraint as AIS Static applies. In practice, position updates for vessels in port or coastal waters arrive within seconds via T-AIS. For open-ocean vessels, S-AIS is needed and gaps between satellite passes (~90 min) mean position may be stale.

This dataset contains only the **latest snapshot per vessel** — not a position history. To build a track, all received position messages must be stored append-only.

| Column | Description | Granularity | Lifecycle | Auto-acquirable |
|--------|-------------|-------------|-----------|-----------------|
| `last_position_latitude` / `longitude` | Coordinates | Per AIS message | Seconds (when in range) | Yes — via aggregator stream |
| `last_position_course` | COG — course over ground | Per AIS message | Seconds | Yes |
| `last_position_heading` | HDG — true heading | Per AIS message | Seconds | Yes |
| `last_position_speed` | SOG — speed over ground (knots) | Per AIS message | Seconds | Yes |
| `last_position_rot` | Rate of turn | Per AIS message | Seconds | Yes |
| `last_position_maneuver` | Maneuvering indicator | Per AIS message | Seconds | Yes |
| `last_position_accuracy` | GPS precision flag (0/1) | Per AIS message | Seconds | Yes |
| `last_position_updateTimestamp` | Timestamp of last received position | Per AIS message | Seconds | Yes |

---

### 1.4 AIS Voyage Data (Crew-entered per voyage)

**How data reaches our system:**

Voyage fields are part of the same AIS Type 5 message as static fields — they travel through the exact same aggregator pipeline. The difference is purely in who sets the content and when.

```
[Crew manually enters destination / ETA / draught into transponder]
        │
        │ (embedded in AIS Type 5 broadcast, same as static)
        ▼
   Same aggregator stream → our Kafka topic
        │
        ▼
   voyage fields extracted and stored separately
```

✎ = all fields in this section are manually entered by crew per voyage

| Column | Description | Granularity | Lifecycle | Auto-acquirable |
|--------|-------------|-------------|-----------|-----------------|
| `destination` ✎ | Intended destination port (free text) | Per voyage | Changes each voyage | No |
| `draught.1` ✎ | Current operational draught — reflects actual cargo load | Per voyage | Changes per cargo load | No |
| `eta` ✎ | Estimated time of arrival | Per voyage | Changes frequently | No |

**`draught` vs `draught.1`:** Critical distinction.
- `draught` = registered maximum (static, from registry)
- `draught.1` = current loaded draught (dynamic, from voyage message)

---

### 1.5 Port Enrichment (System-derived)

**How data reaches our system:**

Not an external source — entirely derived internally when a new or changed `destination` value is ingested.

```
[destination text arrives via AIS voyage stream]
        │
        │ Fuzzy match against UN/LOCODE port master table
        ▼
   matchedPort_* fields computed and stored
```

| Column | Description | Granularity | Lifecycle | Auto-acquirable |
|--------|-------------|-------------|-----------|-----------------|
| `matchedPort_name` | Normalized port name | Per voyage | Re-derived on destination change | Yes (rule-based matching) |
| `matchedPort_unlocode` | UN/LOCODE (e.g. SGSIN) | Per voyage | Re-derived | Yes |
| `matchedPort_latitude` / `longitude` | Port coordinates | Per voyage | Re-derived | Yes |

---

### Summary

| Source | Managed by | Update Frequency | Auto-acquirable | Caveat | Proposed Table |
|--------|-----------|-----------------|-----------------|--------|----------------|
| Static Registry | IMO / commercial providers | Never / rarely | **Paid API only** | No free bulk API exists | `vessel_registry` |
| AIS Static | Vessel owner (transponder) | Months / years | **When in range only** | Change may arrive days late | `vessel_identity` (SCD Type 2) |
| AIS Dynamic | Vessel owner (transponder) | Seconds | **When in range only** | Open-ocean gaps up to ~90 min (S-AIS) | `vessel_position` (time-series) |
| AIS Voyage | Crew (manual entry) | Per voyage | **No** | Free text, typos, often stale | `vessel_voyage` |
| Port Enrichment | Internal system | Per voyage | Yes (derived) | Quality depends on destination text | `port_dim` |

---

## 2. EDA Findings

*From `notebooks/eda.py` on 1,734 records.*

### 2.1 IMO Integrity

| Status | Count | % |
|--------|-------|---|
| VALID | 1,065 | 61.4% |
| PLACEHOLDER | 554 | 31.9% |
| INVALID (checksum fail) | 115 | 6.6% |

~38% of records have no reliable IMO anchor. Identity resolution for these must fall back to MMSI + name matching.

### 2.2 MMSI Validity

| Valid | Count | % |
|-------|-------|---|
| True | 1,719 | 99.1% |
| False | 15 | 0.9% |

MMSI quality is high — problems are concentrated in IMO, not MMSI.

### 2.3 Conflicts & Duplicates

| Issue | Count |
|-------|-------|
| Valid IMOs mapping to multiple MMSIs | **196** (18.4% of valid IMOs) |
| MMSIs mapping to multiple IMOs | 0 |
| Exact duplicate rows (same IMO + name) | **383** |
| Valid IMOs with multiple distinct names | **107** |

IMO→MMSI conflicts are common and expected (vessel re-sales). The absence of MMSI→IMO conflicts suggests MMSI assignment is disciplined.

Real name-change example:
```
IMO 1014008  MMSI 563269500  "JAL KALP"          flag: SG
IMO 1014008  MMSI 412202140  "YANGZI SANJING 68"  flag: CN
```
Same vessel, sold and re-flagged. Not a data error.

### 2.4 Missing Data (top fields)

| Column | Missing |
|--------|---------|
| `propellerType` | 100% |
| `deadYear` | 100% |
| `berthCount` | 99.5% |
| `airDraught` | 93.1% |
| `builtYear` | **57.8%** |
| Engine / propulsion cols | ~61% |

`builtYear` at 57.8% missing significantly limits age-based filtering. Engine/propulsion data is unreliable at scale.

### 2.5 Vessel Type Distribution (top 5)

| Type | Count |
|------|-------|
| General Cargo | 315 |
| Fishing Vessel | 191 |
| Tug | 133 |
| Dry Bulk | 128 |
| Container | 61 |

### 2.6 Flag Distribution (top 5)

| Flag | Count |
|------|-------|
| CN (China) | 316 |
| PA (Panama) | 115 |
| NL (Netherlands) | 64 |
| RU (Russia) | 61 |
| LR (Liberia) | 60 |

### 2.7 Position Quality

| Metric | Value |
|--------|-------|
| Records with valid lat/lon | 1,571 (90.6%) |
| Zero-coordinate entries | 1 |

Position data is the cleanest field in the dataset.

### 2.8 AIS Class

| Class | Count | Notes |
|-------|-------|-------|
| A | 1,451 | Commercial vessels (>300 GT international) — mandatory |
| B | 236 | Small / recreational — voluntary, lower transmission rate |
