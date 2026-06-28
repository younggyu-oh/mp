# Design Document

> For data source classification, column lifecycle, and EDA findings — see [data_analysis.md](data_analysis.md).

---

## 1. High Level System Architecture

```
┌─────────────────────────────┐         ┌─────────────────────────────┐
│  AIS Aggregator (Spire etc.)│         │  IHS Markit / Lloyd's       │
└──────────────┬──────────────┘         └──────────────┬──────────────┘
               │ Streaming API                         │ PULL (REST API)
               │ (gRPC / WebSocket / REST etc.)        │ our job triggers on schedule
               ▼                                       ▼
┌──────────────────────────┐         ┌──────────────────────────┐
│  AIS Ingest Service      │         │  Registry ETL Job        │
│  - opens connection      │         │  - calls API             │
│  - handles reconnect     │         │  - deduplicates          │
│  - writes to Kafka       │         │  - writes to S3          │
└──────────────┬───────────┘         └──────────────┬───────────┘
               │                                    │
               ▼                                    ▼
        Kafka: ais-raw                       S3: registry-raw
               │                                    │
               ▼                                    ▼
┌──────────────────────────┐         ┌──────────────────────────┐
│  Flink / Spark Streaming │         │  Spark Batch / Airflow   │
│  1. Validate IMO/MMSI    │         │  1. Validate IMO/MMSI    │
│  2. Classify record      │         │  2. Classify record      │
│  3. Identity resolution  │         │  3. Identity resolution  │
│  4. SCD Type 2 update    │         │  4. SCD Type 2 update    │
└──────────────┬───────────┘         └──────────────┬───────────┘
               │                                    │
               └────────────────┬───────────────────┘
                                │
                                ▼
          ┌─────────────────────────────────────────────┐
          │  DW  (PostgreSQL / BigQuery / Delta Lake)    │
          │                                             │
          │  dim_vessel_registry_df                     │
          │  dim_vessel_identity_scd2_di                │
          │  dim_port_df                                │
          │  fact_vessel_voyage_hi                      │
          │  fact_vessel_position_hi  ──────────────────┼──► ClickHouse
          └─────────────────────────────────────────────┘    (optional, if position
                                │                             query latency degrades)
                                ▼
          ┌─────────────────────────────────────────────┐
          │  AI Agent  (Claude + Tool Use)               │
          │  Session history  │  Prompt cache            │
          └─────────────────────────────────────────────┘
```

---

### 1.1 Data Sources

| Source | Ingest mechanism | Frequency | Data |
|--------|-----------------|-----------|------|
| AIS stream (Spire / Orbcomm) | Streaming API → Kafka | Real-time | **Static:** imo✎ mmsi✎ name✎ callsign✎ vessel_type✎ flag length✎ width✎ draught✎<br>**Dynamic:** lat lon speed course heading rot maneuver<br>**Voyage:** destination✎ eta✎ draught.1✎ |
| Static registry (IHS Markit) | Batch pull via REST API | Daily / weekly | imo builtYear launchYear shipBuilder hullNumber grossTonnage netTonnage deadweight lengthOverall beamMoulded depth airDraught hullTypeCode tpcmi engine/propulsion specs |
| Port master (UN/LOCODE) | Static file, periodic update | Monthly | port name unlocode lat lon |

Data flow details for each source: see [data_analysis.md §1](data_analysis.md).

---

### 1.2 Processing Layer

**Real-time pipeline — Flink / Spark Streaming**
Consumes from `Kafka: ais-raw`. Processes AIS Static, Dynamic, Voyage messages as they arrive.

| Step | What happens |
|------|-------------|
| Validate | IMO checksum, MMSI format, classify as VALID / PLACEHOLDER / INVALID |
| Identity resolution | Match incoming record to existing vessel (see Section 2) |
| Conflict detection | Flag anomalies, route to human review queue |
| SCD Type 2 update | Diff against `dim_vessel_identity_scd2_di` current state; write history row if changed |
| Position append | Write to `fact_vessel_position_hi` (append-only, no overwrite) |

**Batch pipeline — Spark Batch / Airflow**
Reads from `S3: registry-raw`. Runs on schedule (daily/weekly) after Registry ETL Job completes.

| Step | What happens |
|------|-------------|
| Validate | IMO checksum, deduplicate across registry snapshots |
| Enrich | Join with existing `dim_vessel_identity_scd2_di` to detect registry-level changes |
| SCD Type 2 update | Same pattern as real-time — new history row if attribute changed |
| Backfill | Fill gaps in AIS-sourced records (e.g. missing `builtYear`, `grossTonnage`) |

**Tool choices**

| Component | Small scale | Large scale | Note |
|-----------|------------|-------------|------|
| Stream processing | Python consumer (asyncio) writing directly to DB | Flink / Spark Streaming | Flink preferred for low latency; Spark Streaming if already on Spark ecosystem |
| API batch collection | Python script + cron / Airflow | Airflow + Spark | Spark unnecessary for registry API — typical response is thousands of records, not millions |
| Batch transform | Python + pandas, Airflow DAG | Spark on cluster | Spark pays off when processing full AIS history or large registry snapshots |
| Orchestration | Cron / simple scheduler | Airflow | Mature ecosystem, large community; standard for production batch pipelines |
| Message queue | — (skip, write directly to DB) | Kafka | Kafka adds replay + decoupling; overkill if ingest volume is low |

---

### 1.3 Storage

Two storage concerns: structured vessel data (DW) and position history (time-series). Table schema and DW design are covered in Section 2.

**DW**

| Scale | Choice | Note |
|-------|--------|------|
| Small | PostgreSQL | Handles SCD2, JSONB, relational joins well up to tens of millions of rows |
| Large — GCP | BigQuery | Serverless, columnar, pay-per-query; no cluster to manage |
| Large — AWS | Redshift | Managed columnar DW; tight integration with S3 and Glue |
| Large — Databricks | Delta Lake | Open format (Parquet + transaction log); ACID, works natively with Spark |

**Position data**

Start in the DW (TIMESTAMP-based partitioning) alongside other vessel tables — simpler to operate and sufficient for most query patterns. If query latency degrades at scale, move to a dedicated store at that point. Recommended: **ClickHouse** — columnar, extremely fast for time-range aggregations, widely used in maritime/IoT analytics.

Key use cases:

| Use case | Description |
|----------|-------------|
| Voyage reconstruction | Replay a vessel's full track between two ports |
| Port call detection | Detect entry/exit of a geofence around a port |
| AIS dark detection | Gaps in signal may indicate transponder turned off |
| ETA prediction | Estimate arrival from current speed and remaining distance |

---

### 1.4 AI Agent

The LLM acts as a query translator — not a knowledge base. It converts natural language into structured tool calls against real data, then formats the result for the user.

Current reasoning flow is simple enough (single-turn tool call → format result) that **LangChain is not needed**. If complexity grows — multi-step chains, sub-agents, RAG over external documents — LangChain adoption should be reconsidered.

**Interaction flow**

```
User: "Panama-flagged crude tankers built after 2005"
    │
    ▼
LLM → call get_schema() to understand available tables/dimensions/metrics
    │
    ▼
LLM → call search_vessels(flag="PA", vessel_type="Crude Tanker", built_year_min=2005)
    │
    ▼
Tool queries DW → returns real rows
    │
    ▼
LLM formats response, citing UpdateDate for freshness

User: "What about their current positions?"
    │
    ▼
LLM uses session history (already has IMO list) → call get_position(imos=[...])
```

**Tools**

| Tool | Description | Key parameters |
|------|-------------|----------------|
| `get_schema` | Returns available tables, dimensions, and metrics the LLM can query against | — |
| `search_vessels` | Filter vessels with structured parameters | `flag`, `vessel_type`, `built_year_min/max`, `name` (fuzzy), `imo`, `min_deadweight` |
| `get_vessel` | Full profile for one vessel (registry + current identity) | `imo` |
| `get_vessel_history` | SCD2 change log — name / flag / mmsi changes over time | `imo` |
| `get_position` | Latest or historical positions | `imo`, `time_from`, `time_to` |

`get_schema` is called first when the user asks something the LLM needs to map to a table or field. It prevents the LLM from guessing at column names.

**What the LLM can filter on**

| Category | Fields |
|----------|--------|
| Dimensions | `vessel_type`, `flag`, `aisClass`, `hullTypeCode` |
| Metrics | `builtYear`, `grossTonnage`, `deadweight`, `lengthOverall`, `draught` |
| Voyage (✎ crew-entered) | `destination`, `eta`, `draught.1` |
| Location | `matchedPort_unlocode`, `last_position_latitude/longitude` |

**Manually managed fields — reliability caveat**

The following fields are human-entered with no system-level validation. The LLM should surface this when relevant (e.g., "destination is crew-entered and may be stale"):

| Field | Entered by | Risk |
|-------|-----------|------|
| `imo` ✎ | Vessel operator (transponder) | Typos → INVALID checksum |
| `mmsi` ✎ | Vessel operator (transponder) | May not update immediately on re-sale |
| `name` ✎ | Vessel operator (transponder) | Stale after re-sale |
| `callsign` ✎ | Vessel operator (transponder) | Stale after re-flagging |
| `vessel_type` ✎ | Vessel operator (transponder) | Occasionally misclassified |
| `destination` ✎ | Crew (per voyage) | Free text, typos, often stale |
| `draught.1` ✎ | Crew (per voyage) | May not reflect actual current load |
| `eta` ✎ | Crew (per voyage) | Frequently outdated |

**Anti-hallucination**

```python
system = """You are a vessel data assistant.
- Never state vessel facts not returned by a tool.
- If a tool returns no results, say 'No matching vessels found.'
- Always cite UpdateDate so the user knows data freshness.
- For manually-entered fields (destination, name, mmsi), note they may be stale."""
```

Force tool use before any vessel-fact answer: `tool_choice={"type": "any"}`.

**Caching**

Tool results are cached by input hash to avoid redundant DB hits. Session history is kept per session for multi-turn context. System prompt and tool definitions use Anthropic prompt caching to reduce token cost on repeated calls.

---

## 2. DW Design

### 2.1 Layers

```
ODS (staging_)  →  DW (fact_ / dim_)  →  DM (mart_)

Raw landing        Cleansed, modeled      Aggregated, query-ready
No transforms      SCD2, identity         For AI agent / BI tools
```

### 2.2 Naming Convention

```
{prefix}_{entity}[_scd2]_{frequency}{load_type}

prefix      staging_ / fact_ / dim_ / mart_
frequency   d = daily   h = hourly
load_type   f = full overwrite   i = incremental
scd2        added before suffix when dimension uses SCD Type 2
```

### 2.3 Tables

**ODS — raw landing, no business logic**

| Table | Description |
|-------|-------------|
| `staging_vessel_registry_df` | Raw registry snapshot from IHS Markit |
| `staging_vessel_identity_hi` | Raw AIS static messages |
| `staging_vessel_position_hi` | Raw AIS position messages |
| `staging_vessel_voyage_hi` | Raw AIS voyage messages |
| `staging_port_df` | Raw port master (UN/LOCODE file) |

**DW — cleansed, validated, modeled**

| Table | Description |
|-------|-------------|
| `dim_vessel_registry_df` | Immutable physical facts (dimensions, build info, engine specs) |
| `dim_vessel_identity_scd2_di` | Mutable identity (name, flag, mmsi) — SCD Type 2 |
| `dim_port_df` | Port master (UN/LOCODE, coordinates) |
| `fact_vessel_voyage_hi` | Per-voyage data (destination✎, ETA✎, current draught✎) |
| `fact_vessel_position_hi` | Position events — append-only (lat, lon, speed, course, heading) |

**DM** — not pre-built. If query performance becomes a bottleneck, pre-aggregated mart tables (`mart_`) will be added at that point.

---

## 3. Vessel Identification

### 3.1 IMO as Primary Key

IMO is the canonical vessel identifier — permanent, globally unique. But in practice:
- **~38% of records have no reliable IMO** (placeholder or checksum failure) — see EDA findings
- For these, fall back to MMSI + name matching
- MMSI changes are expected (re-sale, re-flagging). `vessel_type` changes are not — use type mismatch as a conflict signal

### 3.2 Same-vessel Matching

1. **Valid IMO match** → same vessel, no ambiguity
2. **No valid IMO** → score on name similarity + vessel_type + builtYear + dimensions. High score = probable match, route to human review

Rule-based first. ML entity resolution (e.g. Splink) is worth considering once a labeled match/non-match set exists.

### 3.3 Change Tracking

`dim_vessel_identity_scd2_di` uses SCD Type 2 — each attribute change (name, flag, mmsi) gets a new row with `valid_from` / `valid_to`. Current state = `valid_to IS NULL`.

### 3.4 Ground Truth

No single free authoritative registry exists. Realistic goal: maintain a confidence tier (verified / inferred / uncertain) per vessel and surface it to users rather than claiming 100% accuracy.

### 3.5 Evaluation

| What | Metric | How |
|------|--------|-----|
| Identity resolution | Precision / Recall | Hand-label ~200 record pairs (match / no-match); compare to `confidence_score` output |
| Conflict detection | Precision | Manually audit a sample of records flagged CONFLICT or INVALID in `dim_vessel_identity_scd2_di` |
| Vessel search | MRR (Mean Reciprocal Rank) | Run 50 known-answer queries through `search_vessels`; check where the correct vessel ranks |
| AI grounding | Grounding rate | Log `stop_reason == "tool_use"` — every vessel-fact answer must be preceded by a tool call |
| Hallucination | Hallucination rate | Sample 100 agent sessions; check if any stated fact is absent from the tool result |

**Most important:** Grounding rate. `tool_choice: any` enforces this structurally, so the metric doubles as a system health check — if it drops below 100%, something in the agent loop broke.
