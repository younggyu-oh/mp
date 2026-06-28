# Vessel Identification & AI Agent

A design-oriented case study for vessel identity resolution and AI-powered vessel search.

---

## Documents

### 1. [docs/data_analysis.md](docs/data_analysis.md) — Dataset Analysis

The given dataset is assumed to be a denormalized snapshot that an analyst assembled from multiple independent source systems. This document breaks it back down by data group — identifying the original source, ownership, update frequency, and lifecycle management approach for each.

### 2. [docs/design.md](docs/design.md) — System Design

High-level system design that addresses the case study requirements, informed by the data characteristics and domain knowledge from the analysis above. Covers ingestion architecture, processing layer, data warehouse design, vessel identity resolution, and the AI agent layer.

---

## Code

```
src/
├── main.py    ← validation, identity resolution, mock DB layer
├── agent.py   ← AI agent (Claude tool-use, 5 tools, session + caching)
└── eda.py     ← dataset quality analysis (findings used in data_analysis.md)

tests/
└── test_main.py  ← 32 tests covering main.py (no API key required)
```

## Quick Start

```bash
pip install pandas anthropic rapidfuzz pytest

cp ~/Documents/magicport/case_study_dataset_202509152039.csv data/

# Dataset analysis
python src/eda.py

# AI agent demo (requires ANTHROPIC_API_KEY)
export ANTHROPIC_API_KEY=...
python src/agent.py

# Tests
pytest tests/
```
