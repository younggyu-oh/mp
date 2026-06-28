"""
Core logic: IMO/MMSI validation, identity resolution, mock DB layer.
Design: docs/design.md
"""
from pathlib import Path
import pandas as pd

CSV = Path(__file__).parent.parent / "data" / "case_study_dataset_202509152039.csv"


# ── Validation ─────────────────────────────────────────────────────────────────
# Classify each IMO before it enters the DW. Invalid/placeholder fall back to
# MMSI + name matching (see confidence_score below).

PLACEHOLDER_IMOS = {0, 1000000, 3395388, 2097152, 4194336, 8000000}

def validate_imo(imo: int) -> bool:
    """IMO checksum: weighted sum of first 6 digits mod 10 must equal 7th digit."""
    s = str(imo).zfill(7)
    if len(s) != 7 or not s.isdigit():
        return False
    return sum(int(s[i]) * (7 - i) for i in range(6)) % 10 == int(s[6])

def validate_mmsi(mmsi) -> bool:
    s = str(int(mmsi)) if pd.notna(mmsi) else ""
    return len(s) == 9 and s.isdigit()

def classify_imo(imo) -> str:
    try:
        imo = int(imo)
    except (ValueError, TypeError):
        return "INVALID"
    if imo in PLACEHOLDER_IMOS:
        return "PLACEHOLDER"
    return "VALID" if validate_imo(imo) else "INVALID"


# ── Identity resolution ────────────────────────────────────────────────────────
# When two records share no valid IMO, score similarity on name/type/size.
# >= 0.8 → probable match, route to human review.

def confidence_score(a: dict, b: dict) -> float:
    try:
        from rapidfuzz import fuzz
        name_score = fuzz.ratio(a.get("name", ""), b.get("name", ""))
    except ImportError:
        name_score = 0

    score = 0.0
    if name_score > 85:                                               score += 0.5
    if a.get("vessel_type") == b.get("vessel_type"):                 score += 0.2
    try:
        if abs(int(a["builtYear"]) - int(b["builtYear"])) <= 1:      score += 0.2
    except (KeyError, ValueError, TypeError):
        pass
    try:
        ratio = abs(float(a["length"]) - float(b["length"])) / float(a["length"])
        if ratio <= 0.05:                                             score += 0.1
    except (KeyError, ValueError, TypeError, ZeroDivisionError):
        pass
    return score


# ── Mock DB layer ──────────────────────────────────────────────────────────────
# In production: replace each function with real SQL against the DW tables
# defined in docs/design.md §2.3.

DW_SCHEMA = {
    "dim_vessel_registry_df": {
        "description": "Immutable physical facts from IHS Markit / Lloyd's",
        "dimensions": ["imo", "shipBuilder", "hullTypeCode", "propulsionType", "aisClass"],
        "metrics":    ["builtYear", "grossTonnage", "netTonnage", "deadweight",
                       "lengthOverall", "beamMoulded", "depth", "tpcmi"],
    },
    "dim_vessel_identity_scd2_di": {
        "description": "Mutable identity (name, flag, mmsi) — SCD Type 2, current = valid_to IS NULL",
        "dimensions": ["imo", "mmsi", "name", "flag", "callsign", "vessel_type"],
        "metrics":    ["valid_from", "valid_to"],
    },
    "fact_vessel_voyage_hi": {
        "description": "Per-voyage data — all fields are crew-entered (may be stale)",
        "dimensions": ["imo", "destination", "matchedPort_unlocode"],
        "metrics":    ["draught_operational", "eta"],
        "note":       "destination, draught_operational, eta are manually entered (✎)",
    },
    "fact_vessel_position_hi": {
        "description": "Position events — append-only, partitioned by timestamp",
        "dimensions": ["imo", "aisClass"],
        "metrics":    ["latitude", "longitude", "speed", "course", "heading", "rot", "timestamp"],
    },
    "dim_port_df": {
        "description": "Port master from UN/LOCODE",
        "dimensions": ["unlocode", "name", "country"],
        "metrics":    ["latitude", "longitude"],
    },
}


def _load() -> pd.DataFrame:
    df = pd.read_csv(CSV)
    df["imo_status"] = df["imo"].apply(classify_imo)
    return df


def db_search_vessels(flag=None, vessel_type=None, built_year_min=None,
                      built_year_max=None, imo=None, name=None,
                      min_deadweight=None) -> list[dict]:
    # dim_vessel_identity_scd2_di JOIN dim_vessel_registry_df
    df = _load()
    if flag:           df = df[df["flag"] == flag]
    if vessel_type:    df = df[df["vessel_type"].str.contains(vessel_type, na=False, case=False)]
    if built_year_min: df = df[df["builtYear"] >= built_year_min]
    if built_year_max: df = df[df["builtYear"] <= built_year_max]
    if imo:            df = df[df["imo"] == imo]
    if name:           df = df[df["name"].str.contains(name, case=False, na=False)]
    if min_deadweight: df = df[df["deadweight"] >= min_deadweight]
    cols = ["imo", "mmsi", "name", "vessel_type", "flag", "builtYear", "deadweight", "UpdateDate"]
    return df[cols].head(10).to_dict(orient="records")


def db_get_vessel(imo: int) -> dict | None:
    # dim_vessel_registry_df + dim_vessel_identity_scd2_di WHERE imo = ?
    df = _load()
    row = df[df["imo"] == imo].head(1)
    return row.to_dict(orient="records")[0] if not row.empty else None


def db_get_vessel_history(imo: int) -> list[dict]:
    # dim_vessel_identity_scd2_di WHERE imo = ? ORDER BY valid_from
    df = _load()
    rows = df[df["imo"] == imo].sort_values("UpdateDate")
    history, prev = [], {}
    for _, r in rows.iterrows():
        changes = {
            col: {"from": prev.get(col), "to": r[col]}
            for col in ["name", "flag", "mmsi"]
            if prev.get(col) != r[col] and pd.notna(r[col])
        }
        if changes:
            history.append({"timestamp": r["UpdateDate"], "changes": changes})
        prev = r.to_dict()
    return history or [{"note": "No attribute changes found"}]


def db_get_position(imo: int, time_from: str = None, time_to: str = None) -> list[dict]:
    # fact_vessel_position_hi WHERE imo = ? [AND timestamp BETWEEN ? AND ?]
    df = _load()
    row = df[df["imo"] == imo].head(1)
    if row.empty:
        return []
    cols = ["imo", "last_position_latitude", "last_position_longitude",
            "last_position_speed", "last_position_course", "last_position_updateTimestamp"]
    return row[[c for c in cols if c in df.columns]].to_dict(orient="records")
