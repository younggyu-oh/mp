"""
Tests for src/main.py — validation, identity resolution, DB layer.
agent.py (VesselAgent) is excluded — requires a live ANTHROPIC_API_KEY.
"""
import sys
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
from main import (
    validate_imo, validate_mmsi, classify_imo,
    confidence_score,
    DW_SCHEMA,
    db_search_vessels, db_get_vessel, db_get_vessel_history, db_get_position,
)


# ── IMO validation ─────────────────────────────────────────────────────────────

class TestValidateImo:
    def test_valid(self):
        # 9×7+5×6+2×5+8×4+5×3+7×2 = 164 → 164%10 = 4 ✓
        assert validate_imo(9528574) is True

    def test_valid_second(self):
        # 9×7+2×6+9×5+7×4+3×3+5×2 = 167 → 167%10 = 7 ✓
        assert validate_imo(9297357) is True

    def test_invalid_checksum(self):
        assert validate_imo(9528570) is False

    def test_wrong_length(self):
        assert validate_imo(123) is False

    def test_all_zeros(self):
        # 0000000 passes checksum (0%10==0), but caught as PLACEHOLDER by classify_imo
        assert validate_imo(0) is True
        assert classify_imo(0) == "PLACEHOLDER"


# ── MMSI validation ────────────────────────────────────────────────────────────

class TestValidateMmsi:
    def test_valid(self):
        assert validate_mmsi(636013854) is True

    def test_too_short(self):
        assert validate_mmsi(12345678) is False

    def test_too_long(self):
        assert validate_mmsi(1234567890) is False

    def test_nan(self):
        assert validate_mmsi(float("nan")) is False


# ── IMO classification ─────────────────────────────────────────────────────────

class TestClassifyImo:
    def test_valid(self):
        assert classify_imo(9528574) == "VALID"

    def test_placeholder(self):
        assert classify_imo(1000000) == "PLACEHOLDER"

    def test_invalid_checksum(self):
        assert classify_imo(9528570) == "INVALID"

    def test_non_numeric(self):
        assert classify_imo("abc") == "INVALID"

    def test_none(self):
        assert classify_imo(None) == "INVALID"


# ── Confidence scoring ─────────────────────────────────────────────────────────

class TestConfidenceScore:
    def test_identical_vessels(self):
        v = {"name": "HAMMURABI", "vessel_type": "Crude Tanker", "builtYear": 2006, "length": 250.0}
        assert confidence_score(v, v) >= 0.8

    def test_unrelated_vessels(self):
        a = {"name": "ALPHA", "vessel_type": "Tug",       "builtYear": 2000, "length": 30.0}
        b = {"name": "ZETA",  "vessel_type": "Container", "builtYear": 2020, "length": 400.0}
        assert confidence_score(a, b) < 0.4

    def test_missing_fields_no_crash(self):
        assert 0.0 <= confidence_score({}, {}) <= 1.0


# ── DB — search_vessels ────────────────────────────────────────────────────────

class TestDbSearchVessels:
    def test_flag_filter(self):
        results = db_search_vessels(flag="PA")
        assert all(r["flag"] == "PA" for r in results)

    def test_vessel_type_partial_match(self):
        results = db_search_vessels(vessel_type="Crude")
        assert all("Crude" in r["vessel_type"] for r in results)

    def test_built_year_range(self):
        results = db_search_vessels(built_year_min=2010, built_year_max=2015)
        assert all(2010 <= r["builtYear"] <= 2015 for r in results)

    def test_no_match_returns_empty(self):
        assert db_search_vessels(flag="ZZ") == []

    def test_returns_at_most_10(self):
        assert len(db_search_vessels()) <= 10

    def test_expected_columns(self):
        results = db_search_vessels(flag="PA")
        if results:
            assert "imo" in results[0] and "UpdateDate" in results[0]


# ── DB — get_vessel ────────────────────────────────────────────────────────────

class TestDbGetVessel:
    def test_known_imo(self):
        result = db_get_vessel(9528574)
        assert result is not None and result["imo"] == 9528574

    def test_unknown_imo_returns_none(self):
        assert db_get_vessel(9999999) is None


# ── DB — get_vessel_history ────────────────────────────────────────────────────

class TestDbGetVesselHistory:
    def test_returns_list(self):
        assert isinstance(db_get_vessel_history(9528574), list)

    def test_unknown_imo_returns_no_changes_note(self):
        assert db_get_vessel_history(9999999) == [{"note": "No attribute changes found"}]

    def test_history_entry_structure(self):
        for entry in db_get_vessel_history(1014008):
            assert "timestamp" in entry or "note" in entry


# ── DB — get_position ──────────────────────────────────────────────────────────

class TestDbGetPosition:
    def test_known_imo_returns_position(self):
        result = db_get_position(9528574)
        assert len(result) > 0 and "last_position_latitude" in result[0]

    def test_unknown_imo_returns_empty(self):
        assert db_get_position(9999999) == []


# ── DW Schema ──────────────────────────────────────────────────────────────────

class TestDwSchema:
    def test_expected_tables(self):
        assert "dim_vessel_identity_scd2_di" in DW_SCHEMA
        assert "fact_vessel_position_hi" in DW_SCHEMA

    def test_each_table_has_required_keys(self):
        for meta in DW_SCHEMA.values():
            assert "description" in meta and "dimensions" in meta and "metrics" in meta
