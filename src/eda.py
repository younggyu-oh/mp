"""
Dataset quality analysis — findings used in docs/data_analysis.md.
Run: python src/eda.py
"""
import pandas as pd
from main import classify_imo, validate_mmsi, CSV


def section(title):
    print(f"\n{'='*60}\n  {title}\n{'='*60}")


def main():
    df = pd.read_csv(CSV)
    df["imo_status"] = df["imo"].apply(classify_imo)
    df["mmsi_valid"] = df["mmsi"].apply(validate_mmsi)
    valid = df[df["imo_status"] == "VALID"]

    section("1. BASIC SHAPE")
    print(f"  Rows: {len(df)}, Columns: {len(df.columns)}")

    section("2. IMO STATUS")
    print(df["imo_status"].value_counts().to_string())

    section("3. MMSI VALIDITY")
    print(df["mmsi_valid"].value_counts().to_string())

    section("4. MISSING VALUES (top 15)")
    null_pct = (df.isnull().sum() / len(df) * 100).sort_values(ascending=False)
    print(null_pct.head(15).apply(lambda x: f"{x:.1f}%").to_string())

    section("5. IMO → MMSI CONFLICTS")
    conflicts = valid.groupby("imo")["mmsi"].nunique()
    conflicts = conflicts[conflicts > 1]
    print(f"  IMOs with multiple MMSIs: {len(conflicts)}")
    if len(conflicts): print(conflicts.head(5).to_string())

    section("6. MMSI → IMO CONFLICTS")
    rev = valid.groupby("mmsi")["imo"].nunique()
    print(f"  MMSIs pointing to multiple IMOs: {len(rev[rev > 1])}")

    section("7. DUPLICATE ROWS (same IMO + name)")
    dups = df[df.duplicated(subset=["imo", "name"], keep=False) & (df["imo_status"] == "VALID")]
    print(f"  Exact duplicate (imo+name) rows: {len(dups)}")

    section("8. VESSEL TYPE DISTRIBUTION")
    print(df["vessel_type"].value_counts().head(10).to_string())

    section("9. FLAG DISTRIBUTION (top 10)")
    print(df["flag"].value_counts().head(10).to_string())

    section("10. BUILT YEAR RANGE")
    print(f"  Min: {df['builtYear'].min()}, Max: {df['builtYear'].max()}")
    print(f"  Missing: {df['builtYear'].isnull().sum()} ({df['builtYear'].isnull().mean()*100:.1f}%)")

    section("11. POSITION DATA QUALITY")
    has_pos = df["last_position_latitude"].notna() & df["last_position_longitude"].notna()
    zero_pos = (df["last_position_latitude"] == 0) & (df["last_position_longitude"] == 0)
    print(f"  Records with position: {has_pos.sum()} ({has_pos.mean()*100:.1f}%)")
    print(f"  Zero-coordinate (likely invalid): {zero_pos.sum()}")

    section("12. AIS CLASS DISTRIBUTION")
    print(df["aisClass"].value_counts().to_string())

    section("13. NAME CHANGES PER VALID IMO")
    multi_name = valid.groupby("imo")["name"].nunique()
    multi_name = multi_name[multi_name > 1]
    print(f"  Valid IMOs with multiple names: {len(multi_name)}")
    if len(multi_name):
        imo = multi_name.index[0]
        print(f"\n  Example IMO {imo}:")
        print(valid[valid["imo"] == imo][["imo", "mmsi", "name", "flag", "UpdateDate"]].to_string())


if __name__ == "__main__":
    main()
