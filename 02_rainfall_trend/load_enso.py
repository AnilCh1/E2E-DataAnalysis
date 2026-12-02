"""Load the El Nino reference table into SQLite (table: dim_enso).

A 'dimension' table holds descriptive facts we join to the daily rainfall facts.
It is small and static, so we simply rebuild it on every run.
"""
import sqlite3

import pandas as pd

df = pd.read_csv("reference/enso_oni_jja.csv")

# Data-quality gates (same habit as the rainfall table)
assert df["year"].is_unique, "duplicate years in ENSO table"
assert df["year"].min() == 1990 and df["year"].max() == 2026, "ENSO table must cover 1990-2026"
assert len(df) == 37, "expected one row per year"
assert df[["jja_oni", "jas_oni"]].notna().all().all(), "missing ONI values"
assert df["jja_oni"].between(-3, 4).all(), "ONI value out of plausible range"

con = sqlite3.connect("data/rain.db")
con.execute("DROP TABLE IF EXISTS dim_enso")
con.execute("""
CREATE TABLE dim_enso (
    year    INTEGER PRIMARY KEY,
    jja_oni REAL,
    jas_oni REAL
)
""")
con.executemany("INSERT INTO dim_enso VALUES (?, ?, ?)", df[["year", "jja_oni", "jas_oni"]].values.tolist())
con.commit()
print("dim_enso rows:", con.execute("SELECT COUNT(*) FROM dim_enso").fetchone()[0])
con.close()
