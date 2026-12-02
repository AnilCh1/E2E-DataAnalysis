"""load.py - STEP 4: store the clean table in a database.

What: UPSERT into SQLite - insert new hours, update existing ones.
Why: the pipeline will run every day on overlapping 30-day windows. An upsert makes
it IDEMPOTENT: run it ten times, get the same table, no duplicates. This is the
property every scheduled integration needs. We also log every run (pipeline_runs),
the same idea as an integration log in ServiceNow.
"""
import json
import sqlite3
from datetime import datetime, timezone

SCHEMA = """
CREATE TABLE IF NOT EXISTS fact_hourly (
    city TEXT, ts_local TEXT,
    pm10_ugm3 REAL, pm25_ugm3 REAL, no2_ugm3 REAL, o3_ugm3 REAL, us_aqi REAL,
    temp_c REAL, humidity_pct REAL, wind_kmh REAL, rain_mm REAL,
    is_imputed INTEGER, date TEXT, hour INTEGER, dow TEXT, is_weekend INTEGER,
    is_rainy INTEGER, pm25_category TEXT,
    PRIMARY KEY (city, ts_local));
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id INTEGER PRIMARY KEY AUTOINCREMENT, started_utc TEXT, source TEXT,
    rows_loaded INTEGER, status TEXT, quality_json TEXT);
"""


def upsert(df, db_path):
    db_path.parent.mkdir(parents=True, exist_ok=True)
    cols = list(df.columns)
    keys = ["city", "ts_local"]
    sql = (f"INSERT INTO fact_hourly ({','.join(cols)}) VALUES ({','.join('?' * len(cols))}) "
           f"ON CONFLICT({','.join(keys)}) DO UPDATE SET "
           + ",".join(f"{c}=excluded.{c}" for c in cols if c not in keys))
    rows = df.astype(object).where(df.notna(), None).values.tolist()
    with sqlite3.connect(db_path) as con:
        con.executescript(SCHEMA)
        con.executemany(sql, rows)
        total = con.execute("SELECT COUNT(*) FROM fact_hourly").fetchone()[0]
    return len(rows), total


def log_run(db_path, source, rows_loaded, status, quality):
    with sqlite3.connect(db_path) as con:
        con.executescript(SCHEMA)
        con.execute("INSERT INTO pipeline_runs(started_utc,source,rows_loaded,status,quality_json) VALUES (?,?,?,?,?)",
                    (datetime.now(timezone.utc).isoformat(timespec="seconds"), source, rows_loaded, status,
                     json.dumps(quality, default=str)))
