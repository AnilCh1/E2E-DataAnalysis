import json
import sqlite3
from pathlib import Path

from transform import clean_rain

# 1. Read the raw file and clean it
raw = json.loads(Path("data/raw/hyderabad_rain_raw.json").read_text(encoding="utf-8"))
df = clean_rain(raw)
df["date"] = df["date"].dt.strftime("%Y-%m-%d")  # SQLite keeps dates as text

# 2. Create the table
con = sqlite3.connect("data/rain.db")
con.execute("""
CREATE TABLE IF NOT EXISTS fact_rain_daily (
    date         TEXT PRIMARY KEY,
    rain_mm      REAL,
    year         INTEGER,
    month        INTEGER,
    is_monsoon   INTEGER,
    is_rainy_day INTEGER
)
""")

# 3. Insert new days, update days that already exist (an "upsert")
rows = df[["date", "rain_mm", "year", "month", "is_monsoon", "is_rainy_day"]].values.tolist()
con.executemany("""
INSERT INTO fact_rain_daily (date, rain_mm, year, month, is_monsoon, is_rainy_day)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(date) DO UPDATE SET
    rain_mm      = excluded.rain_mm,
    year         = excluded.year,
    month        = excluded.month,
    is_monsoon   = excluded.is_monsoon,
    is_rainy_day = excluded.is_rainy_day
""", rows)
con.commit()

# 4. Check what is in the table
print(con.execute("SELECT COUNT(*), MIN(date), MAX(date) FROM fact_rain_daily").fetchone())
con.close()