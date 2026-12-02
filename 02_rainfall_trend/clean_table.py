import json
from pathlib import Path

import pandas as pd

# 1. Read the raw file we saved (no API call needed)
raw = json.loads(Path("data/raw/hyderabad_rain_raw.json").read_text(encoding="utf-8"))
df = pd.DataFrame(raw["daily"])

# 2. Rename columns and fix types
df = df.rename(columns={"time": "date", "precipitation_sum": "rain_mm"})
df["date"] = pd.to_datetime(df["date"])

# 3. Add helper columns (like computed columns in SQL)
df["year"] = df["date"].dt.year
df["month"] = df["date"].dt.month
df["is_monsoon"] = df["month"].between(6, 9).astype(int)
df["is_rainy_day"] = (df["rain_mm"] >= 2.5).astype(int)

# 4. Quality checks: the script stops if any check fails
assert df["date"].is_unique, "duplicate dates found"
assert len(df) == (df["date"].max() - df["date"].min()).days + 1, "missing days in the calendar"
assert df["rain_mm"].notna().all(), "missing rainfall values"
assert (df["rain_mm"] >= 0).all(), "negative rainfall found"
assert df["rain_mm"].max() < 500, "unrealistic daily rainfall"
print("All checks passed")

# 5. Look at the result
print(df.head())
print(df.dtypes)
print(df.sort_values("rain_mm", ascending=False).head(5))