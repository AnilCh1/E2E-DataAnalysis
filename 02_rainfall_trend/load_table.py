import json
from pathlib import Path

import pandas as pd
import requests

# 1. Call the API (same as step 1)
url = "https://archive-api.open-meteo.com/v1/archive"
params = {
    "latitude": 17.385,
    "longitude": 78.4867,
    "start_date": "1990-01-01",
    "end_date": "2026-12-01",
    "daily": "precipitation_sum",
    "timezone": "Asia/Kolkata",
}
response = requests.get(url, params=params, timeout=60)
response.raise_for_status()
data = response.json()

# 2. Save the raw reply untouched
raw_dir = Path("data/raw")
raw_dir.mkdir(parents=True, exist_ok=True)
(raw_dir / "hyderabad_rain_raw.json").write_text(json.dumps(data), encoding="utf-8")

# 3. Lists -> table
df = pd.DataFrame(data["daily"])
print(df.head())
print(df.shape)
print(df.dtypes)
print(df.isna().sum())
print(df.tail(8))