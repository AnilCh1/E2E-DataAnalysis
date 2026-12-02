"""Step 1 (refresh only): download daily rainfall from Open-Meteo and save the raw reply untouched.

The end date is "today minus 5 days", because the newest days of the archive are preliminary.
NOT tested end-to-end in the build workspace (no internet there) - run it once on your machine.
"""
import json
from datetime import date, timedelta
from pathlib import Path

import requests

end = date.today() - timedelta(days=5)
params = {
    "latitude": 17.385, "longitude": 78.4867,
    "start_date": "1990-01-01", "end_date": end.isoformat(),
    "daily": "precipitation_sum", "timezone": "Asia/Kolkata",
}
r = requests.get("https://archive-api.open-meteo.com/v1/archive", params=params, timeout=60)
r.raise_for_status()
data = r.json()
assert "daily" in data and len(data["daily"]["time"]) > 10000, "unexpected API reply"
Path("data/raw").mkdir(parents=True, exist_ok=True)
Path("data/raw/hyderabad_rain_raw.json").write_text(json.dumps(data), encoding="utf-8")
print("saved raw rainfall through", end)
