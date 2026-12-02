"""config.py - the ONE place for every setting.

Why: pipelines break when URLs, thresholds and column names are scattered through
the code. A BA writes these down as requirements; a developer keeps them here.
Change the city or the thresholds here and the whole pipeline follows.
"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent
RAW_DIR = ROOT / "data" / "raw"      # untouched API responses (the "bronze" layer)
DB_DIR = Path(os.environ.get("PIPELINE_DB_DIR", ROOT / "data"))   # cleaned tables (SQLite); env override for odd filesystems
OUT_DIR = ROOT / "output"            # dashboard + KPI files
LOG_DIR = ROOT / "logs"

CITY = {"name": "Hyderabad", "lat": 17.385, "lon": 78.4867, "tz": "Asia/Kolkata"}
PAST_DAYS = 30                       # Open-Meteo allows up to 92

AQ_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
WX_URL = "https://api.open-meteo.com/v1/forecast"
AQ_VARS = ["pm10", "pm2_5", "nitrogen_dioxide", "ozone", "us_aqi"]
WX_VARS = ["temperature_2m", "relative_humidity_2m", "wind_speed_10m", "precipitation"]

# Source name -> our standard name (with unit in the name, so nobody has to guess).
RENAME = {
    "pm2_5": "pm25_ugm3", "pm10": "pm10_ugm3", "nitrogen_dioxide": "no2_ugm3",
    "ozone": "o3_ugm3", "us_aqi": "us_aqi", "temperature_2m": "temp_c",
    "relative_humidity_2m": "humidity_pct", "wind_speed_10m": "wind_kmh",
    "precipitation": "rain_mm",
}
# Physically plausible limits. Anything outside is a sensor/feed error, not "real".
RANGES = {
    "pm25_ugm3": (0, 1000), "pm10_ugm3": (0, 1500), "no2_ugm3": (0, 1000),
    "o3_ugm3": (0, 1000), "us_aqi": (0, 500), "temp_c": (-10, 55),
    "humidity_pct": (0, 100), "wind_kmh": (0, 200), "rain_mm": (0, 300),
}
CONTINUOUS = ["pm25_ugm3", "pm10_ugm3", "no2_ugm3", "o3_ugm3", "us_aqi",
              "temp_c", "humidity_pct", "wind_kmh"]   # safe to interpolate (rain is not)
MAX_GAP_HOURS = 3                    # only fill short gaps; longer ones stay missing

# India CPCB PM2.5 bands (ug/m3). CPCB defines them on 24h averages; applying them
# to hourly values is an approximation - noted on the dashboard.
PM25_BINS = [-float("inf"), 30, 60, 90, 120, 250, float("inf")]
PM25_LABELS = ["Good", "Satisfactory", "Moderate", "Poor", "Very poor", "Severe"]
WHO_24H = 15                         # WHO 2021 guideline, 24h mean
NAAQS_24H = 60                       # India NAAQS 24h limit
