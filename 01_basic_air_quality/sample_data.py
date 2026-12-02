"""sample_data.py - OFFLINE stand-in for the API.

It returns dictionaries with exactly the same shape as Open-Meteo's JSON, and it
is deliberately DIRTY (nulls, a -999 sentinel, a duplicate hour) so you can watch
the cleaning step work. The numbers are SYNTHETIC: never draw real conclusions
from sample mode. Real findings come only from --source live.
"""
import numpy as np
import pandas as pd

FMT = "%Y-%m-%dT%H:%M"


def _aqi_from_pm25(pm):
    return np.interp(pm, [0, 9, 35.4, 55.4, 125.4, 225.4, 325.4], [0, 50, 100, 150, 200, 300, 500]).round()


def make_sample(past_days=30, seed=42):
    rng = np.random.default_rng(seed)
    today = pd.Timestamp.now(tz="Asia/Kolkata").normalize().tz_localize(None)
    times = pd.date_range(today - pd.Timedelta(days=past_days), today + pd.Timedelta(hours=23), freq="h")
    n, hour = len(times), times.hour.values
    wind = np.clip(8 + 5 * np.sin((hour - 14) / 24 * 2 * np.pi) + rng.normal(0, 3, n), 0.5, None)
    temp = 26 + 6 * np.sin((hour - 9) / 24 * 2 * np.pi) + rng.normal(0, 1, n)
    hum = np.clip(65 - 20 * np.sin((hour - 9) / 24 * 2 * np.pi) + rng.normal(0, 5, n), 10, 100)
    rain = np.where(rng.random(n) < 0.04, rng.exponential(2, n), 0.0)
    rush = 25 * np.exp(-((hour - 8.5) / 2.2) ** 2) + 30 * np.exp(-((hour - 22) / 2.5) ** 2)
    pm25 = np.clip(40 + rush - 1.6 * wind - 6 * (rain > 0) + rng.normal(0, 5, n), 3, None)
    pm10 = pm25 * 1.8 + rng.normal(0, 6, n)
    no2 = np.clip(15 + 0.5 * rush + rng.normal(0, 3, n), 1, None)
    o3 = np.clip(40 + 25 * np.sin((hour - 9) / 24 * 2 * np.pi) + rng.normal(0, 5, n), 1, None)

    aq = {"time": [t.strftime(FMT) for t in times], "pm10": pm10.round(1).tolist(),
          "pm2_5": pm25.round(1).tolist(), "nitrogen_dioxide": no2.round(1).tolist(),
          "ozone": o3.round(1).tolist(), "us_aqi": _aqi_from_pm25(pm25).tolist()}
    wx = {"time": list(aq["time"]), "temperature_2m": temp.round(1).tolist(),
          "relative_humidity_2m": hum.round().tolist(), "wind_speed_10m": wind.round(1).tolist(),
          "precipitation": rain.round(1).tolist()}

    # ---- inject realistic dirt ----
    for i in rng.choice(n, 5, replace=False):
        aq["pm2_5"][i] = None                       # isolated nulls (will be interpolated)
    for i in range(300, 303):
        aq["pm2_5"][i] = None                       # 3-hour gap (fillable)
    for i in range(500, 506):
        aq["pm2_5"][i] = None                       # 6-hour gap (too long -> stays missing)
    aq["pm2_5"][200] = -999.0                       # sentinel value
    wx["relative_humidity_2m"][250] = 180.0         # impossible humidity
    for k in aq:                                    # duplicate hour
        aq[k].append(aq[k][100])

    meta = {"latitude": 17.385, "longitude": 78.4867, "timezone": "Asia/Kolkata", "_sample": True}
    aq_units = {"time": "iso8601", "pm10": "ug/m3", "pm2_5": "ug/m3", "nitrogen_dioxide": "ug/m3",
                "ozone": "ug/m3", "us_aqi": "USAQI"}
    wx_units = {"time": "iso8601", "temperature_2m": "C", "relative_humidity_2m": "%",
                "wind_speed_10m": "km/h", "precipitation": "mm"}
    return ({**meta, "hourly_units": aq_units, "hourly": aq},
            {**meta, "hourly_units": wx_units, "hourly": wx})
