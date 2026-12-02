"""transform.py - STEP 2: turn raw JSON into one clean, analysis-ready table.

Sub-steps, in order (each one records how many rows it touched in `q`, the
quality report, so cleaning is never a black box):
  1 FLATTEN    API returns columns-as-arrays; we make one row per hour
  2 DEDUPE     the same hour twice would double-count in averages
  3 JOIN       air quality + weather on timestamp (so we can ask 'does weather explain it?')
  4 NORMALISE  consistent names with units; convert wind to km/h whatever the source said
  5 VALIDATE   values outside physical limits (-999, humidity 180%) become missing
  6 DROP       future hours are model forecasts, not observations
  7 IMPUTE     fill only short gaps (<=3h) by interpolation, and FLAG those rows
  8 ENRICH     business columns: hour, weekday, weekend flag, CPCB air-quality category
"""
import numpy as np
import pandas as pd

import config as C


def _to_frame(payload):
    df = pd.DataFrame(payload["hourly"])
    df["time"] = pd.to_datetime(df["time"], errors="coerce")
    return df


def _wind_to_kmh(series, unit):
    factors = {"km/h": 1.0, "m/s": 3.6, "mp/h": 1.609344, "kn": 1.852}
    if unit not in factors:
        raise ValueError(f"Unknown wind unit {unit!r} - refusing to guess")
    return series * factors[unit]


def _fill_short_gaps(s, max_gap):
    """Interpolate gaps of <= max_gap hours; leave longer gaps completely untouched.
    (Plain interpolate(limit=3) would wrongly fill the first 3 hours of a long gap.)"""
    isna = s.isna()
    run_len = isna.groupby((~isna).cumsum()).transform("sum")      # length of the gap each NaN sits in
    return s.interpolate(limit_area="inside").where(~isna | (run_len <= max_gap), s)


def transform(aq_payload, wx_payload, q):
    aq, wx = _to_frame(aq_payload), _to_frame(wx_payload)                      # 1 FLATTEN
    q["rows_extracted"] = {"air_quality": len(aq), "weather": len(wx)}

    q["bad_timestamps"] = int(aq["time"].isna().sum() + wx["time"].isna().sum())
    aq, wx = aq.dropna(subset=["time"]), wx.dropna(subset=["time"])
    q["duplicates_removed"] = int(aq.duplicated("time").sum() + wx.duplicated("time").sum())   # 2 DEDUPE
    aq, wx = aq.drop_duplicates("time", keep="last"), wx.drop_duplicates("time", keep="last")

    df = aq.merge(wx, on="time", how="outer").sort_values("time").reset_index(drop=True)      # 3 JOIN
    df = df.rename(columns={"time": "ts_local", **C.RENAME})                                  # 4 NORMALISE
    metrics = [c for c in df.columns if c != "ts_local"]
    df[metrics] = df[metrics].apply(pd.to_numeric, errors="coerce")
    q["nulls_in"] = int(df[metrics].isna().sum().sum())
    unit = wx_payload.get("hourly_units", {}).get("wind_speed_10m", "km/h")
    q["wind_unit_in"] = unit
    df["wind_kmh"] = _wind_to_kmh(df["wind_kmh"], unit)

    q["out_of_range"] = {}                                                                    # 5 VALIDATE
    for col, (lo, hi) in C.RANGES.items():
        bad = (df[col] < lo) | (df[col] > hi)
        q["out_of_range"][col] = int(bad.sum())
        df.loc[bad, col] = np.nan

    now = pd.Timestamp.now(tz=C.CITY["tz"]).tz_localize(None).floor("h")                      # 6 DROP
    q["future_rows_dropped"] = int((df["ts_local"] > now).sum())
    df = df[df["ts_local"] <= now].reset_index(drop=True)

    before = df[C.CONTINUOUS].isna()                                                          # 7 IMPUTE
    df[C.CONTINUOUS] = df[C.CONTINUOUS].apply(_fill_short_gaps, max_gap=C.MAX_GAP_HOURS)
    filled = before & ~df[C.CONTINUOUS].isna()
    q["imputed_cells"] = int(filled.sum().sum())
    df["is_imputed"] = filled.any(axis=1).astype(int)
    q["nulls_out"] = int(df[metrics].isna().sum().sum())

    df.insert(0, "city", C.CITY["name"])                                                      # 8 ENRICH
    ts = df["ts_local"]
    df["date"] = ts.dt.strftime("%Y-%m-%d")
    df["hour"] = ts.dt.hour
    df["dow"] = ts.dt.day_name()
    df["is_weekend"] = (ts.dt.dayofweek >= 5).astype(int)
    df["is_rainy"] = (df["rain_mm"].fillna(0) > 0).astype(int)
    df["pm25_category"] = pd.cut(df["pm25_ugm3"], bins=C.PM25_BINS, labels=C.PM25_LABELS).astype(object)
    df["ts_local"] = ts.dt.strftime("%Y-%m-%dT%H:%M")
    q["rows_out"] = len(df)
    return df
