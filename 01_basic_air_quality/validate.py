"""validate.py - STEP 3: automated data-quality gate.

What: assertions about the cleaned table. 'Critical' failures stop the pipeline
(we never publish a wrong dashboard); 'warnings' are shown on the dashboard.
Why: this is what 'support data quality, reporting accuracy and governance' means
in practice - rules written down and checked on every run, not by eyeballing.
"""
import pandas as pd

import config as C


class DataQualityError(Exception):
    pass


def run_checks(df, source):
    results = []

    def add(name, ok, detail, critical=True):
        results.append({"check": name, "passed": bool(ok), "critical": critical, "detail": detail})

    add("unique_key (city, hour)", not df.duplicated(["city", "ts_local"]).any(), "no duplicate hours")
    add("enough history", len(df) >= 24 * 7, f"{len(df)} hourly rows (need >= 168)")
    lo, hi = C.RANGES["pm25_ugm3"]
    pm = df["pm25_ugm3"].dropna()
    add("pm2.5 within limits", ((pm >= lo) & (pm <= hi)).all(), f"all values in [{lo}, {hi}]")
    for col in ["pm25_ugm3", "wind_kmh", "temp_c", "humidity_pct"]:
        comp = df[col].notna().mean()
        add(f"completeness {col} >= 90%", comp >= 0.90, f"{comp:.1%} present", critical=False)
    if source == "live":
        age_h = (pd.Timestamp.now(tz=C.CITY["tz"]).tz_localize(None) - pd.to_datetime(df["ts_local"]).max()).total_seconds() / 3600
        add("freshness <= 48h", age_h <= 48, f"latest observation is {age_h:.0f}h old", critical=False)
    failed = [r for r in results if r["critical"] and not r["passed"]]
    if failed:
        raise DataQualityError("; ".join(f"{r['check']}: {r['detail']}" for r in failed))
    return results
