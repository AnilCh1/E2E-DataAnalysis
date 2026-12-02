"""extract.py - STEP 1: get raw data from the API and land it untouched.

What happens: call two REST endpoints (air quality + weather), retry on failure,
and save the raw JSON to data/raw/ with a timestamp.
Why: if cleaning has a bug later, you can re-run from the saved raw files without
calling the API again - and you have an audit trail of exactly what the source said.
(In a Databricks lakehouse this raw layer is called 'bronze'.)
"""
import json
import logging
import time
from datetime import datetime, timezone

import config as C

log = logging.getLogger("extract")


def fetch_json(url, params, retries=3, timeout=30):
    import requests
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, params=params, timeout=timeout)
            r.raise_for_status()                    # turns HTTP 4xx/5xx into errors
            return r.json()
        except requests.RequestException as e:
            wait = 2 ** attempt                     # exponential backoff: 2s, 4s, 8s
            log.warning("attempt %d/%d failed (%s); retrying in %ds", attempt, retries, e, wait)
            if attempt == retries:
                raise
            time.sleep(wait)


def extract(source="live", days=C.PAST_DAYS):
    if source == "sample":
        from sample_data import make_sample
        aq, wx = make_sample(days)
    else:
        common = {"latitude": C.CITY["lat"], "longitude": C.CITY["lon"], "timezone": C.CITY["tz"],
                  "past_days": days, "forecast_days": 1}
        aq = fetch_json(C.AQ_URL, {**common, "hourly": ",".join(C.AQ_VARS)})
        wx = fetch_json(C.WX_URL, {**common, "hourly": ",".join(C.WX_VARS)})

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    folder = C.RAW_DIR / source
    folder.mkdir(parents=True, exist_ok=True)
    for name, payload in (("air_quality", aq), ("weather", wx)):
        (folder / f"{stamp}_{name}.json").write_text(json.dumps(payload), encoding="utf-8")
    log.info("extracted %d air-quality rows and %d weather rows; raw saved to %s",
             len(aq["hourly"]["time"]), len(wx["hourly"]["time"]), folder)
    return aq, wx
