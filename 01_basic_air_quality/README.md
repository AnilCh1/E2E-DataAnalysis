# Project 1 (Basic): Hyderabad air quality - API to dashboard, fully automated

**Business question:** *When is Hyderabad's air actually worst, and does the weather explain it?*

## Run it
```
pip install -r requirements.txt
python run_pipeline.py --source live      # real Open-Meteo data (needs internet)
python run_pipeline.py --source sample    # offline test run - SYNTHETIC numbers
```
Open `output/live/dashboard.html`. `output/live/fact_hourly.csv` loads straight into Power BI.

## The pipeline, step by step

| # | Stage | File | What happens | Why it matters (and the JD skill) |
|---|-------|------|--------------|-----------------------------------|
| 0 | **Config** | `config.py` | City, URLs, column names, valid ranges, thresholds live in one place | Requirements written down once; change here, everything follows |
| 1 | **Extract** | `extract.py` | Call 2 REST endpoints (air quality, weather), retry with backoff, save raw JSON untouched | *API-based interfaces.* Raw copy = audit trail + replay without re-calling the API (the lakehouse "bronze" layer) |
| 2 | **Transform** | `transform.py` | Flatten JSON, dedupe, join on timestamp, standardise names/units, null impossible values, drop forecast hours, fill short gaps (flagged), add business columns | *Data mappings, transformation rules.* Every count is logged in a quality report, so cleaning is auditable ("silver" layer) |
| 3 | **Validate** | `validate.py` | Assertions: unique keys, enough history, plausible ranges, completeness, freshness. Critical failure = stop | *Data quality & governance.* Never publish a wrong dashboard silently |
| 4 | **Load** | `load.py` | UPSERT into SQLite, log each run in `pipeline_runs` | *Idempotent integration*: run it 10 times, same result. Run log = integration log |
| 5 | **Report** | `report.py` | KPIs, auto-written insights, charts, one HTML dashboard, CSV for BI | *KPIs, dashboards, reporting.* Dashboard regenerates on every run: that is the automation |
| 6 | **Orchestrate** | `run_pipeline.py` | Runs 1-5 in order, logs, exits non-zero on failure | What a scheduler calls; failure = alert, not a silent stale report |
| 7 | **Schedule** | `run_daily.bat` | Task Scheduler runs it daily | Removes the human from the loop |

Data flow: `API -> data/raw/*.json -> clean DataFrame -> SQLite fact_hourly -> KPIs -> dashboard.html`

## Schedule it daily (Windows)
```
schtasks /Create /SC DAILY /ST 07:00 /TN "AirQualityPipeline" /TR "\"%CD%\run_daily.bat\""
```

## KPI definitions (the BA deliverable)
| KPI | Definition |
|-----|-----------|
| Latest PM2.5 | Most recent valid hourly reading |
| 24h / 7d average | Mean of hourly PM2.5 over trailing window |
| Days above WHO guideline | Complete days (>= 18 valid hours) with mean PM2.5 > 15 ug/m3 (WHO 2021) |
| Days above NAAQS | Same, > 60 ug/m3 (India NAAQS 24h) |
| Hours Poor or worse | Share of hours with PM2.5 > 90 ug/m3 (CPCB bands; approximation on hourly data) |

## User stories & acceptance criteria (practice writing these)
**US-1** As a city-health analyst, I want a daily air-quality dashboard so that I can brief on pollution peaks.
- Given the pipeline ran today, the dashboard shows data no older than 48h (else a freshness warning).
- Given duplicate or impossible readings in the source, they never reach the dashboard and are counted in the quality table.
- Given a critical quality check fails, no new dashboard is published and the run exits with an error.

**US-2** As an analyst, I want the pipeline to be re-runnable so that retries never create duplicates.
- Given the pipeline runs twice on the same data, `fact_hourly` row count is unchanged.

## Honest limits
- Correlation (Spearman) is not causation; weather explains only part of PM2.5.
- CPCB categories are defined on 24h averages; hourly use is approximate.
- Sample mode is synthetic and must never be quoted as a finding.
