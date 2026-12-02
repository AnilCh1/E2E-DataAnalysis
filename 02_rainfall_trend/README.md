# Hyderabad monsoon 2026: was it really a deficit?

An automated reporting pipeline on 37 years of daily rainfall (1990 to 2026), ending in a Power BI report and a one-file interactive web page for non-technical readers.

**Live page:** <PASTE YOUR NETLIFY / GITHUB PAGES LINK HERE>

![Dashboard, desktop](docs/screenshot_desktop.png)

## Business question

Was the 2026 monsoon (June to September) in deficit for Hyderabad compared with the last 36 years, and is the rainfall pattern moving in a direction that raises water-supply risk?

## What the data says

| Finding | Value |
|---|---|
| 2026 monsoon rainfall | 357 mm, 59.5% of the 1990-2025 normal (600 mm) |
| Rank | 2nd driest of 37 monsoons (only 1997 was drier) |
| Whole year 2026 | 422 mm, the lowest of all 37 years |
| El Niño years (7 since 1990) | monsoon averaged 76% of normal, vs 104% in other years |
| After an El Niño year | next monsoon was near or above normal in 5 of 6 cases |

Every figure on the web page is generated from the database at build time, not typed in.

## Pipeline

```
Open-Meteo API  ->  raw JSON  ->  clean + validate  ->  SQLite  ->  SQL views  ->  Power BI CSVs
(ERA5 rainfall)     (kept as-is)  (transform.py)       (rain.db)   (views.sql)  + data.json -> index.html
NOAA ONI (El Niño index)  ->  dim_enso table  ->  views_enso.sql  ---^
```

| Step | File | What it does |
|---|---|---|
| Extract | `extract.py` / `load_table.py` | Calls the API and saves the raw reply untouched |
| Clean and check | `transform.py` | Asserts: unique dates, no gaps in the calendar, no missing or negative values, no unrealistic daily totals |
| Load | `load_sqlite.py` | Idempotent upsert into `fact_rain_daily` |
| Reference data | `load_enso.py`, `reference/` | Loads the NOAA El Niño index as a dimension table (source and fetch date in `reference/README.md`) |
| Model | `sql/views.sql`, `sql/views_enso.sql` | Annual, decade, KPI and El Niño views (window functions, CTEs) |
| Export | `export_for_powerbi.py`, `export_json.py` | CSVs for Power BI; one JSON file for the web page, with checks on row counts |
| Publish | `build_html.py` | Inlines the JSON into `web/template.html` and writes one shareable `output/web/index.html` |

Run everything with one command: `python run_all.py` (add `--refresh` to download fresh rainfall first).

## Power BI

`output/powerbi/` has the three CSVs, the report and a theme file (`HYD_Rain_theme.json`). The report has KPI cards, a monsoon column chart with the normal line and the 2026 bar highlighted, a decade view, and a "So what" panel.

## Web page

Single HTML file, no dependencies. Vanilla JavaScript and SVG; rain animation that respects reduced-motion settings; keyboard-usable slider; data-table fallback; works at 360 px width. Footer name and link come from `site.json`.

## Limitations (read before quoting any number)

- Rainfall is **ERA5 reanalysis** (about 25 km grid model data), not a rain-gauge record. It will not match IMD station totals exactly.
- The newest days of the archive are preliminary and can change.
- The El Niño link is an **association from seven events**, not proof of cause. Seven events is a small sample.
- "Normal" here is the 1990-2025 average, not the official 30-year climatological normal.
- The El Niño status sentence on the page is written by hand and dated; update `enso_status` in `export_json.py` after each NOAA update.
- `extract.py` (the live refresh) has not been tested end to end.

## Skills shown

API ingestion, data cleaning and validation, SQL (CTEs, window functions, views), idempotent loads, dimensional modelling, Power BI, data storytelling for non-technical audiences, accessible front-end.

## Data sources

- Rainfall: [Open-Meteo Historical Weather API](https://open-meteo.com/) (ERA5, Copernicus/ECMWF). Please keep this attribution if you reuse the data.
- El Niño index: NOAA Climate Prediction Center, Oceanic Niño Index.

## Author

Anilchandra · LINKEDIN URL: https://www.linkedin.com/in/anilchandra2/ 
