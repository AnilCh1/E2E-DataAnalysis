"""Export the SQL views to one JSON file that the web page reads.

Every number shown on the page comes from here, so the page never has
hand-typed figures that could go stale when the pipeline refreshes.
"""
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

con = sqlite3.connect("data/rain.db")
for f in ["sql/views.sql", "sql/views_enso.sql"]:
    con.executescript(Path(f).read_text(encoding="utf-8"))


def rows(sql):
    """Query -> list of dicts. NaN becomes None, because JSON (and browsers) reject NaN."""
    df = pd.read_sql(sql, con)
    return df.astype(object).where(df.notna(), None).to_dict("records")


kpi = rows("SELECT * FROM vw_kpi_2026")[0]

# One row per year, with its rank (1 = driest) and El Nino flag
annual = rows("""
    SELECT a.year,
           a.annual_mm,
           a.monsoon_mm,
           a.intense_rain_days,
           e.jja_oni,
           e.is_el_nino,
           e.pct_of_normal,
           RANK() OVER (ORDER BY a.monsoon_mm) AS rank_driest_first
    FROM vw_annual a
    JOIN vw_enso e ON e.year = a.year
    ORDER BY a.year
""")

decade = rows("SELECT * FROM vw_decade")
enso_years = rows("SELECT year, jja_oni, monsoon_mm, pct_of_normal FROM vw_enso WHERE is_el_nino = 1 ORDER BY year")
enso_summary = {("el_nino" if r["is_el_nino"] else "other"): r for r in rows("SELECT * FROM vw_enso_summary")}
after_el_nino = rows("SELECT * FROM vw_after_el_nino")

# Re-derive "normal" and the percentages from the unrounded daily data, so rounding in the
# views (1 decimal) cannot shift a displayed whole number (e.g. 600.46 vs 600.5 -> 600 vs 601).
raw_mon = dict(con.execute("""SELECT year, SUM(rain_mm) FROM fact_rain_daily
                              WHERE month BETWEEN 6 AND 9 AND year BETWEEN 1990 AND 2026 GROUP BY year"""))
normal = sum(raw_mon[y] for y in range(1990, 2026)) / 36
kpi["normal_mm_1990_2025"] = round(normal, 2)
pct_exact = {y: round(100 * m / normal, 1) for y, m in raw_mon.items()}
for r in annual: r["pct_of_normal"] = pct_exact[r["year"]]
for r in enso_years: r["pct_of_normal"] = pct_exact[r["year"]]
for r in after_el_nino: r["next_pct_of_normal"] = pct_exact[r["next_year"]]
normal = kpi["normal_mm_1990_2025"]

# A few headline facts, computed once here
hist = [r for r in annual if r["year"] <= 2025]            # the 36 years that define "normal"
drier_than_2026 = [r["year"] for r in annual if r["monsoon_mm"] < kpi["monsoon_mm"]]
wettest = max(annual, key=lambda r: r["monsoon_mm"])
y2026 = next(r for r in annual if r["year"] == 2026)
annual_rank = sorted(r["annual_mm"] for r in annual).index(y2026["annual_mm"]) + 1

facts = {
    "normal_mm": normal,
    "years_in_record": len(annual),
    "drier_years_than_2026": drier_than_2026,
    "wettest_year": wettest["year"],
    "wettest_mm": wettest["monsoon_mm"],
    "below_normal_years": sum(r["monsoon_mm"] < normal for r in hist),
    "normal_years_count": len(hist),
    "annual_mm_2026": y2026["annual_mm"],
    "annual_rank_driest_first_2026": annual_rank,
    "intense_days_total": sum(r["intense_rain_days"] for r in annual),
    "intense_threshold_mm": 35,
    "years_with_no_intense_days": [r["year"] for r in annual if r["intense_rain_days"] == 0],
    "after_el_nino_avg_pct": round(sum(r["next_pct_of_normal"] for r in after_el_nino) / len(after_el_nino)),
    "after_el_nino_near_or_above": sum(r["next_pct_of_normal"] >= 95 for r in after_el_nino),
    "after_el_nino_n": len(after_el_nino),
}

last_day = con.execute("SELECT MAX(date) FROM fact_rain_daily").fetchone()[0]
site = json.loads(Path("site.json").read_text(encoding="utf-8")) if Path("site.json").exists() else {}
meta = {
    "author": {k: str(site.get(k, "")).strip() for k in ("author_name", "author_url", "author_role")},
    "built_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
    "data_through": last_day,
    "source": "Open-Meteo historical archive (ERA5 reanalysis), daily rainfall, Hyderabad 17.385 N 78.487 E",
    "enso_source": "NOAA Climate Prediction Center, Oceanic Nino Index (JJA)",
    # Typed by hand and dated, so it is obvious when it needs re-checking. Update it after each NOAA monthly update.
    "enso_status": "As of NOAA's 12 November 2026 update, El Niño was still strengthening and was expected to begin weakening in early 2027.",
}

data = {"meta": meta, "kpi": kpi, "facts": facts, "annual": annual, "decade": decade,
        "enso_years": enso_years, "enso_summary": enso_summary, "after_el_nino": after_el_nino}

# Safety checks before anything is published
assert len(annual) == 37, "expected 37 years"
assert kpi["monsoon_mm"] == y2026["monsoon_mm"], "KPI and annual table disagree"
assert enso_summary["el_nino"]["n_years"] + enso_summary["other"]["n_years"] == 37

out = Path("output/web")
out.mkdir(parents=True, exist_ok=True)
(out / "data.json").write_text(json.dumps(data, indent=2, allow_nan=False), encoding="utf-8")  # allow_nan=False: fail loudly
print("annual rows:", len(annual), "| 2026 monsoon:", kpi["monsoon_mm"], "| data through:", last_day)
con.close()
