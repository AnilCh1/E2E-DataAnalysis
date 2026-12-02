import sqlite3
from pathlib import Path

import pandas as pd

con = sqlite3.connect("data/rain.db")

# 1. (Re)create the views from your SQL file
con.executescript(Path("sql/views.sql").read_text(encoding="utf-8"))

# 2. Export each view to a CSV that Power BI can read
out_dir = Path("output/powerbi")
out_dir.mkdir(parents=True, exist_ok=True)
for view in ["vw_annual", "vw_decade", "vw_kpi_2026"]:
    df = pd.read_sql(f"SELECT * FROM {view}", con)
    df.to_csv(out_dir / f"{view}.csv", index=False)
    print(view, df.shape)
con.close()