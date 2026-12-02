"""One command for the whole pipeline.

    python run_all.py             rebuild everything from the data already downloaded
    python run_all.py --refresh   download fresh rainfall first (needs internet)

Order: extract (optional) -> load_sqlite -> load_enso -> export_for_powerbi -> export_json -> build_html
Stops at the first step that fails, so a broken step never produces a half-updated page.
"""
import subprocess
import sys
from pathlib import Path

steps = ["load_sqlite.py", "load_enso.py", "export_for_powerbi.py", "export_json.py", "build_html.py"]
if "--refresh" in sys.argv:
    steps.insert(0, "extract.py")

for s in steps:
    print(f"\n=== {s} ===", flush=True)
    if subprocess.run([sys.executable, s]).returncode != 0:
        sys.exit(f"STOPPED: {s} failed. Fix it and run again.")

print("\nDone. Open output/web/index.html")
print("Reminder: update meta.enso_status in export_json.py after each NOAA ENSO update.")
