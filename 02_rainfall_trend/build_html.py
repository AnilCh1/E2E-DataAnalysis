"""Bake data.json into the page template -> one self-contained index.html.

One file, no server, no internet needed: it can be emailed, opened from a folder,
or published as-is (for example on GitHub Pages).
"""
import json
from pathlib import Path

data_path = Path("output/web/data.json")
template_path = Path("web/template.html")
out_path = Path("output/web/index.html")

data = json.loads(data_path.read_text(encoding="utf-8"))          # also proves the JSON is valid
template = template_path.read_text(encoding="utf-8")
assert "/*__DATA__*/" in template, "placeholder missing from template"

payload = json.dumps(data, ensure_ascii=False, allow_nan=False)
payload = payload.replace("</", "<\\/")                            # never let data close the <script> tag early
html = template.replace("/*__DATA__*/", payload)

out_path.write_text(html, encoding="utf-8")
print(f"wrote {out_path} ({out_path.stat().st_size / 1024:.0f} KB)")
