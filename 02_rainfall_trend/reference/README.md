# Reference data

`enso_oni_jja.csv` - Oceanic Nino Index (ONI) for June-July-August (JJA) and
July-August-September (JAS), 1990-2026.

* Source: NOAA Climate Prediction Center, ONI table (ERSST v6):
  https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/enso/oni/v6/index.php
* Fetched: 2 Dec 2026. ONI values for recent seasons can change by up to two months,
  so treat the 2026 values as estimates and re-check them against the NOAA page.
* Rule used in this project: a monsoon is an "El Nino monsoon" when JJA ONI >= 0.5.
