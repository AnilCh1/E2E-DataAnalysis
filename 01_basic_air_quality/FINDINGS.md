# Findings: Hyderabad air quality, 1 Nov - 1 Dec 2026 (live Open-Meteo data)

**Question:** When is Hyderabad's air worst, and does weather explain it?
**Data:** 736 hourly readings (Open-Meteo air-quality and weather APIs, pulled 1 Dec 2026). Zero nulls, zero duplicates, zero out-of-range values; 8 forecast hours dropped.
**Note:** Open-Meteo air quality is model-based (CAMS), not readings from ground sensors.

## Results
| Finding | Evidence |
|---|---|
| Air is mostly acceptable by Indian (CPCB) categories | 94.2% of hours Good or Satisfactory, 5.8% Moderate, 0% Poor or worse |
| But it routinely exceeds the WHO guideline | 24 of 30 complete days had mean PM2.5 above 15 ug/m3 (WHO 2021) |
| Close to, but under, India's national limit | Worst day 16 Nov: 59.3 ug/m3 vs NAAQS 24h limit of 60 |
| Morning is the worst time of day | 07:00 averages 41.7 ug/m3 vs 27.2 at 15:00 (1.5x) |
| Rain cleans the air | Rainy hours average 14.5 ug/m3 vs 36.0 in dry hours |
| Weather explains only part of the variation | Spearman rho: rainfall -0.33, temperature -0.32, humidity -0.27, wind -0.17 |
| Calm hours are worse, but extra wind adds little | Low wind 38.2, medium 32.3, high 32.6 ug/m3 |
| Weekends were slightly higher | 39.0 vs 32.5 weekday (only 9 weekend days; not conclusive) |
| Last 24h was unusually high | 50.4 ug/m3 vs 34.4 window average (investigate) |

## Caveats
- Correlation is not causation; all |rho| <= 0.33, so no single weather variable explains most of the variation.
- One month of modelled data; seasonal conclusions need a longer window (use `--days 90`).
- CPCB bands are defined on 24h averages; applied to hourly values as an approximation.
