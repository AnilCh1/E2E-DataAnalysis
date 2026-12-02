-- views.sql : the three views that Power BI will read.
-- Replace each "SELECT ... AS todo" with your own query (copy ideas from kpis.sql),
-- then save the file (Ctrl+S) and run:  python export_for_powerbi.py

-- 1) vw_annual : one row per year (37 rows)
--    columns: year, decade, annual_mm, monsoon_mm, intense_rain_days (>= 35 mm, zeros included), ma_5yr
DROP VIEW IF EXISTS vw_annual;
CREATE VIEW vw_annual AS
WITH years AS (
    SELECT DISTINCT year FROM fact_rain_daily
    WHERE year BETWEEN 1990 AND 2026
),
base AS (
    SELECT 
        year,
        (year / 10) * 10                              AS decade,
        SUM(rain_mm)                                  AS annual_mm,
        SUM(CASE WHEN month BETWEEN 6 AND 9 
                 THEN rain_mm ELSE 0 END)             AS monsoon_mm,
        SUM(CASE WHEN rain_mm >= 35 THEN 1 ELSE 0 END) AS intense_rain_days
    FROM fact_rain_daily
    WHERE year BETWEEN 1990 AND 2026
    GROUP BY year
),
zeros AS (
    SELECT 
        y.year,
        (y.year / 10) * 10                AS decade,
        COALESCE(b.annual_mm, 0)          AS annual_mm,
        COALESCE(b.monsoon_mm, 0)         AS monsoon_mm,
        COALESCE(b.intense_rain_days, 0)  AS intense_rain_days
    FROM years y
    LEFT JOIN base b ON b.year = y.year
)
SELECT 
    year,
    decade,
    ROUND(annual_mm, 1)   AS annual_mm,
    ROUND(monsoon_mm, 1)  AS monsoon_mm,
    intense_rain_days,
    CASE 
        WHEN COUNT(*) OVER (
            ORDER BY year ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ) = 5
        THEN ROUND(
            AVG(annual_mm) OVER (
                ORDER BY year ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
            ), 1
        )
        ELSE NULL
    END AS ma_5yr
FROM zeros
ORDER BY year;


-- 2) vw_decade : one row per decade (4 rows)
--    columns: decade_label, avg_annual_mm, avg_monsoon_mm, avg_intense_rain_days, monsoon_pct_of_annual, years_in_decade
DROP VIEW IF EXISTS vw_decade;
CREATE VIEW vw_decade AS
SELECT 
    decade || 's'                                             AS decade_label,
    ROUND(AVG(annual_mm), 1)                                  AS avg_annual_mm,
    ROUND(AVG(monsoon_mm), 1)                                 AS avg_monsoon_mm,
    ROUND(AVG(intense_rain_days), 2)                          AS avg_intense_rain_days,
    ROUND(100.0 * AVG(monsoon_mm) / AVG(annual_mm), 1)        AS monsoon_pct_of_annual,
    COUNT(*)                                                  AS years_in_decade
FROM vw_annual
GROUP BY decade
ORDER BY decade;


-- 3) vw_kpi_2026 : a single row
--    columns: monsoon_mm, normal_mm_1990_2025, pct_of_normal, rank_driest_first
DROP VIEW IF EXISTS vw_kpi_2026;
CREATE VIEW vw_kpi_2026 AS
WITH normal AS (
    SELECT AVG(monsoon_mm) AS normal_mm
    FROM vw_annual
    WHERE year BETWEEN 1990 AND 2025
),
ranked AS (
    SELECT 
        year,
        monsoon_mm,
        RANK() OVER (ORDER BY monsoon_mm) AS rank_driest_first
    FROM vw_annual
)
SELECT 
    r.monsoon_mm,
    ROUND(n.normal_mm, 1)                          AS normal_mm_1990_2025,
    ROUND(100.0 * r.monsoon_mm / n.normal_mm, 1)   AS pct_of_normal,
    r.rank_driest_first                            AS rank_driest_first
FROM ranked r
CROSS JOIN normal n
WHERE r.year = 2026;