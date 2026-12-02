-- Peek at Data
SELECT * FROM fact_rain_daily LIMIT 10;

-- first KPI, yearly totals
SELECT year, 
		ROUND(SUM(rain_mm),0) AS annual_mm,
		SUM(is_rainy_day)     AS rainy_days
FROM fact_rain_daily
GROUP BY year
ORDER BY year;

-- Second KPI, Monsoon fainfall per year
SELECT 
    year,
    CASE month
		WHEN 6 THEN 'June'
		WHEN 7 THEN 'July'
		WHEN 8 THEN 'August'
		WHEN 9 THEN 'September'
	END AS month_name,
    SUM(rain_mm) AS total_monsoon_rainfall
FROM fact_rain_daily
WHERE month BETWEEN 6 AND 9
GROUP BY year, month_name
ORDER BY year, month;


-- Third KPI, Average yearly monsoon 
WITH monsoon_yearly AS (
    SELECT 
        year,
        SUM(rain_mm) AS monsoon_mm
    FROM fact_rain_daily
    WHERE month BETWEEN 6 AND 9
      AND year BETWEEN 1990 AND 2026
    GROUP BY year
),
normal AS (
    SELECT ROUND(AVG(monsoon_mm), 0) AS normal_mm
    FROM monsoon_yearly
    WHERE year BETWEEN 1990 AND 2025
),
ranked AS (
    SELECT 
        year,
        monsoon_mm,
        RANK() OVER (ORDER BY monsoon_mm) AS rank_driest_first
    FROM monsoon_yearly
)
SELECT 
    r.year,
    r.monsoon_mm,
    ROUND(n.normal_mm, 0)                          AS normal_mm_1990_2025,
    ROUND(100.0 * r.monsoon_mm / n.normal_mm, 1)   AS pct_of_normal,
    r.rank_driest_first                            AS rank_among_37_years
FROM ranked r
CROSS JOIN normal n
WHERE r.year = 2026;

-- Fourth KPI, 2026 monsoon vs. normal
SELECT 
    year,
    COUNT(*) AS heavy_rain_days
FROM fact_rain_daily
WHERE rain_mm >= 35
GROUP BY year
ORDER BY year;

WITH years AS (
    SELECT DISTINCT year FROM fact_rain_daily
    WHERE year BETWEEN 1990 AND 2026
)
SELECT 
    y.year,
    COALESCE(COUNT(f.date), 0) AS heavy_rain_days
FROM years y
LEFT JOIN fact_rain_daily f
    ON f.year = y.year
   AND f.rain_mm >= 35
GROUP BY y.year
ORDER BY y.year;

-- Fifth KPI, heavy-rain threshold for 35mm
SELECT '35'   AS threshold, COUNT(*) AS n_days FROM fact_rain_daily WHERE rain_mm >= 35
UNION ALL
SELECT '50'   AS threshold, COUNT(*) AS n_days FROM fact_rain_daily WHERE rain_mm >= 50
UNION ALL
SELECT '64.5' AS threshold, COUNT(*) AS n_days FROM fact_rain_daily WHERE rain_mm >= 64.5; 

WITH years AS (
    SELECT DISTINCT year FROM fact_rain_daily
    WHERE year BETWEEN 1990 AND 2026
)
SELECT 
    y.year,
    COALESCE(COUNT(f.date), 0) AS heavy_rain_days
FROM years y
LEFT JOIN fact_rain_daily f
    ON f.year = y.year
   AND f.rain_mm >= 35
GROUP BY y.year
ORDER BY y.year;


-- Sixth KPI, 5-year moving average of annual rainfall

WITH annual AS (
    SELECT 
        year,
        SUM(rain_mm) AS annual_mm
    FROM fact_rain_daily
    GROUP BY year
)
SELECT 
    year,
    ROUND(annual_mm, 1) AS annual_mm,
    CASE 
        WHEN COUNT(*) OVER (
            ORDER BY year 
            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ) = 5
        THEN ROUND(
            AVG(annual_mm) OVER (
                ORDER BY year 
                ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
            ), 1
        )
        ELSE NULL
    END AS ma_5yr
FROM annual
ORDER BY year;

-- Decade wise Average Monsoon rainfall

WITH annual AS (
    SELECT 
        year,
        (year / 10) * 10                    AS decade,
        SUM(rain_mm)                        AS annual_mm,
        SUM(CASE WHEN month BETWEEN 6 AND 9 
                 THEN rain_mm ELSE 0 END)   AS monsoon_mm,
        SUM(CASE WHEN rain_mm >= 35 
                 THEN 1 ELSE 0 END)         AS intense_rain_days
    FROM fact_rain_daily
    WHERE year BETWEEN 1990 AND 2026
    GROUP BY year
)
SELECT 
    decade || 's'                                  AS decade_label,
    ROUND(AVG(annual_mm), 1)                       AS avg_annual_mm,
    ROUND(AVG(monsoon_mm), 1)                      AS avg_monsoon_mm,
    ROUND(AVG(intense_rain_days), 2)               AS avg_intense_rain_days,
    ROUND(100.0 * AVG(monsoon_mm) / AVG(annual_mm), 1) AS monsoon_pct_of_annual,
    COUNT(*)                                       AS years_in_decade
FROM annual
GROUP BY decade
ORDER BY decade;