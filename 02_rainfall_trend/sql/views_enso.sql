-- views_enso.sql : views that join monsoon rainfall to the El Nino index.
-- Needs: vw_annual and vw_kpi_2026 (from views.sql) and the dim_enso table (load_enso.py).

-- 1) vw_enso : one row per year (37 rows)
--    is_el_nino = 1 when the June-August index is 0.5 or higher
DROP VIEW IF EXISTS vw_enso;
CREATE VIEW vw_enso AS
SELECT
    a.year,
    e.jja_oni,
    e.jas_oni,
    a.monsoon_mm,
    ROUND(100.0 * a.monsoon_mm / k.normal_mm_1990_2025, 1) AS pct_of_normal,
    CASE WHEN e.jja_oni >= 0.5 THEN 1 ELSE 0 END           AS is_el_nino
FROM vw_annual a
JOIN dim_enso e ON e.year = a.year
CROSS JOIN vw_kpi_2026 k;

-- 2) vw_enso_summary : El Nino years vs all other years (2 rows)
DROP VIEW IF EXISTS vw_enso_summary;
CREATE VIEW vw_enso_summary AS
SELECT
    is_el_nino,
    COUNT(*)                                             AS n_years,
    ROUND(AVG(pct_of_normal), 0)                         AS avg_pct_of_normal,
    SUM(CASE WHEN pct_of_normal < 100 THEN 1 ELSE 0 END) AS years_below_normal
FROM vw_enso
GROUP BY is_el_nino;

-- 3) vw_after_el_nino : the monsoon in the year AFTER each El Nino monsoon (2026 has no "next year" yet)
DROP VIEW IF EXISTS vw_after_el_nino;
CREATE VIEW vw_after_el_nino AS
SELECT
    e.year                 AS el_nino_year,
    n.year                 AS next_year,
    n.monsoon_mm           AS next_monsoon_mm,
    n.pct_of_normal        AS next_pct_of_normal
FROM vw_enso e
JOIN vw_enso n ON n.year = e.year + 1
WHERE e.is_el_nino = 1
ORDER BY e.year;
