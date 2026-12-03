-- =============================================================================
-- Glucose readings at the range bounds: which side does the conversion put them?
-- =============================================================================
-- Context (2026-12-03, found while the staging was given one unit-conversion
-- factor): the extract stores glucose in mmol/L and the staging multiplies by
-- 18.018 (cohort_constants.MMOL_TO_MGDL). If the platform converted the
-- device's whole mg/dL values with a slightly smaller factor (18.01559 is the
-- value used elsewhere in Tidepool code; not confirmed for this extract), a
-- reading the device reported as 180 mg/dL comes back as about 180.02, which
-- the endpoints count as above 180, and one reported as 250 comes back as
-- about 250.03, counted as above 250. The lower bounds are not affected (a 70
-- comes back just above 70 and is in range, as it should be). This measures
-- whether that is so and how many readings it concerns, before anything is
-- changed:
--   how many plausible readings are whole mg/dL values under the 18.01559
--   factor, and how many under the staging's 18.018;
--   and, at each of the four bounds (54, 70, 180, 250), how many readings were
--   that whole value at the device and on which side of the bound the staged
--   value falls.
--
-- Aggregates only: counts of readings; no user id and no reading is listed.
--
-- Run through analysis/export_sql_results_to_csv.py (in DEFAULT_JOBS with skip
-- none; or --sql glucose_boundary_readings.sql --skip none). Outputs result_0
-- and result_1 + manifest.csv in analysis/outputs/glucose_boundary_readings/;
-- download to Drive 510k/claude/rebuild/data/. Databricks only.
--
-- EXPORT: result_0 plausible readings by how close the value is to a whole
--         mg/dL number under each factor; result_1 for each bound, the readings
--         that were that whole value at the device, and how many of them the
--         staged value puts below, at, and above the bound. The total of
--         plausible readings is the sum of result_0.
-- =============================================================================


-- 0) Are the readings whole mg/dL values, and under which factor ---------------------
SELECT
  CASE WHEN ABS(platform_value - ROUND(platform_value)) < 0.001 THEN 'a: whole number under 18.01559'
       WHEN ABS(cbg_mg_dl - ROUND(cbg_mg_dl)) < 0.001 THEN 'b: whole number under 18.018'
       WHEN ABS(platform_value * 10 - ROUND(platform_value * 10)) < 0.01 THEN 'c: one decimal under 18.01559'
       ELSE 'd: none of these' END AS reading_is,
  COUNT(*) AS readings
FROM (
  SELECT cbg_mg_dl, cbg_mg_dl / 18.018 * 18.01559 AS platform_value
  FROM dev.fda_510k_rwd.loop_cbg
  WHERE is_plausible
)
GROUP BY 1
ORDER BY 1;


-- 1) The readings at each bound, and the side the staged value falls on ------------
SELECT
  bound,
  COUNT(*)                                                   AS readings_at_the_bound,
  SUM(CASE WHEN cbg_mg_dl < bound THEN 1 ELSE 0 END)         AS staged_value_below,
  SUM(CASE WHEN cbg_mg_dl = bound THEN 1 ELSE 0 END)         AS staged_value_equal,
  SUM(CASE WHEN cbg_mg_dl > bound THEN 1 ELSE 0 END)         AS staged_value_above
FROM (
  SELECT
    cbg_mg_dl,
    CAST(ROUND(cbg_mg_dl / 18.018 * 18.01559) AS INT)        AS bound
  FROM dev.fda_510k_rwd.loop_cbg
  WHERE is_plausible
    AND ABS(cbg_mg_dl / 18.018 * 18.01559 - ROUND(cbg_mg_dl / 18.018 * 18.01559)) < 0.001
)
WHERE bound IN (54, 70, 180, 250)
GROUP BY bound
ORDER BY bound;
