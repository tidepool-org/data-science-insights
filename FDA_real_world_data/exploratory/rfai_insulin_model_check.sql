-- =============================================================================
-- Which insulin model did Loop apply to the doses of a day of each insulin type?
-- =============================================================================
-- Asked by MC in the review of the compiled report, draft 9 (2026-12-07): "were
-- people using a URAI model? Can/do we need to run query?" Answered "run it to
-- confirm" the same day.
--
-- What the code says. Loop 3 picks the insulin model of each dose from the
-- insulin type stamped on that dose: Fiasp, Lyumjev, and Afrezza have their own
-- model; any other type takes the rapid-acting model (LoopAlgorithm
-- Insulin/InsulinType.swift, the test-fixture form of the rule; LoopEval's
-- EvaluationEngine.swift stamps the type on doses "so the deployed
-- PresetInsulinModelProvider picks the right model"). A dose with no type is
-- taken to receive the default rapid-acting model too: that is LoopKit's
-- provider, which is not on this machine to read. The model a dose received is
-- not uploaded. What the data can show:
--   * on a day the analysis gives an insulin type (a Loop 3 day whose branded
--     doses all name one brand), how many of the day's doses carry that brand,
--     and how many carry no insulin type at all: a dose with no type was given
--     the default rapid-acting model, whatever the day's brand (results 1 to 3);
--   * the insulin model of the pump settings (pumpSettings.insulinModel) on Loop 3
--     records, for users with days of each class: it holds the default
--     rapid-acting model only, so it says nothing of the model a Fiasp or
--     Lyumjev dose received (result 4);
--   * the insulin-type strings that name no known brand (result 5).
--
-- Population: every Loop user of the dose table, split by diagnosis group (all
-- groups kept; type1 and type1 with LADA label are the analysis population).
-- Doses come from dev.fda_510k_rwd.loop_dose_classification, one row per logical
-- dose (a dose that reached Tidepool by both routes counts once). A day is a Loop
-- 3 day when one of its doses carries a Loop 3 version on its plugin copy. The
-- brand of a dose is the plugin copy's brand, or else the Apple Health copy's,
-- as in export_insulin_type_by_day.py. Basal units are not summed: the dose table
-- holds a basal's rate, not its units, so basal rows are counted only.
--
-- Aggregates only: no user-level row leaves Databricks.
--
-- EXPORT: run through analysis/export_sql_results_to_csv.py (DEFAULT_JOBS entry
-- ("rfai_insulin_model_check.sql", "none")); results land in
-- outputs/rfai_insulin_model_check/ with manifest.csv. File them on Drive under
-- 510k/claude/RFAI/data/rfai_insulin_model_check/.
-- =============================================================================


-- The thresholds of this file, in one place.
CREATE OR REPLACE TEMP VIEW imc_constants AS
SELECT 3000000 AS loop_3_min_version_int,
       3       AS loop_3_major;


-- Each Loop user's diagnosis group; a user absent from the lookup is unknown.
CREATE OR REPLACE TEMP VIEW imc_users AS
SELECT u._userId, COALESCE(dx.diagnosis_group, 'unknown') AS diagnosis_group
FROM (SELECT DISTINCT _userId FROM dev.fda_510k_rwd.loop_dose_classification) u
LEFT JOIN dev.fda_510k_rwd.user_diagnosis_type dx ON dx._userId = u._userId;


-- Every dose with the brand each route names (NULL for no string or a string
-- that names no known brand) and the raw strings, for result 5.
CREATE OR REPLACE TEMP VIEW imc_doses AS
SELECT d._userId, d.day, d.type, d.units, d.routes, d.version_int,
       d.plugin_insulin_brand AS plugin_raw,
       d.health_insulin_type  AS health_raw,
       CASE WHEN INITCAP(LOWER(TRIM(d.plugin_insulin_brand))) IN ('Novolog', 'Humalog', 'Fiasp', 'Lyumjev', 'Apidra', 'Afrezza')
            THEN INITCAP(LOWER(TRIM(d.plugin_insulin_brand))) END AS plugin_brand,
       CASE WHEN INITCAP(LOWER(TRIM(d.health_insulin_type))) IN ('Novolog', 'Humalog', 'Fiasp', 'Lyumjev', 'Apidra', 'Afrezza')
            THEN INITCAP(LOWER(TRIM(d.health_insulin_type))) END  AS health_brand
FROM dev.fda_510k_rwd.loop_dose_classification d;


-- Each user-day: Loop 3 or not, the number of injected brands, and the brand
-- when there is one (inhaled doses never name a day's type).
CREATE OR REPLACE TEMP VIEW imc_days AS
SELECT d._userId, d.day,
       MAX(d.version_int) >= MAX(c.loop_3_min_version_int)                                AS is_loop_3_day,
       COUNT(DISTINCT CASE WHEN COALESCE(d.plugin_brand, d.health_brand) <> 'Afrezza'
                           THEN COALESCE(d.plugin_brand, d.health_brand) END)              AS n_brands,
       MAX(CASE WHEN COALESCE(d.plugin_brand, d.health_brand) <> 'Afrezza'
                THEN COALESCE(d.plugin_brand, d.health_brand) END)                         AS day_brand
FROM imc_doses d CROSS JOIN imc_constants c
GROUP BY d._userId, d.day;


-- The doses of the Loop 3 single-brand days (the days the analysis can type),
-- each with what it carries relative to the day's brand.
CREATE OR REPLACE TEMP VIEW imc_typed_day_doses AS
SELECT u.diagnosis_group, y.day_brand,
       CASE WHEN y.day_brand IN ('Fiasp', 'Lyumjev') THEN 'URAI'
            WHEN y.day_brand IN ('Novolog', 'Humalog') THEN 'RAI'
            ELSE 'not on label' END                                       AS day_class,
       d._userId, d.day, d.type, d.units, d.routes,
       CASE WHEN COALESCE(d.plugin_brand, d.health_brand) = y.day_brand  THEN 'the day''s brand'
            WHEN COALESCE(d.plugin_brand, d.health_brand) = 'Afrezza'    THEN 'inhaled (Afrezza)'
            WHEN COALESCE(d.plugin_brand, d.health_brand) IS NOT NULL    THEN 'another brand'
            WHEN d.plugin_raw IS NOT NULL OR d.health_raw IS NOT NULL    THEN 'unrecognised insulin type'
            ELSE 'no insulin type' END                                    AS dose_status
FROM imc_doses d
JOIN imc_days  y ON y._userId = d._userId AND y.day = d.day
JOIN imc_users u ON u._userId = d._userId
WHERE y.is_loop_3_day AND y.n_brands = 1;


-- 1) The doses of the typed days by the day's brand, dose type, and what each
--    dose carries. A dose with no insulin type took the default rapid-acting
--    model; on a Fiasp or Lyumjev day that is a dose not given the day's model.
SELECT diagnosis_group, day_class, day_brand, type AS dose_type, dose_status,
       COUNT(*)                                               AS n_doses,
       ROUND(SUM(CASE WHEN type = 'bolus' THEN units END), 1) AS bolus_units,
       COUNT(DISTINCT _userId, day)                           AS n_user_days,
       COUNT(DISTINCT _userId)                                AS n_users
FROM imc_typed_day_doses
GROUP BY diagnosis_group, day_class, day_brand, type, dose_status
ORDER BY diagnosis_group, day_class, day_brand, dose_type, dose_status;


-- 2) The typed days by the day's brand: how many have at least one dose (and at
--    least one bolus) that carries no insulin type, and the share of the day's
--    bolus units on such doses, summed over the days.
SELECT diagnosis_group, day_class, day_brand,
       COUNT(*)                                                         AS n_user_days,
       SUM(CASE WHEN untyped_doses  > 0 THEN 1 ELSE 0 END)              AS user_days_with_an_untyped_dose,
       SUM(CASE WHEN untyped_boluses > 0 THEN 1 ELSE 0 END)             AS user_days_with_an_untyped_bolus,
       ROUND(SUM(untyped_bolus_units), 1)                               AS untyped_bolus_units,
       ROUND(SUM(bolus_units), 1)                                       AS bolus_units,
       ROUND(100.0 * SUM(untyped_bolus_units) / NULLIF(SUM(bolus_units), 0), 2) AS untyped_bolus_unit_percent,
       COUNT(DISTINCT _userId)                                          AS n_users
FROM (
  SELECT diagnosis_group, day_class, day_brand, _userId, day,
         SUM(CASE WHEN dose_status = 'no insulin type' THEN 1 ELSE 0 END)                         AS untyped_doses,
         SUM(CASE WHEN dose_status = 'no insulin type' AND type = 'bolus' THEN 1 ELSE 0 END)      AS untyped_boluses,
         SUM(CASE WHEN dose_status = 'no insulin type' AND type = 'bolus' THEN units ELSE 0 END)  AS untyped_bolus_units,
         SUM(CASE WHEN type = 'bolus' THEN units ELSE 0 END)                                      AS bolus_units
  FROM imc_typed_day_doses
  GROUP BY diagnosis_group, day_class, day_brand, _userId, day
) per_day
GROUP BY diagnosis_group, day_class, day_brand
ORDER BY diagnosis_group, day_class, day_brand;


-- 3) Where the doses with no insulin type on the typed days came from: the
--    routes their copies arrived by, and the dose type.
SELECT diagnosis_group, day_class, routes, type AS dose_type,
       COUNT(*)                     AS n_doses,
       COUNT(DISTINCT _userId, day) AS n_user_days,
       COUNT(DISTINCT _userId)      AS n_users
FROM imc_typed_day_doses
WHERE dose_status = 'no insulin type'
GROUP BY diagnosis_group, day_class, routes, type
ORDER BY diagnosis_group, day_class, routes, dose_type;


-- The insulin model of each Loop 3 pump-settings record of a Loop user.
CREATE OR REPLACE TEMP VIEW imc_settings AS
SELECT DISTINCT b._userId,
       TRY_CAST(b.time_string AS TIMESTAMP)                                      AS settings_time,
       get_json_object(b.insulinModel, '$.modelType')                            AS model_type,
       get_json_object(b.insulinModel, '$.modelTypeOther')                       AS model_type_other,
       TRY_CAST(get_json_object(b.insulinModel, '$.actionDuration') AS INT)      AS action_duration_s,
       TRY_CAST(get_json_object(b.insulinModel, '$.actionPeakOffset') AS INT)    AS action_peak_offset_s
FROM dev.fda_510k_rwd.loop_user_records b
CROSS JOIN imc_constants c
WHERE b.type = 'pumpSettings'
  AND TRY_CAST(regexp_extract(get_json_object(b.origin, '$.version'), '^([0-9]+)', 1) AS INT) >= c.loop_3_major;


-- Each user's insulin classes over the typed days.
CREATE OR REPLACE TEMP VIEW imc_user_classes AS
SELECT _userId,
       CASE WHEN MAX(CASE WHEN day_class = 'URAI' THEN 1 ELSE 0 END) = 1
             AND MAX(CASE WHEN day_class = 'RAI'  THEN 1 ELSE 0 END) = 1 THEN 'URAI and RAI days'
            WHEN MAX(CASE WHEN day_class = 'URAI' THEN 1 ELSE 0 END) = 1 THEN 'URAI days only'
            WHEN MAX(CASE WHEN day_class = 'RAI'  THEN 1 ELSE 0 END) = 1 THEN 'RAI days only'
            ELSE 'other typed days only' END                                         AS user_classes
FROM imc_typed_day_doses
GROUP BY _userId;


-- 4) The insulin model of the Loop 3 pump settings by the insulin classes of
--    the user's typed days. Expected: the rapid-acting presets only, for Fiasp
--    and Lyumjev users as for the others.
SELECT u.diagnosis_group, COALESCE(k.user_classes, 'no typed day') AS user_classes,
       s.model_type, s.model_type_other, s.action_duration_s, s.action_peak_offset_s,
       COUNT(*)                  AS n_settings_records,
       COUNT(DISTINCT s._userId) AS n_users
FROM imc_settings s
JOIN imc_users u             ON u._userId = s._userId
LEFT JOIN imc_user_classes k ON k._userId = s._userId
GROUP BY u.diagnosis_group, COALESCE(k.user_classes, 'no typed day'),
         s.model_type, s.model_type_other, s.action_duration_s, s.action_peak_offset_s
ORDER BY u.diagnosis_group, user_classes, n_settings_records DESC;


-- 5) Insulin-type strings that name no known brand, on any dose, by route.
SELECT 'plugin' AS route, plugin_raw AS raw_insulin_type, COUNT(*) AS n_doses, COUNT(DISTINCT _userId) AS n_users
FROM imc_doses
WHERE plugin_raw IS NOT NULL AND plugin_brand IS NULL
GROUP BY plugin_raw
UNION ALL
SELECT 'apple_health' AS route, health_raw AS raw_insulin_type, COUNT(*) AS n_doses, COUNT(DISTINCT _userId) AS n_users
FROM imc_doses
WHERE health_raw IS NOT NULL AND health_brand IS NULL
GROUP BY health_raw
ORDER BY route, n_doses DESC;
