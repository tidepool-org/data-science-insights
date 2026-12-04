-- =============================================================================
-- One window per user: how many users move (tally item 3, NMA decision D40)
-- =============================================================================
-- Context (MC, 2026-12-04, Test Methods review): the preset analyses now use
-- the window the comparison of the dosing strategies analyzes, and the stable
-- autobolus period falls back to the earliest period that passes every
-- criterion. This counts the users each change moves. Run it AFTER a staging
-- run on the code of 2026-12-04: it reads the columns that run writes
-- (stable_cohort.period_number) and the cohort tables as staged.
--
-- Transition (result_0). The former preset population was the users whose
-- rank-1 window passed the Loop version, age, and pump settings criteria,
-- whatever its glucose coverage. Each such user is now in one of three
-- places: analyzed on the same window (the rank-1 window is the analyzed
-- window), analyzed on another window (the rank-1 window fails a glucose
-- criterion and a lower-ranked window passes), or not analyzed (no window
-- passes). Users with no rank-1 window in the former population who have an
-- analyzed window are counted as gained.
--
-- Stable (result_1). Users in the stable cohort by whether the period kept is
-- the earliest candidate (period_number = 1, the period kept before) or a
-- later one (gained by the fallback), and users with a candidate period and
-- none that passes.
--
-- Aggregates only: counts of users by diagnosis grouping; no user id is listed.
--
-- Run through analysis/export_sql_results_to_csv.py (in DEFAULT_JOBS with skip
-- none; or --sql one_window_per_user_moves.sql --skip none). Outputs result_0
-- and result_1 + manifest.csv in analysis/outputs/one_window_per_user_moves/;
-- download to Drive 510k/claude/rebuild/data/. Databricks only.
--
-- EXPORT: result_0 users of the former preset population and of the transition
--         cohort, by where the change puts them; result_1 users of the stable
--         cohort by whether the period kept is the earliest candidate.
-- =============================================================================


-- 0) the transition windows ---------------------------------------------------
WITH per_user AS (
  SELECT
    _userId,
    MAX(is_primary_diagnosis) AS is_primary_diagnosis,
    -- the former preset population: the rank-1 window passes version, age, and pump settings
    MAX(CASE WHEN segment_rank = 1 AND passes_loop_version_gate AND passes_age_gate
                  AND no_guardrail_violation THEN 1 ELSE 0 END) = 1 AS was_in_preset_population,
    MAX(CASE WHEN in_transition_cohort THEN 1 ELSE 0 END) = 1 AS has_analyzed_window,
    MAX(CASE WHEN in_transition_cohort AND segment_rank = 1 THEN 1 ELSE 0 END) = 1 AS analyzed_window_is_rank_1
  FROM dev.fda_510k_rwd.transition_cohort
  GROUP BY _userId
)
SELECT
  CASE WHEN is_primary_diagnosis THEN 'primary diagnosis groups' ELSE 'other diagnosis groups' END AS diagnosis_grouping,
  CASE
    WHEN was_in_preset_population AND analyzed_window_is_rank_1 THEN '1 analyzed on the same window as before'
    WHEN was_in_preset_population AND has_analyzed_window THEN '2 analyzed on another window (fallback)'
    WHEN was_in_preset_population THEN '3 leaves the preset analyses (no window passes)'
    WHEN has_analyzed_window THEN '4 gained (rank-1 window was outside the former population)'
    ELSE '5 in neither'
  END AS place,
  COUNT(*) AS users
FROM per_user
GROUP BY 1, 2
ORDER BY 1, 2;


-- 1) the stable autobolus periods ---------------------------------------------
SELECT
  CASE WHEN is_primary_diagnosis THEN 'primary diagnosis groups' ELSE 'other diagnosis groups' END AS diagnosis_grouping,
  CASE
    WHEN in_stable_cohort AND period_number = 1 THEN '1 in the cohort on the earliest candidate period'
    WHEN in_stable_cohort THEN '2 in the cohort on a later period (gained by the fallback)'
    ELSE '3 no candidate period passes'
  END AS place,
  COUNT(*) AS users,
  SUM(CASE WHEN is_jaeb_linked THEN 1 ELSE 0 END) AS users_linked_to_the_partner_study
FROM dev.fda_510k_rwd.stable_cohort
GROUP BY 1, 2
ORDER BY 1, 2;
