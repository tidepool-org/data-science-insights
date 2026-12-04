"""Apply PLN-1008 §7.2 day classifications and §7.1 cohort/day inclusion.

The day universe is the FDA `loop_recommendations` table (alias `day` -> `local_day`;
one row per user-day with a known dosing decision per §7.3). Bolus and carb counts
(both already anchored on loop_recommendations) and CGM coverage are joined on; counts
coalesce to 0 so zero-entry (CE=0/BE=0) days surface.

The three NMA-like classifications are nested (CE=0/BE=0 ⊆ CE=0/BE<=1 ⊆ CE=0/BE<=inf),
so a single mutually-exclusive label would be lossy. Instead each arm gets its own
boolean membership flag; the analysis picks the arm it needs and contrasts it with the
CE>0 comparator:
    in_ce0_be0    = ce_eq_0 AND bolus_entry_count = 0
    in_ce0_be_le1 = ce_eq_0 AND bolus_entry_count <= 1
    in_ce0_be_inf = ce_eq_0                            (any bolus count)
    in_ce_gt0     = carb_entry_count > 0               (meal-announcement comparator)
CE=0 is `carb_entry_count = 0` (no food record at all — even a 0-gram food entry is a
meal announcement, so it counts as CE>0).

Inclusion flags:
    day_eligible  : day-level CGM coverage >= 70% (ab_day_cohort.is_coverage_ok, the FDA's per-day coverage flag, since 2026-11-17;
                    FALSE when the day has no CGM). Days are kept and flagged, not dropped.

The minimum number of days per user (`user_eligible`) is counted in
export_nma_user_day_analysis_ready.py since 2026-12-04, where the Loop version
and age criteria are also known, so that it counts only days that pass every
day criterion (NMA decision D39). Until then it was counted here, over the
eligible days alone.

Inputs:
    dev.fda_510k_rwd.loop_recommendations  (day universe; anchor — its `day` is the UTC date)
    ab_day_cohort              (day eligibility from CGM coverage: is_coverage_ok, every Loop user's day)
    nma_user_day_bolus_counts  (per-day bolus_entry_count = user-initiated normal boluses)
    nma_user_day_carbs         (per-day carb_entry_count, carb_grams_total)

Outputs:
    nma_user_day_classification
        (_userId, local_day, bolus_entry_count, carb_entry_count, carb_grams_total,
         day_eligible, ce_eq_0, be_eq_0, be_le_1,
         in_ce0_be0, in_ce0_be_le1, in_ce0_be_inf, in_ce_gt0, in_ce_ge3_be_ge3)

Maps to PLN-1008:
    §7.1 Day inclusion (CGM >= 70%, pump settings within the guardrails).
    §7.2 Three nested day classifications + CE>0 comparator.
"""

import argparse
import os
import sys

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _HERE = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/data_staging"
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)




def run(
    spark,
    loop_recommendations_table="dev.fda_510k_rwd.loop_recommendations",
    ab_day_cohort_table="dev.fda_510k_rwd.ab_day_cohort",
    bolus_counts_table="dev.fda_510k_rwd.nma_user_day_bolus_counts",
    carbs_table="dev.fda_510k_rwd.nma_user_day_carbs",
    output_table="dev.fda_510k_rwd.nma_user_day_classification",
):
    spark.sql(f"""
--begin-sql
CREATE OR REPLACE TABLE {output_table} AS

WITH joined AS (
  SELECT
    lr._userId,
    lr.day AS local_day,
    COALESCE(b.bolus_entry_count, 0) AS bolus_entry_count,
    COALESCE(c.carb_entry_count, 0) AS carb_entry_count,
    COALESCE(c.carb_grams_total, 0.0) AS carb_grams_total,
    -- an eligible day has the day coverage floor and, since 2026-12-03, no
    -- pump-settings guardrail violation in effect (the criterion of every population)
    COALESCE(cov.is_coverage_ok AND cov.is_settings_within_guardrails, FALSE) AS day_eligible
  FROM {loop_recommendations_table} lr
  LEFT JOIN {bolus_counts_table} b
    ON lr._userId = b._userId
    AND lr.day = b.local_day
  LEFT JOIN {carbs_table} c
    ON lr._userId = c._userId
    AND lr.day = c.local_day
  LEFT JOIN {ab_day_cohort_table} cov
    ON lr._userId = cov._userId
    AND lr.day = cov.day
)

SELECT
  _userId,
  local_day,
  bolus_entry_count,
  carb_entry_count,
  carb_grams_total,
  day_eligible,
  (carb_entry_count = 0) AS ce_eq_0,
  (bolus_entry_count = 0) AS be_eq_0,
  (bolus_entry_count <= 1) AS be_le_1,
  (carb_entry_count = 0 AND bolus_entry_count = 0) AS in_ce0_be0,
  (carb_entry_count = 0 AND bolus_entry_count <= 1) AS in_ce0_be_le1,
  (carb_entry_count = 0) AS in_ce0_be_inf,
  (carb_entry_count > 0) AS in_ce_gt0,
  -- High meal-announcement arm (supplement, 5th category): >=3 carb entries AND >=3 bolus entries.
  (carb_entry_count >= 3 AND bolus_entry_count >= 3) AS in_ce_ge3_be_ge3
FROM joined
;
""")


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841

    _parser = argparse.ArgumentParser()
    _parser.add_argument("--loop_recommendations_table", default="dev.fda_510k_rwd.loop_recommendations")
    _parser.add_argument("--ab_day_cohort_table", default="dev.fda_510k_rwd.ab_day_cohort")
    _parser.add_argument("--bolus_counts_table", default="dev.fda_510k_rwd.nma_user_day_bolus_counts")
    _parser.add_argument("--carbs_table", default="dev.fda_510k_rwd.nma_user_day_carbs")
    _parser.add_argument("--output_table", default="dev.fda_510k_rwd.nma_user_day_classification")
    _args, _ = _parser.parse_known_args()

    run(
        spark,
        _args.loop_recommendations_table,
        _args.ab_day_cohort_table,
        _args.bolus_counts_table,
        _args.carbs_table,
        _args.output_table,
    )
