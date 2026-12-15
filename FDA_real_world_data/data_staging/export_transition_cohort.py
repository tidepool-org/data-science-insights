"""The transition cohort table: one row per window, one boolean per criterion.

Execution plan 2026-10-27, Step 3 item 1. Every window the window search kept
(valid_transition_segments) gets a row carrying, as columns, each inclusion
criterion the §8 analyses apply, the evidence behind it, the user's diagnosis
group, and the selected window's demographics. The analysis loaders read this
table and assert the predicate instead of applying it (analysis/utils/
data_loading.py), and the cohort flow (analysis_6-3a_cohort_flow.py) counts
its stages from the same columns, so a flow stage and an analysis cohort can
never disagree.

Criteria, in the order the issued Table 6.3a lists them:

  has_endpoints_seg1, has_endpoints_seg2    a glycemic-endpoints row for the
                                            period (at least one CGM reading)
  passes_loop_version_gate                  cohort_constants.loop_version_gate_sql
  passes_age_gate                           cohort_constants.age_gate_sql
  passes_cgm_coverage_seg1, _seg2           cbg_count >= MIN_CBG_COUNT
  passes_daily_cgm_coverage_seg1, _seg2     every day of the period holds
                                            MIN_DAILY_CBG_COUNT plausible
                                            readings or more (the optional
                                            per-day rule, below)
  no_guardrail_violation_in_effect          no guardrail violation in the pump
                                            settings in effect during the
                                            window, a record written before it
                                            and still in force included. The
                                            criterion of the cohort since
                                            2026-12-04 (NMA decision D54), as
                                            in every other population (D37)
  no_guardrail_violation                    the former criterion: no violation
                                            in the records dated within the
                                            window; carried for comparison and
                                            not applied
  has_carb_data_seg1, has_carb_data_seg2    at least one plausible food entry
                                            in the period (analysis 8-8)

and the predicates the loaders assert:

  passes_window_criteria   version, age, both periods' endpoints and coverage,
                           no violation in the settings in effect
  is_best_window           the lowest segment_rank among the user's windows
                           that pass passes_window_criteria
  in_transition_cohort     passes_window_criteria AND is_best_window
                           (analyses 8-1, 8-5, 8-8, Table 6.3a; every
                           diagnosis group, the loader selects the groups).
                           Since 2026-12-04 (NMA decision D40) also the
                           window of the preset analyses (8-2, 8-3, 8-4,
                           IR-1, IR-6, IR-6B): export_overrides_from_
                           transitions.py stages the activations of this
                           window. Until then those analyses read the
                           rank-1 window that passed version, age, and
                           pump settings, with no glucose criterion and
                           no fallback (the column in_preset_cohort, gone).
  in_carb_cohort           in_transition_cohort AND carb data in both periods

The per-day coverage rule (MC, 2026-12-03: "give option to do both and
compare flag which windows pass in the tables"). The period rule above lets a
period pass with single days that hold few readings or none. The per-day rule
adds that every one of the 28 days holds the day floor used elsewhere
(cohort_constants.MIN_DAILY_CBG_COUNT). The table carries both, so the two
cohorts can be run and compared from one staging:

  days_covered_seg1, _seg2          days of the period at or above the floor
  passes_window_criteria_daily      passes_window_criteria AND every day of
                                    both periods covered
  is_best_window_daily              the lowest segment_rank among the user's
                                    windows that pass the per-day rule (a
                                    user whose best window fails it falls
                                    back to the next that passes)
  in_transition_cohort_daily        passes_window_criteria_daily AND
                                    is_best_window_daily
  in_carb_cohort_daily              that, AND carb data in both periods

The period rule remains the rule of every analysis unless a loader is asked
for the per-day one (analysis/utils/data_loading.py, coverage_rule). A day is
a UTC date, the plausible readings of the cleaned glucose table are counted,
one per five-minute interval, and a day with no reading is a day not covered.

The two pump-settings sensitivity rules (MC, 2026-12-10: "run a new
sensitivity to include users with guardrail violations", then "Drop it, and
add a strict run"). The criterion above admits a window when no settings
record in effect has a violation, so a window with no settings record in
effect passes without a setting having been read. Two more cohorts bracket
it, each with its own best window per user:

  has_settings_record_in_effect               at least one pump-settings record
                                              in effect during the window
  passes_window_criteria_no_settings_criterion
                                              version, age, both periods'
                                              endpoints and coverage; the pump
                                              settings are not read
  passes_window_criteria_settings_record_required
                                              passes_window_criteria AND
                                              has_settings_record_in_effect
  is_best_window_<rule>                       the lowest segment_rank among the
                                              user's windows that pass the rule
  in_transition_cohort_<rule>                 passes the rule AND is the best
                                              window under it

for <rule> in no_settings_criterion and settings_record_required. Analysis 8-1
is run a second and a third time on them (analysis/utils/data_loading.py,
settings_rule); no other analysis reads them.

The diagnosis group is a column, never a filter (MC, 2026-10-29): the type-1
primary and the by-group appendix read the same table.

The issued-vintage build: the same script on the `_vintage_2026_10_29` copies
with `zero_version_is_missing=False`, the version gate as the loader applied
it before 2026-10-30 (production_runs/run_production_staging.py, the
issued_cohorts step), so the flow table can show the issued cohort beside the
corrected one.

Run (Databricks Run button = the production build):
  data_staging/export_transition_cohort.py
  data_staging/export_transition_cohort.py --suffix _box070
"""

import argparse
import os
import sys

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _HERE = os.path.join(
        os.environ.get(
            "FDA_RWD_ROOT",
            "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data",
        ),
        "data_staging",
    )
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from cohort_constants import (  # noqa: E402
    CARB_ENTRY_MAX_GRAMS,
    CARB_ENTRY_MIN_GRAMS,
    MIN_CBG_COUNT,
    MIN_DAILY_CBG_COUNT,
    PRIMARY_DIAGNOSIS_GROUPS,
    SEGMENT_DAYS,
    age_gate_sql,
    diagnosis_group_sql,
    is_lada_sql,
    loop_version_gate_sql,
)
from export_pump_settings_in_effect import PUMP_SETTINGS_IN_EFFECT_TABLE, violations_in_effect_sql  # noqa: E402

CATALOG = "dev.fda_510k_rwd"

# The two periods as glycemic_endpoints_transition and valid_transition_carbs
# label them.
SEGMENT_1 = "tb_to_ab_seg1"
SEGMENT_2 = "tb_to_ab_seg2"


def run(
    spark,
    suffix="",
    output_table=None,
    segments_table=None,
    endpoints_table=None,
    guardrails_table=None,
    carbs_table=None,
    diagnosis_table=f"{CATALOG}.user_diagnosis_type",
    cbg_table=f"{CATALOG}.loop_cbg",
    settings_table=PUMP_SETTINGS_IN_EFFECT_TABLE,
    zero_version_is_missing=True,
):
    """Build the cohort table for one window build.

    `suffix` names the build ("" the production primary, "_box070",
    "_box090", or a classifier variant); the four window tables default to
    the suffixed production names and `output_table` to
    transition_cohort{suffix}. Any table can be named outright, which the
    issued-vintage build and the tests use.
    """
    segments_table = segments_table or f"{CATALOG}.valid_transition_segments{suffix}"
    endpoints_table = endpoints_table or f"{CATALOG}.glycemic_endpoints_transition{suffix}"
    guardrails_table = guardrails_table or f"{CATALOG}.valid_transition_guardrails{suffix}"
    carbs_table = carbs_table or f"{CATALOG}.valid_transition_carbs{suffix}"
    output_table = output_table or f"{CATALOG}.transition_cohort{suffix}"

    primary_groups = ", ".join(f"'{g}'" for g in PRIMARY_DIAGNOSIS_GROUPS)
    version_gate = loop_version_gate_sql(
        "s.tb_to_ab_max_loop_version_int", "s.tb_to_ab_seg2_end", zero_version_is_missing
    )
    age_gate = age_gate_sql("s.tb_to_ab_age_years")
    diagnosis_group = diagnosis_group_sql(
        "d.diagnosis_type", is_lada_sql("d.diagnosis_patients", "d.diagnosis_seagull")
    )

    # The pump-settings guardrail violations in effect on any day of the
    # window, including a record written before it. Carried beside the
    # window-dated check and not applied (MC, 2026-12-03: staged as a second
    # flag first, to see how many windows it would move).
    window_settings = violations_in_effect_sql(
        f"SELECT _userId, tb_to_ab_seg1_start AS unit_start, tb_to_ab_seg2_end AS unit_end FROM {segments_table}",
        settings_table)

    spark.sql(f"""
    --begin-sql
    CREATE OR REPLACE TABLE {output_table} AS
    WITH

    window_settings AS ({window_settings}),

    -- Every window the search kept, with the facts the criteria read.
    windows AS (
      SELECT
        s._userId,
        s.tb_to_ab_seg1_start,
        s.tb_to_ab_seg1_end,
        s.tb_to_ab_seg2_start,
        s.tb_to_ab_seg2_end,
        s.segment_rank,
        s.tb_to_ab_segment_score,
        s.tb_to_ab_max_loop_version,
        s.tb_to_ab_max_loop_version_int,
        s.tb_to_ab_age_years,
        s.tb_to_ab_years_lwd,
        s.gender,
        {version_gate} AS passes_loop_version_gate,
        {age_gate} AS passes_age_gate
      FROM {segments_table} s
    ),

    -- The CGM readings each period holds, from the endpoints table (one row
    -- per period with at least one reading).
    period_endpoints AS (
      SELECT
        _userId,
        tb_to_ab_seg1_start,
        MAX(CASE WHEN segment = '{SEGMENT_1}' THEN 1 ELSE 0 END) = 1 AS has_endpoints_seg1,
        MAX(CASE WHEN segment = '{SEGMENT_2}' THEN 1 ELSE 0 END) = 1 AS has_endpoints_seg2,
        MAX(CASE WHEN segment = '{SEGMENT_1}' THEN CAST(cbg_count AS BIGINT) END) AS cbg_count_seg1,
        MAX(CASE WHEN segment = '{SEGMENT_2}' THEN CAST(cbg_count AS BIGINT) END) AS cbg_count_seg2
      FROM {endpoints_table}
      GROUP BY _userId, tb_to_ab_seg1_start
    ),

    -- The days of each period that hold the day floor of plausible readings
    -- (the per-day coverage rule). Readings are counted per UTC day for the
    -- users with a window; a day with no reading has no row and is not
    -- counted as covered.
    day_readings AS (
      SELECT c._userId, CAST(c.cbg_timestamp AS DATE) AS day, COUNT(*) AS readings
      FROM {cbg_table} c
      WHERE c.is_plausible
        AND c._userId IN (SELECT DISTINCT _userId FROM windows)
      GROUP BY c._userId, CAST(c.cbg_timestamp AS DATE)
    ),

    period_days_covered AS (
      SELECT
        w._userId,
        w.tb_to_ab_seg1_start,
        SUM(CASE WHEN d.day <= w.tb_to_ab_seg1_end THEN 1 ELSE 0 END) AS days_covered_seg1,
        SUM(CASE WHEN d.day > w.tb_to_ab_seg1_end THEN 1 ELSE 0 END) AS days_covered_seg2
      FROM windows w
      INNER JOIN day_readings d
        ON d._userId = w._userId
       AND d.day BETWEEN w.tb_to_ab_seg1_start AND w.tb_to_ab_seg2_end
       AND d.readings >= {MIN_DAILY_CBG_COUNT}
      GROUP BY w._userId, w.tb_to_ab_seg1_start
    ),

    -- Pump-settings guardrail violations in the window, summed over its
    -- records; a window with no pump-settings record has none.
    window_violations AS (
      SELECT
        _userId,
        CAST(segment_start AS DATE) AS tb_to_ab_seg1_start,
        SUM(COALESCE(TRY_CAST(violation_count AS DOUBLE), 0)) AS guardrail_violations
      FROM {guardrails_table}
      GROUP BY _userId, CAST(segment_start AS DATE)
    ),

    -- Plausible food entries in each period (analysis 8-8's bounds).
    period_carbs AS (
      SELECT
        _userId,
        tb_to_ab_seg1_start,
        SUM(CASE WHEN segment = '{SEGMENT_1}' THEN 1 ELSE 0 END) AS carb_entries_seg1,
        SUM(CASE WHEN segment = '{SEGMENT_2}' THEN 1 ELSE 0 END) AS carb_entries_seg2
      FROM {carbs_table}
      WHERE TRY_CAST(carb_grams AS DOUBLE) BETWEEN {CARB_ENTRY_MIN_GRAMS} AND {CARB_ENTRY_MAX_GRAMS}
      GROUP BY _userId, tb_to_ab_seg1_start
    ),

    -- The diagnosis group of every user in the lookup; a user absent from it
    -- is 'unknown' below.
    diagnosis AS (
      SELECT
        d._userId,
        {diagnosis_group} AS diagnosis_group
      FROM {diagnosis_table} d
    ),

    criteria AS (
      SELECT
        w.*,
        COALESCE(dg.diagnosis_group, 'unknown') AS diagnosis_group,
        COALESCE(dg.diagnosis_group, 'unknown') IN ({primary_groups}) AS is_primary_diagnosis,
        COALESCE(pe.has_endpoints_seg1, FALSE) AS has_endpoints_seg1,
        COALESCE(pe.has_endpoints_seg2, FALSE) AS has_endpoints_seg2,
        pe.cbg_count_seg1,
        pe.cbg_count_seg2,
        COALESCE(pe.cbg_count_seg1, 0) >= {MIN_CBG_COUNT} AS passes_cgm_coverage_seg1,
        COALESCE(pe.cbg_count_seg2, 0) >= {MIN_CBG_COUNT} AS passes_cgm_coverage_seg2,
        COALESCE(pd.days_covered_seg1, 0) AS days_covered_seg1,
        COALESCE(pd.days_covered_seg2, 0) AS days_covered_seg2,
        COALESCE(pd.days_covered_seg1, 0) >= {SEGMENT_DAYS} AS passes_daily_cgm_coverage_seg1,
        COALESCE(pd.days_covered_seg2, 0) >= {SEGMENT_DAYS} AS passes_daily_cgm_coverage_seg2,
        COALESCE(v.guardrail_violations, 0) AS guardrail_violations,
        COALESCE(v.guardrail_violations, 0) = 0 AS no_guardrail_violation,
        COALESCE(ws.settings_records_in_effect, 0) AS settings_records_in_effect,
        COALESCE(ws.guardrail_violations_in_effect, 0) AS guardrail_violations_in_effect,
        COALESCE(ws.guardrail_violations_in_effect, 0) = 0 AS no_guardrail_violation_in_effect,
        COALESCE(ws.settings_records_in_effect, 0) > 0 AS has_settings_record_in_effect,
        COALESCE(c.carb_entries_seg1, 0) AS carb_entries_seg1,
        COALESCE(c.carb_entries_seg2, 0) AS carb_entries_seg2,
        COALESCE(c.carb_entries_seg1, 0) > 0 AS has_carb_data_seg1,
        COALESCE(c.carb_entries_seg2, 0) > 0 AS has_carb_data_seg2
      FROM windows w
      LEFT JOIN period_endpoints pe
        ON w._userId = pe._userId AND w.tb_to_ab_seg1_start = pe.tb_to_ab_seg1_start
      LEFT JOIN period_days_covered pd
        ON w._userId = pd._userId AND w.tb_to_ab_seg1_start = pd.tb_to_ab_seg1_start
      LEFT JOIN window_violations v
        ON w._userId = v._userId AND w.tb_to_ab_seg1_start = v.tb_to_ab_seg1_start
      LEFT JOIN window_settings ws
        ON w._userId = ws._userId AND w.tb_to_ab_seg1_start = ws.unit_start
      LEFT JOIN period_carbs c
        ON w._userId = c._userId AND w.tb_to_ab_seg1_start = c.tb_to_ab_seg1_start
      LEFT JOIN diagnosis dg
        ON w._userId = dg._userId
    ),

    predicates AS (
      SELECT
        *,
        passes_loop_version_gate AND passes_age_gate
          AND has_endpoints_seg1 AND has_endpoints_seg2
          AND passes_cgm_coverage_seg1 AND passes_cgm_coverage_seg2
          AND no_guardrail_violation_in_effect AS passes_window_criteria,
        passes_loop_version_gate AND passes_age_gate
          AND has_endpoints_seg1 AND has_endpoints_seg2
          AND passes_cgm_coverage_seg1 AND passes_cgm_coverage_seg2
          AND no_guardrail_violation_in_effect
          AND passes_daily_cgm_coverage_seg1 AND passes_daily_cgm_coverage_seg2 AS passes_window_criteria_daily,
        -- The two pump-settings sensitivity rules: the settings not read at
        -- all, and a settings record in effect required.
        passes_loop_version_gate AND passes_age_gate
          AND has_endpoints_seg1 AND has_endpoints_seg2
          AND passes_cgm_coverage_seg1 AND passes_cgm_coverage_seg2 AS passes_window_criteria_no_settings_criterion,
        passes_loop_version_gate AND passes_age_gate
          AND has_endpoints_seg1 AND has_endpoints_seg2
          AND passes_cgm_coverage_seg1 AND passes_cgm_coverage_seg2
          AND no_guardrail_violation_in_effect
          AND has_settings_record_in_effect AS passes_window_criteria_settings_record_required
      FROM criteria
    ),

    -- The best window per user among those passing every window criterion:
    -- the lowest segment_rank (the search ranks on the calendar-day score
    -- with a tie to the earliest window).
    ranked AS (
      SELECT
        *,
        CASE WHEN passes_window_criteria THEN
          ROW_NUMBER() OVER (
            PARTITION BY _userId, passes_window_criteria
            ORDER BY segment_rank, tb_to_ab_seg1_start
          )
        END AS passing_rank,
        -- The same choice under the per-day coverage rule.
        CASE WHEN passes_window_criteria_daily THEN
          ROW_NUMBER() OVER (
            PARTITION BY _userId, passes_window_criteria_daily
            ORDER BY segment_rank, tb_to_ab_seg1_start
          )
        END AS passing_rank_daily,
        -- The same choice under each pump-settings sensitivity rule.
        CASE WHEN passes_window_criteria_no_settings_criterion THEN
          ROW_NUMBER() OVER (
            PARTITION BY _userId, passes_window_criteria_no_settings_criterion
            ORDER BY segment_rank, tb_to_ab_seg1_start
          )
        END AS passing_rank_no_settings_criterion,
        CASE WHEN passes_window_criteria_settings_record_required THEN
          ROW_NUMBER() OVER (
            PARTITION BY _userId, passes_window_criteria_settings_record_required
            ORDER BY segment_rank, tb_to_ab_seg1_start
          )
        END AS passing_rank_settings_record_required
      FROM predicates
    )

    SELECT
      _userId,
      tb_to_ab_seg1_start,
      tb_to_ab_seg1_end,
      tb_to_ab_seg2_start,
      tb_to_ab_seg2_end,
      segment_rank,
      tb_to_ab_segment_score,
      tb_to_ab_max_loop_version,
      tb_to_ab_max_loop_version_int,
      tb_to_ab_age_years,
      tb_to_ab_years_lwd,
      gender,
      diagnosis_group,
      is_primary_diagnosis,
      has_endpoints_seg1,
      has_endpoints_seg2,
      cbg_count_seg1,
      cbg_count_seg2,
      passes_loop_version_gate,
      passes_age_gate,
      passes_cgm_coverage_seg1,
      passes_cgm_coverage_seg2,
      days_covered_seg1,
      days_covered_seg2,
      passes_daily_cgm_coverage_seg1,
      passes_daily_cgm_coverage_seg2,
      guardrail_violations,
      no_guardrail_violation,
      settings_records_in_effect,
      guardrail_violations_in_effect,
      no_guardrail_violation_in_effect,
      has_settings_record_in_effect,
      carb_entries_seg1,
      carb_entries_seg2,
      has_carb_data_seg1,
      has_carb_data_seg2,
      passes_window_criteria,
      COALESCE(passing_rank = 1, FALSE) AS is_best_window,
      passes_window_criteria AND COALESCE(passing_rank = 1, FALSE) AS in_transition_cohort,
      passes_window_criteria AND COALESCE(passing_rank = 1, FALSE)
        AND has_carb_data_seg1 AND has_carb_data_seg2 AS in_carb_cohort,
      passes_window_criteria_daily,
      COALESCE(passing_rank_daily = 1, FALSE) AS is_best_window_daily,
      passes_window_criteria_daily AND COALESCE(passing_rank_daily = 1, FALSE) AS in_transition_cohort_daily,
      passes_window_criteria_daily AND COALESCE(passing_rank_daily = 1, FALSE)
        AND has_carb_data_seg1 AND has_carb_data_seg2 AS in_carb_cohort_daily,
      passes_window_criteria_no_settings_criterion,
      COALESCE(passing_rank_no_settings_criterion = 1, FALSE) AS is_best_window_no_settings_criterion,
      passes_window_criteria_no_settings_criterion
        AND COALESCE(passing_rank_no_settings_criterion = 1, FALSE) AS in_transition_cohort_no_settings_criterion,
      passes_window_criteria_settings_record_required,
      COALESCE(passing_rank_settings_record_required = 1, FALSE) AS is_best_window_settings_record_required,
      passes_window_criteria_settings_record_required
        AND COALESCE(passing_rank_settings_record_required = 1, FALSE) AS in_transition_cohort_settings_record_required
    FROM ranked
    ;
    """)
    print(f"[transition cohort] {output_table} written from {segments_table}")


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841
    _parser = argparse.ArgumentParser()
    _parser.add_argument("--suffix", default="",
                         help="window build: '' (production), _box070, _box090, or a variant")
    _parser.add_argument("--output_table", default=None)
    _parser.add_argument("--segments_table", default=None)
    _parser.add_argument("--endpoints_table", default=None)
    _parser.add_argument("--guardrails_table", default=None)
    _parser.add_argument("--carbs_table", default=None)
    _parser.add_argument("--diagnosis_table", default=f"{CATALOG}.user_diagnosis_type")
    _parser.add_argument("--cbg_table", default=f"{CATALOG}.loop_cbg")
    _parser.add_argument("--zero_version_is_known", action="store_true",
                         help="gate a version of 0 as a known version, the loader before 2026-10-30 (issued-vintage builds)")
    _args, _ = _parser.parse_known_args()
    run(
        spark,
        suffix=_args.suffix,
        output_table=_args.output_table,
        segments_table=_args.segments_table,
        endpoints_table=_args.endpoints_table,
        guardrails_table=_args.guardrails_table,
        carbs_table=_args.carbs_table,
        diagnosis_table=_args.diagnosis_table,
        cbg_table=_args.cbg_table,
        zero_version_is_missing=not _args.zero_version_is_known,
    )
