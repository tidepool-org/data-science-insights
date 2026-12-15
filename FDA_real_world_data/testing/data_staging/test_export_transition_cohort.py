"""Unit test for export_transition_cohort.py (Databricks).

One window per case, each criterion flipped on its own, plus a user with
two windows whose rank-1 window fails and whose rank-2 window is the best,
a window whose user is absent from the diagnosis lookup, a LADA-labelled
JAEB member, the issued-vintage version gate (a version of 0 passes as
known), and the two pump-settings sensitivity rules (the settings not read,
and a settings record in effect required), each with its own best window. Every criterion column, the evidence columns, and every predicate
are checked row by row.

Run on Databricks.
"""

import os
import sys
from datetime import date

from pyspark.sql import SparkSession  # type: ignore

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/data_staging"
sys.path.insert(0, os.path.join(_here, "..", "..", "data_staging"))
sys.path.insert(0, os.path.join(_here, ".."))
from cohort_constants import MIN_CBG_COUNT, MIN_DAILY_CBG_COUNT  # type: ignore # noqa: E402
from export_transition_cohort import run  # type: ignore # noqa: E402
from staging_test_helpers import (  # noqa: E402
    TEST_SCHEMA,
    read_test_output,
    setup_settings_in_effect_table,
    setup_test_table,
    teardown_test_tables,
)

spark = SparkSession.builder.getOrCreate()

SEGMENTS_TABLE = f"{TEST_SCHEMA}._test_tc_segments"
ENDPOINTS_TABLE = f"{TEST_SCHEMA}._test_tc_endpoints"
GUARDRAILS_TABLE = f"{TEST_SCHEMA}._test_tc_guardrails"
CARBS_TABLE = f"{TEST_SCHEMA}._test_tc_carbs"
DIAGNOSIS_TABLE = f"{TEST_SCHEMA}._test_tc_diagnosis"
CBG_TABLE = f"{TEST_SCHEMA}._test_tc_cbg"
SETTINGS_TABLE = f"{TEST_SCHEMA}._test_tc_settings"
OUTPUT_TABLE = f"{TEST_SCHEMA}._test_tc_output"
OUTPUT_ISSUED_TABLE = f"{TEST_SCHEMA}._test_tc_output_issued"
ALL_TABLES = [SEGMENTS_TABLE, ENDPOINTS_TABLE, GUARDRAILS_TABLE, CARBS_TABLE, DIAGNOSIS_TABLE, CBG_TABLE, SETTINGS_TABLE,
              OUTPUT_TABLE, OUTPUT_ISSUED_TABLE]

START = date(2024, 1, 1)
START_2 = date(2024, 3, 1)


def window(user, rank, start=START, version="3.2.0", version_int=3002000, age=30.0, score=14):
    return {
        "_userId": user, "tb_to_ab_seg1_start": start, "tb_to_ab_seg1_end": date(start.year, start.month, start.day + 13),
        "tb_to_ab_seg2_start": date(start.year, start.month, start.day + 14),
        "tb_to_ab_seg2_end": date(start.year, start.month, start.day + 27),
        "segment_rank": rank, "tb_to_ab_segment_score": score,
        "tb_to_ab_max_loop_version": version, "tb_to_ab_max_loop_version_int": version_int,
        "tb_to_ab_age_years": age, "tb_to_ab_years_lwd": 5.0, "gender": "F",
    }


def endpoints(user, start=START, seg1=MIN_CBG_COUNT, seg2=MIN_CBG_COUNT):
    rows = []
    if seg1 is not None:
        rows.append({"_userId": user, "tb_to_ab_seg1_start": start, "segment": "tb_to_ab_seg1", "cbg_count": seg1})
    if seg2 is not None:
        rows.append({"_userId": user, "tb_to_ab_seg1_start": start, "segment": "tb_to_ab_seg2", "cbg_count": seg2})
    return rows


SEGMENT_SCHEMA = (
    "_userId STRING, tb_to_ab_seg1_start DATE, tb_to_ab_seg1_end DATE, tb_to_ab_seg2_start DATE, "
    "tb_to_ab_seg2_end DATE, segment_rank INT, tb_to_ab_segment_score INT, tb_to_ab_max_loop_version STRING, "
    "tb_to_ab_max_loop_version_int INT, tb_to_ab_age_years DOUBLE, tb_to_ab_years_lwd DOUBLE, gender STRING"
)
SEGMENT_COLUMNS = [c.split()[0] for c in SEGMENT_SCHEMA.split(", ")]

segment_rows = [
    window("clean", 1),
    window("two_windows", 1),                                  # rank 1 fails coverage in period 2
    window("two_windows", 2, start=START_2),                   # rank 2 passes: the best window
    window("old_version", 1, version="3.4.0", version_int=3004000),
    window("no_version_early", 1, version=None, version_int=None),   # ends 2024-01-28, before 2024-07-13
    window("no_version_late", 1, start=date(2024, 8, 1), version=None, version_int=None),
    window("zero_version", 1, version="0", version_int=0),     # 0: missing today, known in the issued vintage
    window("young", 1, age=5.5),
    window("unknown_age", 1, age=None),
    window("no_endpoints", 1),
    window("thin_cgm", 1),
    window("guardrail", 1),                                    # a violating record in effect, written before the window
    window("dated_only", 1),                                   # the former check alone: a violation in the window-dated table
    window("no_carbs", 1),
    window("not_in_lookup", 1),
    window("lada_jaeb", 1),
    window("type2", 1),
    window("day_short", 1),                                    # passes the period rule, one day under the day floor
    window("implausible_day", 1),                              # a day whose readings are all implausible
    window("violation_then_clean", 1),                         # a violating record in effect during this window only
    window("violation_then_clean", 2, start=START_2),          # a record with no violation in effect: the best window
]
endpoint_rows = (
    endpoints("clean") + endpoints("two_windows", seg2=MIN_CBG_COUNT - 1) + endpoints("two_windows", start=START_2)
    + endpoints("old_version") + endpoints("no_version_early") + endpoints("no_version_late", start=date(2024, 8, 1))
    + endpoints("zero_version") + endpoints("young") + endpoints("unknown_age")
    + endpoints("no_endpoints", seg1=None, seg2=None) + endpoints("thin_cgm", seg1=MIN_CBG_COUNT - 1)
    + endpoints("guardrail") + endpoints("dated_only") + endpoints("no_carbs") + endpoints("not_in_lookup") + endpoints("lada_jaeb")
    + endpoints("type2") + endpoints("day_short") + endpoints("implausible_day")
    + endpoints("violation_then_clean") + endpoints("violation_then_clean", start=START_2)
)
guardrail_rows = [
    {"_userId": "dated_only", "segment_start": str(START), "violation_count": "2"},
    {"_userId": "clean", "segment_start": str(START), "violation_count": "0"},
    {"_userId": "clean", "segment_start": str(START), "violation_count": None},
]
carb_rows = []
for row in segment_rows:
    if row["_userId"] == "no_carbs":
        carb_rows.append({"_userId": "no_carbs", "tb_to_ab_seg1_start": START, "segment": "tb_to_ab_seg1", "carb_grams": 200.0})  # implausible
        carb_rows.append({"_userId": "no_carbs", "tb_to_ab_seg1_start": START, "segment": "tb_to_ab_seg2", "carb_grams": 40.0})
    else:
        for segment in ("tb_to_ab_seg1", "tb_to_ab_seg2"):
            carb_rows.append({"_userId": row["_userId"], "tb_to_ab_seg1_start": row["tb_to_ab_seg1_start"],
                              "segment": segment, "carb_grams": 45.0})
diagnosis_rows = [
    {"_userId": u, "diagnosis_patients": "type1", "diagnosis_seagull": None, "is_jaeb": False, "is_lada": False,
     "diagnosis_type": "type1"}
    for u in ("clean", "two_windows", "old_version", "no_version_early", "no_version_late", "zero_version",
              "young", "unknown_age", "no_endpoints", "thin_cgm", "guardrail", "dated_only", "no_carbs", "day_short", "implausible_day",
              "violation_then_clean")
] + [
    {"_userId": "lada_jaeb", "diagnosis_patients": "LADA", "diagnosis_seagull": None, "is_jaeb": True,
     "is_lada": True, "diagnosis_type": "type1"},
    {"_userId": "type2", "diagnosis_patients": None, "diagnosis_seagull": "type2", "is_jaeb": False,
     "is_lada": False, "diagnosis_type": "type2"},
]

try:
    spark.createDataFrame([tuple(r[c] for c in SEGMENT_COLUMNS) for r in segment_rows], SEGMENT_SCHEMA) \
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SEGMENTS_TABLE)
    spark.createDataFrame(
        [tuple(r[c] for c in ("_userId", "tb_to_ab_seg1_start", "segment", "cbg_count")) for r in endpoint_rows],
        "_userId STRING, tb_to_ab_seg1_start DATE, segment STRING, cbg_count INT",
    ).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(ENDPOINTS_TABLE)
    spark.createDataFrame(
        [tuple(r[c] for c in ("_userId", "segment_start", "violation_count")) for r in guardrail_rows],
        "_userId STRING, segment_start STRING, violation_count STRING",
    ).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(GUARDRAILS_TABLE)
    setup_test_table(spark, CARBS_TABLE, carb_rows)
    setup_test_table(spark, DIAGNOSIS_TABLE, diagnosis_rows)
    # The settings in effect, the criterion of the cohort (NMA decision D54). "guardrail" has a
    # violating record written before the window and never replaced: the window-dated table holds
    # no violation for it, and the settings in effect do. "dated_only" is the reverse, a violation
    # in the window-dated table alone, which is carried and no longer applied.
    # For the two pump-settings sensitivity rules: "clean" has a record in effect with no violation,
    # and "violation_then_clean" has a violating record in effect during its first window only and a
    # record with no violation from 2024-02-01, in effect during its second. Every other user has
    # no settings record.
    setup_settings_in_effect_table(spark, SETTINGS_TABLE, [
        ("guardrail", date(2023, 12, 1), date(9999, 12, 31), 2),
        ("clean", date(2023, 12, 1), date(9999, 12, 31), 0),
        ("violation_then_clean", date(2023, 12, 1), date(2024, 1, 31), 1),
        ("violation_then_clean", date(2024, 2, 1), date(9999, 12, 31), 0),
    ])
    # The glucose table for the per-day coverage rule: a plausible reading every five minutes for
    # January through March 2024 for four users, then three edits. "day_short" loses the readings of
    # 2024-01-10 after the first 200 (one under the day floor of 201); "implausible_day" keeps a full
    # day of readings on 2024-01-20 marked implausible; "two_windows" loses 2024-01-05 entirely.
    # Every other user has no reading, so no day of theirs is covered.
    spark.sql(f"""
        CREATE OR REPLACE TABLE {CBG_TABLE} AS
        SELECT
          u._userId,
          t.cbg_timestamp,
          NOT (u._userId = 'implausible_day' AND CAST(t.cbg_timestamp AS DATE) = DATE'2024-01-20') AS is_plausible
        FROM (SELECT EXPLODE(ARRAY('clean', 'day_short', 'implausible_day', 'two_windows')) AS _userId) u
        CROSS JOIN (
          SELECT EXPLODE(SEQUENCE(TIMESTAMP'2024-01-01 00:00:00', TIMESTAMP'2024-03-31 23:55:00', INTERVAL 5 MINUTES)) AS cbg_timestamp
        ) t
        WHERE NOT (u._userId = 'day_short' AND CAST(t.cbg_timestamp AS DATE) = DATE'2024-01-10'
                   AND t.cbg_timestamp >= TIMESTAMP'2024-01-10 00:00:00' + INTERVAL {5 * (MIN_DAILY_CBG_COUNT - 1)} MINUTES)
          AND NOT (u._userId = 'two_windows' AND CAST(t.cbg_timestamp AS DATE) = DATE'2024-01-05')
    """)

    run(spark, output_table=OUTPUT_TABLE, segments_table=SEGMENTS_TABLE, endpoints_table=ENDPOINTS_TABLE,
        guardrails_table=GUARDRAILS_TABLE, carbs_table=CARBS_TABLE, diagnosis_table=DIAGNOSIS_TABLE,
        cbg_table=CBG_TABLE, settings_table=SETTINGS_TABLE)
    result = read_test_output(spark, OUTPUT_TABLE)
    assert len(result) == len(segment_rows), "one row per window"
    by_key = result.set_index(["_userId", "segment_rank"])

    def row(user, rank=1):
        return by_key.loc[(user, rank)]

    # --- each criterion on its own ---
    assert row("clean")["in_transition_cohort"] and row("clean")["in_carb_cohort"]
    assert row("clean")["guardrail_violations"] == 0, "a NULL and a '0' violation count sum to none"
    assert not row("old_version")["passes_loop_version_gate"] and not row("old_version")["in_transition_cohort"]
    assert row("no_version_early")["passes_loop_version_gate"], "no version, ends before 2024-07-13"
    assert not row("no_version_late")["passes_loop_version_gate"], "no version, ends after 2024-07-13"
    assert row("zero_version")["passes_loop_version_gate"], "0 is judged on the date today: it passes"
    assert not row("young")["passes_age_gate"] and row("unknown_age")["passes_age_gate"]
    assert not row("no_endpoints")["has_endpoints_seg1"] and not row("no_endpoints")["passes_window_criteria"]
    assert not row("thin_cgm")["passes_cgm_coverage_seg1"] and row("thin_cgm")["passes_cgm_coverage_seg2"]
    assert row("thin_cgm")["cbg_count_seg1"] == MIN_CBG_COUNT - 1
    assert not row("guardrail")["no_guardrail_violation_in_effect"] and row("guardrail")["guardrail_violations_in_effect"] == 2
    assert not row("guardrail")["in_transition_cohort"], "a violation in the settings in effect removes the window from the cohort"
    assert not row("no_carbs")["has_carb_data_seg1"] and row("no_carbs")["has_carb_data_seg2"]
    assert row("no_carbs")["in_transition_cohort"] and not row("no_carbs")["in_carb_cohort"]
    assert row("no_carbs")["carb_entries_seg1"] == 0, "a 200 g entry is implausible"
    print("PASS: each criterion on its own")

    # --- the best window among a user's passing windows ---
    assert not row("two_windows", 1)["passes_window_criteria"] and not row("two_windows", 1)["is_best_window"]
    assert row("two_windows", 2)["is_best_window"] and row("two_windows", 2)["in_transition_cohort"]
    assert not row("two_windows", 1)["in_transition_cohort"], \
        "the preset analyses use the same window: a rank-1 window that fails coverage is in no cohort"
    assert "in_preset_cohort" not in result.columns, "one window per user for the comparison and the preset analyses"
    print("PASS: best window")

    # --- the per-day coverage rule, beside the period rule ---
    assert row("clean")["days_covered_seg1"] == 14 and row("clean")["days_covered_seg2"] == 14
    assert row("clean")["passes_window_criteria_daily"] and row("clean")["in_transition_cohort_daily"]
    assert row("clean")["in_carb_cohort_daily"]
    assert row("day_short")["in_transition_cohort"], "the period rule admits a window with one thin day"
    assert row("day_short")["days_covered_seg1"] == 13, "200 readings is one under the day floor"
    assert not row("day_short")["passes_daily_cgm_coverage_seg1"] and row("day_short")["passes_daily_cgm_coverage_seg2"]
    assert not row("day_short")["passes_window_criteria_daily"] and not row("day_short")["in_transition_cohort_daily"]
    assert row("implausible_day")["days_covered_seg2"] == 13, "implausible readings do not cover a day"
    assert not row("implausible_day")["in_transition_cohort_daily"]
    assert row("guardrail")["days_covered_seg1"] == 0, "a user with no reading has no day covered"
    # two_windows: rank 1 fails the period rule and has a day with no reading; rank 2 has every day covered
    assert row("two_windows", 1)["days_covered_seg1"] == 13
    assert row("two_windows", 2)["is_best_window_daily"] and row("two_windows", 2)["in_transition_cohort_daily"]
    # a criterion can be NULL in the table (read as not passing), so the flags are compared to True
    assert not result.loc[~result["passes_window_criteria"].eq(True), "passes_window_criteria_daily"].eq(True).any(), \
        "the per-day rule adds to the period rule, it never admits a window the period rule refuses"
    print("PASS: per-day coverage rule")

    # --- the settings in effect are the criterion; the window-dated check is carried ---
    assert row("guardrail")["no_guardrail_violation"] and row("guardrail")["settings_records_in_effect"] == 1, \
        "the record written before the window is in no window-dated row, and is in effect"
    assert not row("dated_only")["no_guardrail_violation"] and row("dated_only")["guardrail_violations"] == 2
    assert row("dated_only")["no_guardrail_violation_in_effect"] and row("dated_only")["settings_records_in_effect"] == 0, \
        "a window with no record in the settings table passes"
    assert row("dated_only")["in_transition_cohort"], "the window-dated check is carried for comparison and not applied"
    assert row("clean")["no_guardrail_violation"] and row("clean")["no_guardrail_violation_in_effect"]
    print("PASS: settings in effect applied, window-dated check carried")

    # --- the two pump-settings sensitivity rules, each with its own best window ---
    no_criterion, record_required = "in_transition_cohort_no_settings_criterion", "in_transition_cohort_settings_record_required"
    assert row("clean")["has_settings_record_in_effect"] and row("clean")["settings_records_in_effect"] == 1
    assert row("clean")[no_criterion] and row("clean")[record_required], "a record with no violation is in all three cohorts"
    assert row("guardrail")["has_settings_record_in_effect"] and row("guardrail")[no_criterion], \
        "a window with a violation is in the cohort that does not read the settings"
    assert not row("guardrail")[record_required], "a violation is refused whether or not a record is required"
    assert not row("dated_only")["has_settings_record_in_effect"] and row("dated_only")["in_transition_cohort"]
    assert row("dated_only")[no_criterion] and not row("dated_only")[record_required], \
        "a window with no settings record is in the cohort and leaves when a record is required"
    assert not row("thin_cgm")[no_criterion] and not row("old_version")[no_criterion] and not row("young")[no_criterion], \
        "only the pump-settings criterion is dropped"
    # violation_then_clean: window 1 holds the violation, window 2 a record with none
    assert not row("violation_then_clean", 1)["in_transition_cohort"] and row("violation_then_clean", 2)["in_transition_cohort"]
    assert row("violation_then_clean", 1)["is_best_window_no_settings_criterion"] and row("violation_then_clean", 1)[no_criterion], \
        "with the settings not read, the user's best-ranked window is the window of the cohort"
    assert not row("violation_then_clean", 2)[no_criterion], "one window per user under each rule"
    assert row("violation_then_clean", 2)["is_best_window_settings_record_required"] and row("violation_then_clean", 2)[record_required]
    assert not row("violation_then_clean", 1)[record_required]
    assert not result.loc[~result["passes_window_criteria"].eq(True), "passes_window_criteria_settings_record_required"].eq(True).any(), \
        "requiring a record adds to the criterion, it never admits a window the criterion refuses"
    assert not result.loc[result["passes_window_criteria"].eq(True), "passes_window_criteria_no_settings_criterion"].ne(True).any(), \
        "every window of the criterion passes when the settings are not read"
    for rule in ("no_settings_criterion", "settings_record_required"):
        admitted = result[result[f"in_transition_cohort_{rule}"].eq(True)]
        assert admitted["_userId"].is_unique, f"{rule}: one window per user"
    print("PASS: pump-settings sensitivity rules")

    # --- diagnosis groups ---
    assert row("clean")["diagnosis_group"] == "type1" and row("clean")["is_primary_diagnosis"]
    assert row("lada_jaeb")["diagnosis_group"] == "type1 with LADA label" and row("lada_jaeb")["is_primary_diagnosis"]
    assert row("type2")["diagnosis_group"] == "type2" and not row("type2")["is_primary_diagnosis"]
    assert row("not_in_lookup")["diagnosis_group"] == "unknown" and not row("not_in_lookup")["is_primary_diagnosis"]
    assert row("type2")["in_transition_cohort"], "the diagnosis group is a column, never a filter"
    print("PASS: diagnosis groups")

    # --- the issued-vintage gate: 0 passes as a known version ---
    run(spark, output_table=OUTPUT_ISSUED_TABLE, segments_table=SEGMENTS_TABLE, endpoints_table=ENDPOINTS_TABLE,
        guardrails_table=GUARDRAILS_TABLE, carbs_table=CARBS_TABLE, diagnosis_table=DIAGNOSIS_TABLE,
        cbg_table=CBG_TABLE, settings_table=SETTINGS_TABLE, zero_version_is_missing=False)
    issued = read_test_output(spark, OUTPUT_ISSUED_TABLE).set_index(["_userId", "segment_rank"])
    assert issued.loc[("zero_version", 1)]["passes_loop_version_gate"], "0 < 3.4.0 as a known version"
    assert issued.loc[("no_version_late", 1)]["passes_loop_version_gate"] == False  # noqa: E712
    assert issued.loc[("clean", 1)]["in_transition_cohort"]
    print("PASS: issued-vintage version gate")

    print("\nAll export_transition_cohort tests passed.")
finally:
    teardown_test_tables(spark, *ALL_TABLES)
