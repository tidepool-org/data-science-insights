"""
Unit test for export_autobolus_durability.py.

Tests: All users appear with auditable flags — adoption detection via 3-day
rolling window, 56-day min followup, final 28-day period classification,
age eligibility, and demographics join. Then the dosing-coverage switch:
min_coverage is 0.80 by default (MC, 2026-10-30), with 0.70 and 0.90 as
sensitivity builds.

Run on Databricks.
"""

import sys
from datetime import date

from pyspark.sql import SparkSession  # type: ignore

import os
try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/data_staging"
sys.path.insert(0, os.path.join(_here, "..", "..", "data_staging"))
sys.path.insert(0, os.path.join(_here, ".."))
from export_autobolus_durability import run  # type: ignore # noqa: E402
from export_loop_user_records import build_jaeb_user_link  # type: ignore # noqa: E402
from staging_test_helpers import (  # noqa: E402
    TEST_SCHEMA,
    assert_row_count,
    make_loop_recs,
    read_test_output,
    setup_settings_in_effect_table,
    setup_test_table,
    teardown_test_tables,
)

spark = SparkSession.builder.getOrCreate()

# --- Table names ---
RECS_TABLE = f"{TEST_SCHEMA}._test_dur_recs"
DATES_TABLE = f"{TEST_SCHEMA}._test_dur_dates"
GENDER_TABLE = f"{TEST_SCHEMA}._test_dur_gender"
OUTPUT_TABLE = f"{TEST_SCHEMA}._test_dur_output"
SETTINGS_TABLE = f"{TEST_SCHEMA}._test_dur_settings"
COV_RECS_TABLE = f"{TEST_SCHEMA}._test_dur_cov_recs"
COV_OUTPUT_TABLE = f"{TEST_SCHEMA}._test_dur_cov_output"

DIAGNOSIS_TABLE = f"{TEST_SCHEMA}._test_dur_diagnosis"
JAEB_TABLE = f"{TEST_SCHEMA}._test_dur_jaeb"
BDDP_TABLE = f"{TEST_SCHEMA}._test_dur_bddp"
LINK_TABLE = f"{TEST_SCHEMA}._test_dur_jaeb_user_link"

ALL_TABLES = [RECS_TABLE, DATES_TABLE, GENDER_TABLE, OUTPUT_TABLE, SETTINGS_TABLE,
              COV_RECS_TABLE, COV_OUTPUT_TABLE, DIAGNOSIS_TABLE, JAEB_TABLE, BDDP_TABLE, LINK_TABLE]

# --- Test data ---
# user_continues (age 30): 60 days all-AB.
#   Adoption triggers on day 2 (3 consecutive days >=80% AB), adoption_date = day 0.
#   last_day = day 59, days_post_adoption = 59 >= 56. Final 28 days all AB -> not discontinued.
# user_discontinues (age 30): 3 days AB + 57 days TB.
#   Adoption triggers, then all temp basal. Final 28-day period AB% ~ 0 -> discontinued.
# user_short_followup (age 30): 30 days all-AB. days_post_adoption < 56.
# user_child (age 5): same data as user_continues, but dob makes age < 6.
# user_age_six (age exactly 6.0): boundary check — should be age-eligible (>= 6).
# user_dropoff_sustained (age 30): 60 dense AB days, then one sparse data
#   point ~40 days later. Pre-dropoff window = all AB → user vanished while
#   AB-heavy; censored as sustained (had_terminal_dropoff=True but
#   is_discontinued=0).
# user_dropoff_disc (age 30): 3 AB days then 57 TB days (still adopted via the
#   3-day rolling window), then one sparse data point ~40 days later. Pre-
#   dropoff window = all TB → had already deactivated AB before going dark.
#   had_terminal_dropoff=True AND is_discontinued=1.
recs_rows = (
    make_loop_recs("user_continues", date(2025, 1, 1), n_days=60, dosing_mode="autobolus")
    + make_loop_recs("user_discontinues", date(2025, 1, 1), n_days=3, dosing_mode="autobolus")
    + make_loop_recs("user_discontinues", date(2025, 1, 4), n_days=57, dosing_mode="temp_basal")
    + make_loop_recs("user_short_followup", date(2025, 1, 1), n_days=30, dosing_mode="autobolus")
    + make_loop_recs("user_child", date(2025, 1, 1), n_days=60, dosing_mode="autobolus")
    + make_loop_recs("user_age_six", date(2025, 1, 1), n_days=60, dosing_mode="autobolus")
    + make_loop_recs("user_dropoff_sustained", date(2025, 1, 1), n_days=60, dosing_mode="autobolus")
    + make_loop_recs("user_dropoff_sustained", date(2025, 4, 10), n_days=1, dosing_mode="autobolus")
    + make_loop_recs("user_dropoff_disc", date(2025, 1, 1), n_days=3, dosing_mode="autobolus")
    + make_loop_recs("user_dropoff_disc", date(2025, 1, 4), n_days=57, dosing_mode="temp_basal")
    + make_loop_recs("user_dropoff_disc", date(2025, 4, 10), n_days=1, dosing_mode="temp_basal")
    # The Loop version gate (2026-12-03): only days that pass it are read.
    # user_new_version: 60 AB days, all on Loop 3.4.0 → no day is read; the row stays, nothing is adopted.
    + make_loop_recs("user_new_version", date(2025, 1, 1), n_days=60, dosing_mode="autobolus", loop_version="3.4.0")
    # user_upgrades: 60 AB days on 3.2.0, then 40 temp-basal days on 3.4.0 → the user's data ends at the
    # upgrade, so the final period is the last 28 AB days and the user is sustained, not discontinued.
    + make_loop_recs("user_upgrades", date(2025, 1, 1), n_days=60, dosing_mode="autobolus")
    + make_loop_recs("user_upgrades", date(2025, 3, 2), n_days=40, dosing_mode="temp_basal", loop_version="3.4.0")
)

# Coverage switch users (own table; the dates and gender tables are reused,
# and these users are absent from them). Both are all-AB from 2025-01-01,
# then have one AB day on 2025-03-29 after a gap, so the final 28 days
# (2025-03-02..03-29) hold 22 or 23 days with data: 0.786 and 0.821 of 28.
# A final window below min_coverage sends the user down the
# terminal-dropoff path, anchored at the last day of the dense run.
# user_cov22: dense to 2025-03-22. Read directly at 0.70; dropoff at 0.80
#   (the default) and 0.90.
# user_cov23: dense to 2025-03-23. Read directly at 0.70 and 0.80; dropoff
#   at 0.90.
coverage_rows = (
    make_loop_recs("user_cov22", date(2025, 1, 1), n_days=81, dosing_mode="autobolus")
    + make_loop_recs("user_cov22", date(2025, 3, 29), n_days=1, dosing_mode="autobolus")
    + make_loop_recs("user_cov23", date(2025, 1, 1), n_days=82, dosing_mode="autobolus")
    + make_loop_recs("user_cov23", date(2025, 3, 29), n_days=1, dosing_mode="autobolus")
)

# min_coverage passed to run() (None = the default) → expected
# (had_terminal_dropoff, effective_last_day) per user.
coverage_cases = [
    (0.70, {"user_cov22": (False, date(2025, 3, 29)), "user_cov23": (False, date(2025, 3, 29))}),
    (None, {"user_cov22": (True, date(2025, 3, 22)), "user_cov23": (False, date(2025, 3, 29))}),
    (0.90, {"user_cov22": (True, date(2025, 3, 22)), "user_cov23": (True, date(2025, 3, 23))}),
]

dates_rows = [
    {"userid": "user_continues", "dob": date(1995, 1, 1), "diagnosis_date": date(2010, 1, 1)},
    {"userid": "user_discontinues", "dob": date(1995, 1, 1), "diagnosis_date": date(2010, 1, 1)},
    {"userid": "user_short_followup", "dob": date(1995, 1, 1), "diagnosis_date": date(2010, 1, 1)},
    {"userid": "user_child", "dob": date(2020, 1, 1), "diagnosis_date": date(2023, 1, 1)},
    {"userid": "user_age_six", "dob": date(2019, 1, 1), "diagnosis_date": date(2023, 1, 1)},
    {"userid": "user_dropoff_sustained", "dob": date(1995, 1, 1), "diagnosis_date": date(2010, 1, 1)},
    {"userid": "user_dropoff_disc", "dob": date(1995, 1, 1), "diagnosis_date": date(2010, 1, 1)},
]

gender_rows = [
    {"userid": "user_continues", "gender": "F"},
    {"userid": "user_discontinues", "gender": "M"},
    {"userid": "user_short_followup", "gender": "F"},
    {"userid": "user_child", "gender": "M"},
    {"userid": "user_age_six", "gender": "F"},
    {"userid": "user_dropoff_sustained", "gender": "M"},
    {"userid": "user_dropoff_disc", "gender": "F"},
]

# The cohort columns (2026-11-05): the diagnosis group from a lookup with
# one LADA-labelled JAEB member and one type-2 user, and the JAEB linkage
# through the upload id, with one PtID shared by two users (the lower user
# id keeps it) and one user absent from the link.
diagnosis_rows = [
    {"_userId": "user_continues", "diagnosis_patients": "type1", "diagnosis_seagull": None,
     "is_jaeb": False, "is_lada": False, "diagnosis_type": "type1"},
    {"_userId": "user_discontinues", "diagnosis_patients": "LADA", "diagnosis_seagull": None,
     "is_jaeb": True, "is_lada": True, "diagnosis_type": "type1"},
    {"_userId": "user_short_followup", "diagnosis_patients": "type2", "diagnosis_seagull": None,
     "is_jaeb": False, "is_lada": False, "diagnosis_type": "type2"},
    {"_userId": "user_child", "diagnosis_patients": None, "diagnosis_seagull": "type1",
     "is_jaeb": False, "is_lada": False, "diagnosis_type": "type1"},
    {"_userId": "user_age_six", "diagnosis_patients": "type1", "diagnosis_seagull": None,
     "is_jaeb": False, "is_lada": False, "diagnosis_type": "type1"},
    {"_userId": "user_dropoff_sustained", "diagnosis_patients": "type1", "diagnosis_seagull": None,
     "is_jaeb": False, "is_lada": False, "diagnosis_type": "type1"},
    # user_dropoff_disc is absent from the lookup: group unknown
]
jaeb_rows = [
    {"uploadID": "upload_continues", "PtID": "pt_1"},
    {"uploadID": "upload_discontinues", "PtID": "pt_2"},
    {"uploadID": "upload_child", "PtID": "pt_2"},       # shared PtID: user_child sorts first and keeps it
    {"uploadID": "upload_age_six", "PtID": "pt_3"},
]
bddp_rows = [
    {"_userId": "user_continues", "uploadID": "upload_continues"},
    {"_userId": "user_discontinues", "uploadID": "upload_discontinues"},
    {"_userId": "user_child", "uploadID": "upload_child"},
    {"_userId": "user_age_six", "uploadID": "upload_age_six"},
    {"_userId": "user_short_followup", "uploadID": "upload_unlinked"},
]

# --- Run test ---
try:
    setup_test_table(spark, RECS_TABLE, recs_rows)
    setup_test_table(spark, DATES_TABLE, dates_rows)
    setup_test_table(spark, GENDER_TABLE, gender_rows)
    setup_test_table(spark, DIAGNOSIS_TABLE, diagnosis_rows)
    setup_test_table(spark, JAEB_TABLE, jaeb_rows)
    setup_test_table(spark, BDDP_TABLE, bddp_rows)
    # The link table the cohort table reads, built by the real script from this test's raw
    # table and partner table (export_loop_user_records.py), forced so every run rewrites it.
    build_jaeb_user_link(spark, output_table=LINK_TABLE, input_table=BDDP_TABLE, jaeb_table=JAEB_TABLE, force=True)
    # No pump-settings record in this test: every day passes the guardrail criterion, so the cases
    # below are about adoption, follow-up, and the version gate alone. The day-level rule itself is
    # tested in test_export_pump_settings_in_effect.py and test_export_ab_day_cohort.py.
    setup_settings_in_effect_table(spark, SETTINGS_TABLE)

    run(
        spark,
        output_table=OUTPUT_TABLE,
        loop_recommendations_table=RECS_TABLE,
        user_dates_table=DATES_TABLE,
        user_gender_table=GENDER_TABLE,
        diagnosis_table=DIAGNOSIS_TABLE,
        jaeb_link_table=LINK_TABLE,
        settings_table=SETTINGS_TABLE,
    )

    result = read_test_output(spark, OUTPUT_TABLE)

    # --- The cohort columns of 2026-11-05 ---
    by_user = result.set_index("_userId")
    assert by_user.loc["user_continues", "diagnosis_group"] == "type1"
    assert by_user.loc["user_discontinues", "diagnosis_group"] == "type1 with LADA label"
    assert by_user.loc["user_short_followup", "diagnosis_group"] == "type2"
    assert by_user.loc["user_dropoff_disc", "diagnosis_group"] == "unknown", "absent from the lookup"
    assert bool(by_user.loc["user_discontinues", "is_primary_diagnosis"])
    assert not bool(by_user.loc["user_short_followup", "is_primary_diagnosis"])
    assert by_user.loc["user_continues", "jaeb_pt_id"] == "pt_1"
    assert by_user.loc["user_child", "jaeb_pt_id"] == "pt_2", "the lower user id keeps a shared PtID"
    assert not bool(by_user.loc["user_discontinues", "is_jaeb_linked"]), "its PtID went to the lower user id"
    assert not bool(by_user.loc["user_short_followup", "is_jaeb_linked"]), "an upload id with no PtID"
    # --- The Loop version gate on the days read (2026-12-03) ---
    new_version = by_user.loc["user_new_version"]
    assert not bool(new_version["has_version_eligible_days"]), "every day is on the limit version: none is read"
    assert not bool(new_version["is_adopted"]) and not bool(new_version["in_durability_cohort"])
    upgrades = by_user.loc["user_upgrades"]
    assert bool(upgrades["has_version_eligible_days"]) and bool(upgrades["is_adopted"])
    assert str(upgrades["last_day"]) == "2025-03-01", f"the data ends at the upgrade, got {upgrades['last_day']}"
    assert int(upgrades["is_discontinued"]) == 0, "the temp-basal days after the upgrade are not read"
    assert bool(upgrades["in_durability_cohort"])
    assert bool(by_user.loc["user_continues", "has_version_eligible_days"])
    print("PASS: only days that pass the Loop version gate are read")

    for user, row in by_user.iterrows():
        expected = bool(row["is_adopted"] and row["has_min_followup"] and row["has_final_coverage"] and row["is_age_eligible"])
        assert bool(row["in_durability_cohort"]) == expected, (user, "in_durability_cohort")
        assert bool(row["in_jaeb_cohort"]) == (expected and bool(row["is_jaeb_linked"])), (user, "in_jaeb_cohort")
        if row["is_adopted"]:
            assert row["days_to_adoption"] == (row["adoption_date"] - row["first_day"]).days, (user, "days_to_adoption")
    print("PASS: diagnosis group, JAEB linkage, days to adoption, and the cohort predicates")

    # 1. All 9 users appear (a user with no day under the version limit keeps a row)
    assert_row_count(result, 9, "all users in output")
    user_ids = set(result["_userId"].tolist())
    assert user_ids == {
        "user_continues",
        "user_discontinues",
        "user_short_followup",
        "user_child",
        "user_age_six",
        "user_dropoff_sustained",
        "user_dropoff_disc",
        "user_new_version",
        "user_upgrades",
    }, f"expected all 9 users, got {user_ids}"
    print("PASS: all 9 users in output")

    # 2. user_continues: adopted, sufficient followup, not discontinued
    cont = result[result["_userId"] == "user_continues"].iloc[0]
    assert cont["is_adopted"], "user_continues should be adopted"
    assert cont["has_min_followup"], "user_continues should have min followup"
    assert cont["has_final_coverage"], "user_continues should have final coverage"
    assert cont["is_age_eligible"], "user_continues should be age eligible"
    assert int(cont["is_discontinued"]) == 0, "user_continues should not be discontinued"
    assert float(cont["final_autobolus_pct"]) > 0.9, "final_autobolus_pct should be ~1.0"
    print("PASS: user_continues — all flags TRUE, not discontinued")

    # 3. user_discontinues: adopted, sufficient followup, discontinued
    disc = result[result["_userId"] == "user_discontinues"].iloc[0]
    assert disc["is_adopted"]
    assert disc["has_min_followup"]
    assert int(disc["is_discontinued"]) == 1, "user_discontinues should be discontinued"
    assert float(disc["final_autobolus_pct"]) < 0.1, "final_autobolus_pct should be ~0.0"
    print("PASS: user_discontinues — adopted, discontinued, low final AB%")

    # 4. user_short_followup: adopted but insufficient followup
    short = result[result["_userId"] == "user_short_followup"].iloc[0]
    assert short["is_adopted"]
    assert not short["has_min_followup"], "user_short_followup should not have min followup"
    print(f"PASS: user_short_followup — adopted, has_min_followup=False (days={short['days_post_adoption']})")

    # 5. user_child: adopted but not age eligible (age 5, < 6)
    child = result[result["_userId"] == "user_child"].iloc[0]
    assert child["is_adopted"]
    assert not child["is_age_eligible"], "user_child should not be age eligible"
    assert float(child["age_at_adoption"]) < 6, f"user_child age should be < 6, got {child['age_at_adoption']}"
    print("PASS: user_child — adopted, is_age_eligible=False")

    # 6. user_age_six: age exactly 6.0 — boundary, should be eligible (>= 6)
    six = result[result["_userId"] == "user_age_six"].iloc[0]
    assert six["is_adopted"]
    assert six["is_age_eligible"], (
        f"user_age_six should be age eligible at age={six['age_at_adoption']}"
    )
    assert float(six["age_at_adoption"]) == 6.0, (
        f"user_age_six age should be 6.0, got {six['age_at_adoption']}"
    )
    print("PASS: user_age_six — boundary age 6.0, is_age_eligible=True")

    # 7. user_dropoff_sustained: terminal dropoff but pre-dropoff window
    #    was all AB → censored as sustained, NOT discontinued.
    drop_s = result[result["_userId"] == "user_dropoff_sustained"].iloc[0]
    assert drop_s["is_adopted"]
    assert drop_s["has_min_followup"]
    assert drop_s["had_terminal_dropoff"], "should have terminal dropoff"
    assert drop_s["has_final_coverage"], "should pass has_final_coverage via dropoff"
    assert int(drop_s["is_discontinued"]) == 0, (
        "user_dropoff_sustained should NOT be discontinued (pre-dropoff was all AB)"
    )
    assert float(drop_s["pre_dropoff_ab_pct"]) > 0.99, (
        f"pre_dropoff_ab_pct should be ~1.0, got {drop_s['pre_dropoff_ab_pct']}"
    )
    print("PASS: user_dropoff_sustained — dropoff with high pre-dropoff AB% censored as sustained")

    # 8. user_dropoff_disc: terminal dropoff with low pre-dropoff AB% →
    #    discontinued (had deactivated AB before vanishing).
    drop_d = result[result["_userId"] == "user_dropoff_disc"].iloc[0]
    assert drop_d["is_adopted"]
    assert drop_d["has_min_followup"]
    assert drop_d["had_terminal_dropoff"], "should have terminal dropoff"
    assert drop_d["has_final_coverage"], "should pass has_final_coverage via dropoff"
    assert int(drop_d["is_discontinued"]) == 1, (
        "user_dropoff_disc should be discontinued (pre-dropoff was all TB)"
    )
    assert float(drop_d["pre_dropoff_ab_pct"]) < 0.01, (
        f"pre_dropoff_ab_pct should be ~0.0, got {drop_d['pre_dropoff_ab_pct']}"
    )
    print("PASS: user_dropoff_disc — dropoff with low pre-dropoff AB% classified as discontinued")

    # 9. Demographics joined for all
    assert cont["gender"] == "F", f"user_continues gender should be F"
    assert disc["gender"] == "M", f"user_discontinues gender should be M"
    print("PASS: demographics joined correctly")

    # 10. Coverage switch: the final window's share of days with data
    #     against min_coverage decides the path; the default is 0.80.
    setup_test_table(spark, COV_RECS_TABLE, coverage_rows)
    for min_coverage, expected in coverage_cases:
        threshold = {} if min_coverage is None else {"min_coverage": min_coverage}
        run(
            spark,
            output_table=COV_OUTPUT_TABLE,
            loop_recommendations_table=COV_RECS_TABLE,
            user_dates_table=DATES_TABLE,
            user_gender_table=GENDER_TABLE,
            jaeb_link_table=LINK_TABLE,
            settings_table=SETTINGS_TABLE,
            **threshold,
        )
        cov = read_test_output(spark, COV_OUTPUT_TABLE).set_index("_userId")
        label = "the default (0.80)" if min_coverage is None else min_coverage
        assert float(cov.loc["user_cov22", "final_period_coverage"]) == 0.786
        assert float(cov.loc["user_cov23", "final_period_coverage"]) == 0.821
        for user_id, (dropoff, effective_last_day) in expected.items():
            row = cov.loc[user_id]
            assert bool(row["had_terminal_dropoff"]) == dropoff, (
                f"{user_id} at {label}: had_terminal_dropoff should be {dropoff}"
            )
            assert str(row["effective_last_day"])[:10] == effective_last_day.isoformat(), (
                f"{user_id} at {label}: effective_last_day {row['effective_last_day']}, "
                f"expected {effective_last_day}"
            )
            assert row["has_final_coverage"], f"{user_id} at {label}: should be classifiable"
            assert int(row["is_discontinued"]) == 0, f"{user_id} at {label}: all AB, sustained"
        print(f"PASS: coverage switch at {label}")

    print("\nAll tests passed.")

finally:
    teardown_test_tables(spark, *ALL_TABLES)
