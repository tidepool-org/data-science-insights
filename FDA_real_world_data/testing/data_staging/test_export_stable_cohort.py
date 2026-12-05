"""Unit test for export_stable_cohort.py (Databricks).

One stable segment per case: clean and JAEB-linked, thin CGM, no endpoints
row, under age, a guardrail violation (carried, not applied), no partner
identifier, absent from the diagnosis lookup, a type-2 user, a segment on
the Loop version at the limit, and two segments with no Loop version, one
ending before the date rule's cutoff and one on it. Every criterion and both
predicates are checked row by row.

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
from cohort_constants import MAX_LOOP_VERSION_INT, MIN_CBG_COUNT  # type: ignore # noqa: E402
from export_loop_user_records import build_jaeb_user_link  # type: ignore # noqa: E402
from export_stable_cohort import run  # type: ignore # noqa: E402
from staging_test_helpers import (  # noqa: E402
    TEST_SCHEMA, read_test_output, setup_settings_in_effect_table, setup_test_table, teardown_test_tables,
)

spark = SparkSession.builder.getOrCreate()

SEGMENTS_TABLE = f"{TEST_SCHEMA}._test_sc_segments"
ENDPOINTS_TABLE = f"{TEST_SCHEMA}._test_sc_endpoints"
GUARDRAILS_TABLE = f"{TEST_SCHEMA}._test_sc_guardrails"
DIAGNOSIS_TABLE = f"{TEST_SCHEMA}._test_sc_diagnosis"
JAEB_TABLE = f"{TEST_SCHEMA}._test_sc_jaeb"
BDDP_TABLE = f"{TEST_SCHEMA}._test_sc_bddp"
LINK_TABLE = f"{TEST_SCHEMA}._test_sc_jaeb_user_link"
OUTPUT_TABLE = f"{TEST_SCHEMA}._test_sc_output"
SETTINGS_TABLE = f"{TEST_SCHEMA}._test_sc_settings"
ALL_TABLES = [SEGMENTS_TABLE, ENDPOINTS_TABLE, GUARDRAILS_TABLE, DIAGNOSIS_TABLE, JAEB_TABLE, BDDP_TABLE, LINK_TABLE, OUTPUT_TABLE,
              SETTINGS_TABLE]

START, END = date(2024, 7, 1), date(2024, 7, 14)
# A version below the limit for every case that is not about the version gate.
VERSION_BELOW_LIMIT = MAX_LOOP_VERSION_INT - 2_000
# The date rule keeps a segment with no version when it ends before 2024-07-13 (MAX_SEG2_END_DATE).
EARLY_START, EARLY_END = date(2024, 6, 29), date(2024, 7, 12)
LATE_START, LATE_END = date(2024, 6, 30), date(2024, 7, 13)
USERS = ("clean", "thin_cgm", "no_endpoints", "young", "guardrail", "no_jaeb", "not_in_lookup", "type2",
         "version_at_limit", "no_version_early", "no_version_late")
SEGMENT_VERSION = {"version_at_limit": MAX_LOOP_VERSION_INT, "no_version_early": None, "no_version_late": None}
SEGMENT_DATES = {"no_version_early": (EARLY_START, EARLY_END), "no_version_late": (LATE_START, LATE_END)}

SEGMENT_SCHEMA = ("_userId STRING, segment_start DATE, segment_end DATE, first_ab_day DATE, days_since_first_ab INT, "
                  "gender STRING, age_years DOUBLE, years_lwd DOUBLE, max_loop_version_int INT, "
                  "period_number INT, candidate_periods INT")
segment_rows = [(u, *SEGMENT_DATES.get(u, (START, END)), date(2024, 6, 1), 30, "M", 5.0 if u == "young" else 40.0, 10.0,
                 SEGMENT_VERSION.get(u, VERSION_BELOW_LIMIT), 1, 3) for u in USERS]
endpoint_rows = [(u, "stable_autobolus", MIN_CBG_COUNT - 1 if u == "thin_cgm" else MIN_CBG_COUNT)
                 for u in USERS if u != "no_endpoints"]
guardrail_rows = [{"_userId": "guardrail", "segment_start": str(START), "violation_count": "1"}]
diagnosis_rows = [
    {"_userId": u, "diagnosis_patients": "type2" if u == "type2" else "type1", "diagnosis_seagull": None,
     "is_jaeb": u == "clean", "is_lada": False, "diagnosis_type": "type2" if u == "type2" else "type1"}
    for u in USERS if u != "not_in_lookup"
]
jaeb_rows = [{"uploadID": f"upload_{u}", "PtID": f"pt_{u}"} for u in USERS if u != "no_jaeb"]
bddp_rows = [{"_userId": u, "uploadID": f"upload_{u}"} for u in USERS]

try:
    spark.createDataFrame(segment_rows, SEGMENT_SCHEMA).write.mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(SEGMENTS_TABLE)
    spark.createDataFrame(endpoint_rows, "_userId STRING, segment STRING, cbg_count INT").write.mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(ENDPOINTS_TABLE)
    setup_test_table(spark, GUARDRAILS_TABLE, guardrail_rows)
    setup_test_table(spark, DIAGNOSIS_TABLE, diagnosis_rows)
    setup_test_table(spark, JAEB_TABLE, jaeb_rows)
    setup_test_table(spark, BDDP_TABLE, bddp_rows)
    # The link table the cohort table reads, built by the real script from this test's raw
    # table and partner table (export_loop_user_records.py), forced so every run rewrites it.
    build_jaeb_user_link(spark, output_table=LINK_TABLE, input_table=BDDP_TABLE, jaeb_table=JAEB_TABLE, force=True)
    # The settings in effect. "guardrail" has a violating record written a month before the period
    # and never replaced, so it is in effect throughout; "clean" has a record within the guardrails;
    # "type2" had a violating record that was replaced before the period began; the rest have none.
    setup_settings_in_effect_table(spark, SETTINGS_TABLE, [
        ("guardrail", date(2024, 6, 1), date(9999, 12, 31), 1),
        ("clean", date(2024, 6, 1), date(9999, 12, 31), 0),
        ("type2", date(2024, 5, 1), date(2024, 6, 15), 2),
        ("type2", date(2024, 6, 15), date(9999, 12, 31), 0),
    ])

    run(spark, output_table=OUTPUT_TABLE, segments_table=SEGMENTS_TABLE, endpoints_table=ENDPOINTS_TABLE,
        guardrails_table=GUARDRAILS_TABLE, diagnosis_table=DIAGNOSIS_TABLE, jaeb_link_table=LINK_TABLE,
        settings_table=SETTINGS_TABLE)
    result = read_test_output(spark, OUTPUT_TABLE)
    assert len(result) == len(USERS), "one row per stable segment"
    by_user = result.set_index("_userId")

    clean = by_user.loc["clean"]
    assert clean["in_stable_cohort"] and clean["in_jaeb_cohort"] and clean["jaeb_pt_id"] == "pt_clean"
    assert clean["diagnosis_group"] == "type1" and clean["is_primary_diagnosis"]
    assert not by_user.loc["thin_cgm"]["passes_cgm_coverage"] and not by_user.loc["thin_cgm"]["in_stable_cohort"]
    assert not by_user.loc["no_endpoints"]["has_endpoints"] and not by_user.loc["no_endpoints"]["in_stable_cohort"]
    assert not by_user.loc["young"]["passes_age_gate"] and not by_user.loc["young"]["in_stable_cohort"]
    guardrail = by_user.loc["guardrail"]
    assert not guardrail["no_guardrail_violation"] and guardrail["guardrail_violations"] == 1
    assert not guardrail["no_guardrail_violation_in_effect"] and guardrail["guardrail_violations_in_effect"] == 1, \
        "a violating record written before the period and still in effect counts"
    assert not guardrail["in_stable_cohort"] and not guardrail["in_jaeb_cohort"], \
        "the guardrail criterion is applied to the stable cohort (2026-12-03)"
    assert clean["settings_records_in_effect"] == 1 and clean["no_guardrail_violation_in_effect"]
    assert by_user.loc["type2"]["no_guardrail_violation_in_effect"], "a violating record replaced before the period does not count"
    assert by_user.loc["thin_cgm"]["settings_records_in_effect"] == 0 and by_user.loc["thin_cgm"]["no_guardrail_violation_in_effect"], \
        "a period with no settings record in effect passes"
    no_jaeb = by_user.loc["no_jaeb"]
    assert no_jaeb["in_stable_cohort"] and not no_jaeb["is_jaeb_linked"] and not no_jaeb["in_jaeb_cohort"]
    assert by_user.loc["not_in_lookup"]["diagnosis_group"] == "unknown"
    assert by_user.loc["type2"]["diagnosis_group"] == "type2" and by_user.loc["type2"]["in_stable_cohort"], \
        "the diagnosis group is a column, never a filter"
    assert clean["passes_loop_version_gate"], "a known version below the limit passes"
    at_limit = by_user.loc["version_at_limit"]
    assert not at_limit["passes_loop_version_gate"] and not at_limit["in_stable_cohort"] and not at_limit["in_jaeb_cohort"], \
        "a segment whose highest version is the limit itself fails the gate"
    early, late = by_user.loc["no_version_early"], by_user.loc["no_version_late"]
    assert early["passes_loop_version_gate"] and early["in_stable_cohort"], \
        "no version and ending before the cutoff: kept by the date rule"
    assert not late["passes_loop_version_gate"] and not late["in_stable_cohort"], \
        "no version and ending on the cutoff: not kept"
    print("PASS: stable cohort criteria and predicates")

    print("\nAll export_stable_cohort tests passed.")
finally:
    teardown_test_tables(spark, *ALL_TABLES)
