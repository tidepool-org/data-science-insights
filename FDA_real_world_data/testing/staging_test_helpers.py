"""
Reusable test helpers for FDA 510(k) data staging query tests.
Run on Databricks with access to dev.fda_510k_rwd.
"""

from datetime import timedelta

import pandas as pd

TEST_SCHEMA = "dev.fda_510k_rwd"


def setup_test_table(spark, table_name, rows):
    """Write test rows to a Unity Catalog table."""
    df = pd.DataFrame(rows)
    spark.createDataFrame(df).write.mode("overwrite").saveAsTable(table_name)
    print(f"Setup: wrote {len(rows)} rows to {table_name}")


def teardown_test_tables(spark, *table_names):
    """Drop test tables."""
    for t in table_names:
        spark.sql(f"DROP TABLE IF EXISTS {t}")
        print(f"Teardown: dropped {t}")


def read_test_output(spark, table_name):
    """Read a test output table into a pandas DataFrame."""
    return spark.table(table_name).toPandas()


def assert_row_count(df, expected, label=""):
    """Assert exact row count."""
    actual = len(df)
    assert actual == expected, f"{label}: expected {expected} rows, got {actual}"
    print(f"PASS: {label} — row count = {expected}")


def assert_column_values(df, column, expected_values, label=""):
    """Assert that a column contains exactly the expected values (order-insensitive, NULL-aware)."""
    actual = sorted(df[column].dropna().tolist())
    expected = sorted([v for v in expected_values if v is not None])
    assert actual == expected, f"{label}: expected {expected}, got {actual}"

    actual_nulls = int(df[column].isna().sum())
    expected_nulls = sum(1 for v in expected_values if v is None)
    assert actual_nulls == expected_nulls, (
        f"{label}: expected {expected_nulls} NULLs, got {actual_nulls}"
    )
    print(f"PASS: {label}")


def make_loop_recs(user_id, start_date, n_days, dosing_mode,
                   autobolus_count=10, temp_basal_count=10, loop_version="3.2.0"):
    """Generate per-day rows matching the loop_recommendations schema (the day
    projection of export_loop_recommendations.py).

    One row per (user, day). An autobolus day carries `autobolus_count`
    automated boluses and no temporary basal; a temp-basal day carries
    `temp_basal_count` temporary basals and no automated bolus. Each dose is
    credited to the decision-match rule only, every other rule's column is 0,
    and the two day flags follow the projection's own threshold, so a consumer
    reading is_autobolus_day / is_temp_basal_day sees what the projection
    would write. The staging directory must be on sys.path (every staging test
    puts it there before importing this module).

    Args:
        user_id: _userId value
        start_date: first day (date object)
        n_days: number of days to generate
        dosing_mode: "autobolus" or "temp_basal"
        autobolus_count: automated boluses per day when dosing_mode="autobolus"
        temp_basal_count: temporary basals per day when dosing_mode="temp_basal"
        loop_version: string like "3.2.0"
    """
    from export_loop_recommendations import AUTOBOLUS_DAY_MIN_BOLUSES, BASAL_TAGS, BOLUS_TAGS

    if dosing_mode not in ("autobolus", "temp_basal"):
        raise ValueError(f"dosing_mode must be 'autobolus' or 'temp_basal', got {dosing_mode!r}")

    parts = (loop_version.split(".") + ["0", "0", "0"])[:3]
    version_int = int(parts[0]) * 1_000_000 + int(parts[1]) * 1_000 + int(parts[2])

    is_ab = dosing_mode == "autobolus"
    boluses = autobolus_count if is_ab else 0
    basals = 0 if is_ab else temp_basal_count

    rows = []
    for d in range(n_days):
        day = start_date + timedelta(days=d)
        row = {"_userId": user_id, "day": day, "automated_boluses": boluses, "temp_basals": basals}
        row.update({f"boluses_{tag}": boluses if tag == "decision_match" else 0 for tag in BOLUS_TAGS})
        row.update({f"basals_{tag}": basals if tag == "decision_match" else 0 for tag in BASAL_TAGS})
        row.update({
            "loop_version": loop_version,
            "version_int": version_int,
            "is_autobolus_day": int(boluses >= AUTOBOLUS_DAY_MIN_BOLUSES),
            "is_temp_basal_day": int(boluses < AUTOBOLUS_DAY_MIN_BOLUSES and basals > 0),
        })
        rows.append(row)
    return rows


SETTINGS_IN_EFFECT_SCHEMA = ("_userId STRING, settings_time TIMESTAMP, effect_start DATE, effect_end DATE, "
                             "violation_count BIGINT, violations STRING")


def setup_settings_in_effect_table(spark, table_name, records=()):
    """Write a pump_settings_in_effect table for a test (export_pump_settings_in_effect.py).

    `records` is a list of (user, effect_start, effect_end, violation_count): one pump-settings
    record each, in effect from the first date to the last, both included. An empty list gives
    a table with no record, under which every unit passes the guardrail criterion.
    """
    from datetime import datetime
    rows = [(user, datetime(start.year, start.month, start.day, 8), start, end, int(violations), None)
            for user, start, end, violations in records]
    spark.createDataFrame(rows, SETTINGS_IN_EFFECT_SCHEMA).write.mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(table_name)
    print(f"Setup: wrote {len(rows)} settings record(s) to {table_name}")
