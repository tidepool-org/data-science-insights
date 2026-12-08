"""Unit test for export_transition_insulin_cohort.py (Databricks).

One window per case. Every window runs 2024-01-01 to 2024-01-28 unless the
case says otherwise: period 1 is 2024-01-01 to 2024-01-14 and period 2 is
2024-01-15 to 2024-01-28. The insulin_type_by_day input is built by hand with
the columns of the staging contract (2026-12-05). Every expectation below is
computed by hand from the rule and checked row by row.

What each case pins:

  confirmed              one brand on two days of period 1 and three of
                         period 2: confirmed, the counts are days, the class
                         is set, and the window is in the population.
  confirmed_outside      the same rule with in_transition_cohort false:
                         confirmed and not in the population.
  no_period_1            single-brand days in period 2 only: not confirmed,
                         though the window has one brand.
  no_period_2            single-brand days in period 1 only: not confirmed.
  no_brand               no branded day at all: not confirmed, counts zero,
                         window_brands NULL.
  two_brands             one brand in period 1 and another in period 2:
                         multiple, and window_brands is sorted.
  both_rapid_acting      Novolog in period 1 and Humalog in period 2, the two
                         rapid-acting brands: confirmed in the rapid-acting
                         class under the label of neither brand, in the
                         population (MC, 2026-12-08).
  both_rapid_one_period  Novolog and Humalog in period 1 and no single-brand
                         day in period 2: not confirmed, not multiple.
  two_ultra_rapid        Fiasp in period 1 and Lyumjev in period 2, two brands
                         of one class that are categories of their own:
                         multiple.
  rapid_and_not_on_label Novolog and the brand not on the labeling: multiple.
  two_brands_one_period  two brands in period 1 and no single-brand day in
                         period 2: multiple takes precedence over not
                         confirmed.
  mixed_day              one brand on the single-brand days of both periods
                         and a two-brand day whose leading brand is another:
                         confirmed on the single-brand days' brand, the
                         two-brand day counted in multiple_brand_days.
  mixed_day_only         period 2 holds a two-brand day and no single-brand
                         day: not confirmed (a two-brand day does not stand
                         in for a single-brand day).
  edges                  days on the last day of period 1 and the first day
                         of period 2 land one in each period; days of another
                         brand on the day before the window and the day after
                         it do not count (counted, they would make the window
                         multiple).
  window_ends            days on the first day of period 1 and the last day
                         of period 2 count: both ends of the window are
                         included.
  not_on_label           the brand not on the proposed labeling: confirmed,
                         its own class, in the population.
  two_windows            two windows of one user, each with its own row, its
                         own days, and its own verdict.
  type2                  a diagnosis group other than type 1 keeps its row
                         and its flags (the diagnosis group is a column,
                         never a filter).
  null_flag              in_transition_cohort NULL: the row is kept and is
                         not in the population.
  age bands              tb_to_ab_age_years of 5.0, 6.0, 11.9, 12.0, 17.9,
                         18.0, and NULL across the cases above, each against
                         the band typed here and the Python twin.
  repeated key           a transition cohort table with one key on two rows
                         makes the script raise before it writes.

The script holds no ordering that keeps one record among ties, so there is
no tied row to pin. Its one MIN over brands is read only when the window's
single-brand days carry one brand.

Run on Databricks.
"""

import os
import sys
from datetime import date, timedelta

import pandas as pd
from pyspark.sql import SparkSession  # type: ignore

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/data_staging"
sys.path.insert(0, os.path.join(_here, "..", "..", "data_staging"))
sys.path.insert(0, os.path.join(_here, ".."))
from cohort_constants import age_band, insulin_class  # type: ignore # noqa: E402
from export_transition_insulin_cohort import run  # type: ignore # noqa: E402
from staging_test_helpers import TEST_SCHEMA, read_test_output, teardown_test_tables  # noqa: E402

spark = SparkSession.builder.getOrCreate()

COHORT_TABLE = f"{TEST_SCHEMA}._test_tic_cohort"
INSULIN_DAYS_TABLE = f"{TEST_SCHEMA}._test_tic_insulin_days"
OUTPUT_TABLE = f"{TEST_SCHEMA}._test_tic_output"
REPEATED_COHORT_TABLE = f"{TEST_SCHEMA}._test_tic_cohort_repeated"
REPEATED_OUTPUT_TABLE = f"{TEST_SCHEMA}._test_tic_output_repeated"
ALL_TABLES = [COHORT_TABLE, INSULIN_DAYS_TABLE, OUTPUT_TABLE, REPEATED_COHORT_TABLE, REPEATED_OUTPUT_TABLE]

START = date(2024, 1, 1)
START_2 = date(2024, 3, 1)
PERIOD_DAYS = 14


def january(day_of_month):
    return date(2024, 1, day_of_month)


def window(user, start=START, rank=1, group="type1", primary=True, age=30.0, in_cohort=True):
    """One row of the transition cohort table, with the columns the script reads."""
    return (
        user,
        start,
        start + timedelta(days=PERIOD_DAYS - 1),
        start + timedelta(days=PERIOD_DAYS),
        start + timedelta(days=2 * PERIOD_DAYS - 1),
        rank, group, primary, age, in_cohort,
    )


def insulin_day(user, day, *brands):
    """One row of insulin_type_by_day. The first brand named is the day's
    insulin type (the brand with the most branded doses: it gets two doses,
    every other brand one)."""
    doses = len(brands) + 1
    return (
        user, day, doses, 0, len(brands), "+".join(sorted(brands)), brands[0], insulin_class(brands[0]),
        len(brands) == 1, doses, 0, 0, False,
    )


COHORT_SCHEMA = (
    "_userId STRING, tb_to_ab_seg1_start DATE, tb_to_ab_seg1_end DATE, tb_to_ab_seg2_start DATE, "
    "tb_to_ab_seg2_end DATE, segment_rank INT, diagnosis_group STRING, is_primary_diagnosis BOOLEAN, "
    "tb_to_ab_age_years DOUBLE, in_transition_cohort BOOLEAN"
)
INSULIN_DAYS_SCHEMA = (
    "_userId STRING, day DATE, branded_doses BIGINT, inhaled_doses BIGINT, brand_count BIGINT, brands STRING, "
    "insulin_type STRING, insulin_class STRING, is_single_brand_day BOOLEAN, branded_doses_plugin BIGINT, "
    "branded_doses_apple_health BIGINT, route_disagreement_doses BIGINT, has_route_disagreement BOOLEAN"
)

cohort_rows = [
    window("confirmed"),
    window("confirmed_outside", in_cohort=False, age=5.0),
    window("no_period_1", age=6.0),
    window("no_period_2", age=11.9),
    window("no_brand", age=None),
    window("two_brands", age=12.0),
    window("two_brands_one_period", age=17.9),
    window("both_rapid_acting"),
    window("both_rapid_one_period"),
    window("two_ultra_rapid"),
    window("rapid_and_not_on_label"),
    window("mixed_day", age=18.0),
    window("mixed_day_only"),
    window("edges"),
    window("window_ends"),
    window("not_on_label"),
    window("two_windows", rank=1, in_cohort=False),
    window("two_windows", start=START_2, rank=2),
    window("type2", group="type2", primary=False),
    window("null_flag", in_cohort=None),
]

insulin_day_rows = [
    # confirmed: Novolog on two days of period 1 and three of period 2.
    insulin_day("confirmed", january(3), "Novolog"),
    insulin_day("confirmed", january(9), "Novolog"),
    insulin_day("confirmed", january(16), "Novolog"),
    insulin_day("confirmed", january(20), "Novolog"),
    insulin_day("confirmed", january(27), "Novolog"),
    insulin_day("confirmed_outside", january(5), "Humalog"),
    insulin_day("confirmed_outside", january(22), "Humalog"),
    insulin_day("no_period_1", january(20), "Fiasp"),
    insulin_day("no_period_2", january(5), "Fiasp"),
    # no_brand: no row.
    insulin_day("two_brands", january(3), "Novolog"),
    insulin_day("two_brands", january(20), "Fiasp"),
    insulin_day("two_brands_one_period", january(2), "Lyumjev"),
    insulin_day("two_brands_one_period", january(9), "Humalog"),
    insulin_day("both_rapid_acting", january(4), "Novolog"),
    insulin_day("both_rapid_acting", january(18), "Humalog"),
    insulin_day("both_rapid_one_period", january(4), "Novolog"),
    insulin_day("both_rapid_one_period", january(8), "Humalog"),
    insulin_day("two_ultra_rapid", january(4), "Fiasp"),
    insulin_day("two_ultra_rapid", january(18), "Lyumjev"),
    insulin_day("rapid_and_not_on_label", january(4), "Novolog"),
    insulin_day("rapid_and_not_on_label", january(18), "Apidra"),
    # mixed_day: the two-brand day's insulin type is Fiasp, which no single-brand day carries.
    insulin_day("mixed_day", january(3), "Novolog"),
    insulin_day("mixed_day", january(10), "Fiasp", "Novolog"),
    insulin_day("mixed_day", january(20), "Novolog"),
    insulin_day("mixed_day_only", january(4), "Humalog"),
    insulin_day("mixed_day_only", january(18), "Humalog", "Lyumjev"),
    # edges: Lyumjev on the two inner edges, Novolog on the day before the window and the day after it.
    insulin_day("edges", date(2023, 12, 31), "Novolog"),
    insulin_day("edges", january(14), "Lyumjev"),
    insulin_day("edges", january(15), "Lyumjev"),
    insulin_day("edges", january(29), "Novolog"),
    insulin_day("window_ends", january(1), "Humalog"),
    insulin_day("window_ends", january(28), "Humalog"),
    insulin_day("not_on_label", january(7), "Apidra"),
    insulin_day("not_on_label", january(21), "Apidra"),
    # two_windows: Novolog in both periods of the January window, Fiasp in period 1 only of the March window.
    insulin_day("two_windows", january(2), "Novolog"),
    insulin_day("two_windows", january(16), "Novolog"),
    insulin_day("two_windows", date(2024, 3, 5), "Fiasp"),
    insulin_day("type2", january(3), "Novolog"),
    insulin_day("type2", january(20), "Novolog"),
    insulin_day("null_flag", january(3), "Novolog"),
    insulin_day("null_flag", january(20), "Novolog"),
]

# Hand-computed expectations, one entry per window:
# (single_brand_days_seg1, single_brand_days_seg2, multiple_brand_days, window_brand_count, window_brands,
#  window_insulin_type, insulin_class, in_transition_insulin_cohort, age_band)
EXPECTED = {
    ("confirmed", START): (2, 3, 0, 1, "Novolog", "Novolog", "RAI", True, "18+"),
    ("confirmed_outside", START): (1, 1, 0, 1, "Humalog", "Humalog", "RAI", False, "under 6"),
    ("no_period_1", START): (0, 1, 0, 1, "Fiasp", "not confirmed", None, False, "6-11"),
    ("no_period_2", START): (1, 0, 0, 1, "Fiasp", "not confirmed", None, False, "6-11"),
    ("no_brand", START): (0, 0, 0, 0, None, "not confirmed", None, False, "unknown"),
    ("two_brands", START): (1, 1, 0, 2, "Fiasp+Novolog", "multiple", None, False, "12-17"),
    ("two_brands_one_period", START): (2, 0, 0, 2, "Humalog+Lyumjev", "multiple", None, False, "12-17"),
    ("both_rapid_acting", START): (1, 1, 0, 2, "Humalog+Novolog", "Novolog and Humalog", "RAI", True, "18+"),
    ("both_rapid_one_period", START): (2, 0, 0, 2, "Humalog+Novolog", "not confirmed", None, False, "18+"),
    ("two_ultra_rapid", START): (1, 1, 0, 2, "Fiasp+Lyumjev", "multiple", None, False, "18+"),
    ("rapid_and_not_on_label", START): (1, 1, 0, 2, "Apidra+Novolog", "multiple", None, False, "18+"),
    ("mixed_day", START): (1, 1, 1, 1, "Novolog", "Novolog", "RAI", True, "18+"),
    ("mixed_day_only", START): (1, 0, 1, 1, "Humalog", "not confirmed", None, False, "18+"),
    ("edges", START): (1, 1, 0, 1, "Lyumjev", "Lyumjev", "URAI", True, "18+"),
    ("window_ends", START): (1, 1, 0, 1, "Humalog", "Humalog", "RAI", True, "18+"),
    ("not_on_label", START): (1, 1, 0, 1, "Apidra", "Apidra", "not on label", True, "18+"),
    ("two_windows", START): (1, 1, 0, 1, "Novolog", "Novolog", "RAI", False, "18+"),
    ("two_windows", START_2): (1, 0, 0, 1, "Fiasp", "not confirmed", None, False, "18+"),
    ("type2", START): (1, 1, 0, 1, "Novolog", "Novolog", "RAI", True, "18+"),
    ("null_flag", START): (1, 1, 0, 1, "Novolog", "Novolog", "RAI", False, "18+"),
}
EXPECTED_COLUMNS = [
    "_userId", "tb_to_ab_seg1_start", "tb_to_ab_seg1_end", "tb_to_ab_seg2_start", "tb_to_ab_seg2_end", "segment_rank",
    "diagnosis_group", "is_primary_diagnosis", "tb_to_ab_age_years", "in_transition_cohort", "age_band",
    "single_brand_days_seg1", "single_brand_days_seg2", "multiple_brand_days", "window_brand_count", "window_brands",
    "has_single_brand_day_seg1", "has_single_brand_day_seg2", "has_one_brand", "has_both_rapid_acting_brands_only",
    "has_confirmed_insulin_type",
    "window_insulin_type", "insulin_class", "in_transition_insulin_cohort",
]


def same_or_both_missing(actual, expected):
    if expected is None:
        return pd.isna(actual)
    return actual == expected


try:
    spark.createDataFrame(cohort_rows, COHORT_SCHEMA).write.mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(COHORT_TABLE)
    spark.createDataFrame(insulin_day_rows, INSULIN_DAYS_SCHEMA).write.mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(INSULIN_DAYS_TABLE)

    run(spark, output_table=OUTPUT_TABLE, cohort_table=COHORT_TABLE, insulin_type_by_day_table=INSULIN_DAYS_TABLE)
    result = read_test_output(spark, OUTPUT_TABLE)

    assert list(result.columns) == EXPECTED_COLUMNS, list(result.columns)
    assert len(result) == len(cohort_rows) == len(EXPECTED), "one row per window, every window kept"
    by_key = result.set_index(["_userId", "tb_to_ab_seg1_start"])
    assert by_key.index.is_unique, "one row per window key"
    print("PASS: the columns of the contract, and one row per window")

    cohort_by_key = {(row[0], row[1]): row for row in cohort_rows}
    for key, expected in EXPECTED.items():
        days_1, days_2, mixed_days, brand_count, brands, window_type, expected_class, in_population, band = expected
        row = by_key.loc[key]
        source = cohort_by_key[key]

        # Carried columns.
        assert row["tb_to_ab_seg1_end"] == source[2] and row["tb_to_ab_seg2_start"] == source[3], key
        assert row["tb_to_ab_seg2_end"] == source[4] and row["segment_rank"] == source[5], key
        assert row["diagnosis_group"] == source[6] and bool(row["is_primary_diagnosis"]) == source[7], key
        assert same_or_both_missing(row["tb_to_ab_age_years"], source[8]), key
        assert same_or_both_missing(row["in_transition_cohort"], source[9]), key

        # Evidence.
        assert row["single_brand_days_seg1"] == days_1, (key, "single_brand_days_seg1", row["single_brand_days_seg1"])
        assert row["single_brand_days_seg2"] == days_2, (key, "single_brand_days_seg2", row["single_brand_days_seg2"])
        assert row["multiple_brand_days"] == mixed_days, (key, "multiple_brand_days", row["multiple_brand_days"])
        assert row["window_brand_count"] == brand_count, (key, "window_brand_count", row["window_brand_count"])
        assert same_or_both_missing(row["window_brands"], brands), (key, "window_brands", row["window_brands"])

        # Criteria, each from its evidence, and the verdict.
        both_rapid_acting = brands == "Humalog+Novolog"
        confirmed = (brand_count == 1 or both_rapid_acting) and days_1 > 0 and days_2 > 0
        assert bool(row["has_single_brand_day_seg1"]) == (days_1 > 0), key
        assert bool(row["has_single_brand_day_seg2"]) == (days_2 > 0), key
        assert bool(row["has_one_brand"]) == (brand_count == 1), key
        assert bool(row["has_both_rapid_acting_brands_only"]) == both_rapid_acting, key
        assert bool(row["has_confirmed_insulin_type"]) == confirmed, key
        assert confirmed == (window_type not in ("multiple", "not confirmed")), key
        assert row["window_insulin_type"] == window_type, (key, "window_insulin_type", row["window_insulin_type"])
        assert same_or_both_missing(row["insulin_class"], expected_class), (key, "insulin_class", row["insulin_class"])
        assert bool(row["in_transition_insulin_cohort"]) == in_population, key

        # Age band: the band typed above and the Python twin of the SQL.
        assert row["age_band"] == band == age_band(source[8]), (key, "age_band", row["age_band"])
    print("PASS: evidence, criteria, verdict, class, population, and age band of every window")

    assert by_key.loc[("type2", START)]["diagnosis_group"] == "type2", "a group other than type 1 keeps its row"
    assert not bool(by_key.loc[("type2", START)]["is_primary_diagnosis"])
    assert len(result[result["_userId"] == "two_windows"]) == 2, "two windows of one user, two rows"
    assert set(result["age_band"]) == {"under 6", "6-11", "12-17", "18+", "unknown"}, "every age band appears"
    print("PASS: diagnosis group as a column, two windows of one user, every age band")

    # A key on two rows of the transition cohort table: the script raises before writing.
    spark.createDataFrame([window("repeated"), window("repeated", rank=2)], COHORT_SCHEMA).write.mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(REPEATED_COHORT_TABLE)
    try:
        run(spark, output_table=REPEATED_OUTPUT_TABLE, cohort_table=REPEATED_COHORT_TABLE,
            insulin_type_by_day_table=INSULIN_DAYS_TABLE)
    except ValueError as error:
        assert "more than one row" in str(error), error
    else:
        raise AssertionError("a repeated window key must stop the script")
    assert not spark.catalog.tableExists(REPEATED_OUTPUT_TABLE), "nothing is written when the key repeats"
    print("PASS: a repeated window key stops the script before it writes")

    print("\nAll export_transition_insulin_cohort tests passed.")
finally:
    teardown_test_tables(spark, *ALL_TABLES)
