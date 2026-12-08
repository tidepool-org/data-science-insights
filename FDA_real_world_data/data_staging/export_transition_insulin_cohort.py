"""The transition insulin cohort table: one row per window, with its confirmed insulin type.

The insulin class analysis (PLN-RFAI-0001 §7 and Appendix C; Test Methods,
"Confirmed Insulin Class"). Every window of the transition cohort table
(transition_cohort{suffix}, one row per window, key `_userId`,
`tb_to_ab_seg1_start`) gets one row here, whatever its flags. The row carries
the window's insulin evidence, the rule's verdict, and the population column
the analysis selects on.

What is read. The window's keys, period dates, rank, diagnosis group, age,
and `in_transition_cohort` come from the transition cohort table and are
never recomputed. The insulin type of a day comes from insulin_type_by_day
(export_insulin_type_by_day.py), which holds one row per user and day with
at least one branded dose.

The days of a window. The four period columns are dates (the window search,
export_valid_transition_segments.py, derives them with DATE_SUB from one
day), and the second period starts the day after the first ends. Period 1 is
`tb_to_ab_seg1_start` to `tb_to_ab_seg1_end` and period 2 is
`tb_to_ab_seg2_start` to `tb_to_ab_seg2_end`, both ends included, so a day
of the window belongs to exactly one period.

The rule (Test Methods). A single-brand day is a day whose branded doses all
carry one brand. Only single-brand days decide the window's insulin type:

  confirmed       every single-brand day of the window carries the same
                  brand, and each of the two periods has at least one
                  single-brand day. The window's insulin type is that brand.
  confirmed, both rapid-acting brands (MC, 2026-12-08)
                  the single-brand days of the window carry the two
                  rapid-acting brands of the proposed labeling and no other
                  brand, and each period has at least one single-brand day.
                  The window's insulin type is WINDOW_INSULIN_BOTH_RAPID_ACTING:
                  it is in the rapid-acting class and in neither brand's group.
  multiple        the single-brand days of the window carry any other set of
                  more than one brand. This takes precedence over "not
                  confirmed": a window with Fiasp and Lyumjev and a period
                  with no single-brand day is "multiple".
  not confirmed   otherwise: one brand or none, and a period with no
                  single-brand day.

A day with more than one brand is counted (`multiple_brand_days`) and does
not decide the type.

Columns, in order: the carried columns; `age_band`; the evidence
(`single_brand_days_seg1`, `single_brand_days_seg2`, `multiple_brand_days`,
`window_brand_count`, `window_brands`); one yes-or-no column per criterion
(`has_single_brand_day_seg1`, `has_single_brand_day_seg2`, `has_one_brand`,
`has_both_rapid_acting_brands_only`);
`has_confirmed_insulin_type`; `window_insulin_type`; `insulin_class`; and
the population column `in_transition_insulin_cohort`
(`in_transition_cohort AND has_confirmed_insulin_type`) last.

The diagnosis group is a column, never a filter. A window of the brand that
is not on the proposed labeling is confirmed and carries its own class; the
analysis reports that class apart.

Hard checks. The script stops before writing if the key repeats in the
transition cohort table, and after writing if the output does not hold one
row per row of that table.

Run (Databricks Run button = the production build):
  data_staging/export_transition_insulin_cohort.py [--suffix _box070]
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
    BRAND_SEPARATOR,
    WINDOW_BRANDS_BOTH_RAPID_ACTING,
    WINDOW_INSULIN_BOTH_RAPID_ACTING,
    WINDOW_INSULIN_MULTIPLE,
    WINDOW_INSULIN_NOT_CONFIRMED,
    age_band_sql,
    insulin_class_sql,
)

CATALOG = "dev.fda_510k_rwd"

# The insulin type of each user-day with a branded dose (export_insulin_type_by_day.py).
INSULIN_TYPE_BY_DAY_TABLE = f"{CATALOG}.insulin_type_by_day"


def run(
    spark,
    suffix="",
    output_table=None,
    cohort_table=None,
    insulin_type_by_day_table=INSULIN_TYPE_BY_DAY_TABLE,
):
    """Build the transition insulin cohort table for one window build.

    `suffix` names the build as export_transition_cohort.py names it ("" the
    production primary, "_box070", "_box090", or a classifier variant). The
    transition cohort table defaults to transition_cohort{suffix} and
    `output_table` to transition_insulin_cohort{suffix}. Any table can be
    named outright, which the tests use.
    """
    cohort_table = cohort_table or f"{CATALOG}.transition_cohort{suffix}"
    output_table = output_table or f"{CATALOG}.transition_insulin_cohort{suffix}"

    # Hard check before writing: one row per window key in the transition
    # cohort table. A repeated key would count a window's days twice.
    repeated_keys = spark.sql(f"""
    --begin-sql
    WITH repeated_keys AS (
      SELECT _userId, tb_to_ab_seg1_start
      FROM {cohort_table}
      GROUP BY _userId, tb_to_ab_seg1_start
      HAVING COUNT(*) > 1
    )
    SELECT COUNT(*) AS repeated_keys FROM repeated_keys
    """).collect()[0][0]
    if repeated_keys != 0:
        raise ValueError(
            f"{cohort_table}: {repeated_keys} window key(s) (_userId, tb_to_ab_seg1_start) on more than one row"
        )

    spark.sql(f"""
    --begin-sql
    CREATE OR REPLACE TABLE {output_table} AS
    WITH

    -- Every window of the transition cohort table, whatever its flags, with
    -- the columns this table carries.
    windows AS (
      SELECT
        _userId,
        tb_to_ab_seg1_start,
        tb_to_ab_seg1_end,
        tb_to_ab_seg2_start,
        tb_to_ab_seg2_end,
        segment_rank,
        diagnosis_group,
        is_primary_diagnosis,
        tb_to_ab_age_years,
        in_transition_cohort
      FROM {cohort_table}
    ),

    -- The days with a branded dose, one row per user and day.
    insulin_days AS (
      SELECT
        _userId,
        day,
        brand_count,
        insulin_type,
        COALESCE(is_single_brand_day, FALSE) AS is_single_brand_day
      FROM {insulin_type_by_day_table}
    ),

    -- Each branded day of a window with the period it falls in. The periods
    -- are dates, both ends included, and period 2 starts the day after
    -- period 1 ends, so a day matches one period. A day before the window or
    -- after it matches neither and is left out.
    window_days AS (
      SELECT
        w._userId,
        w.tb_to_ab_seg1_start,
        d.day BETWEEN w.tb_to_ab_seg1_start AND w.tb_to_ab_seg1_end AS is_in_period_seg1,
        d.day BETWEEN w.tb_to_ab_seg2_start AND w.tb_to_ab_seg2_end AS is_in_period_seg2,
        d.is_single_brand_day,
        d.brand_count,
        d.insulin_type
      FROM windows w
      INNER JOIN insulin_days d
        ON d._userId = w._userId
       AND (d.day BETWEEN w.tb_to_ab_seg1_start AND w.tb_to_ab_seg1_end
            OR d.day BETWEEN w.tb_to_ab_seg2_start AND w.tb_to_ab_seg2_end)
    ),

    -- The insulin evidence of each window with at least one branded day.
    -- Only single-brand days contribute a brand. `single_brand` is the
    -- window's brand when its single-brand days carry one brand; it is read
    -- only in that case, so the MIN chooses among equal values.
    window_evidence AS (
      SELECT
        _userId,
        tb_to_ab_seg1_start,
        SUM(CASE WHEN is_single_brand_day AND is_in_period_seg1 THEN 1 ELSE 0 END) AS single_brand_days_seg1,
        SUM(CASE WHEN is_single_brand_day AND is_in_period_seg2 THEN 1 ELSE 0 END) AS single_brand_days_seg2,
        SUM(CASE WHEN brand_count > 1 THEN 1 ELSE 0 END) AS multiple_brand_days,
        COUNT(DISTINCT CASE WHEN is_single_brand_day THEN insulin_type END) AS window_brand_count,
        NULLIF(ARRAY_JOIN(ARRAY_SORT(COLLECT_SET(CASE WHEN is_single_brand_day THEN insulin_type END)), '{BRAND_SEPARATOR}'), '') AS window_brands,
        MIN(CASE WHEN is_single_brand_day THEN insulin_type END) AS single_brand
      FROM window_days
      GROUP BY _userId, tb_to_ab_seg1_start
    ),

    -- Every window with its evidence; a window with no branded day has
    -- counts of zero and no brand.
    evidence AS (
      SELECT
        w.*,
        COALESCE(e.single_brand_days_seg1, 0) AS single_brand_days_seg1,
        COALESCE(e.single_brand_days_seg2, 0) AS single_brand_days_seg2,
        COALESCE(e.multiple_brand_days, 0) AS multiple_brand_days,
        COALESCE(e.window_brand_count, 0) AS window_brand_count,
        e.window_brands,
        e.single_brand
      FROM windows w
      LEFT JOIN window_evidence e
        ON w._userId = e._userId AND w.tb_to_ab_seg1_start = e.tb_to_ab_seg1_start
    ),

    -- One yes-or-no column per criterion of the rule.
    criteria AS (
      SELECT
        *,
        single_brand_days_seg1 > 0 AS has_single_brand_day_seg1,
        single_brand_days_seg2 > 0 AS has_single_brand_day_seg2,
        window_brand_count = 1 AS has_one_brand,
        COALESCE(window_brands = '{WINDOW_BRANDS_BOTH_RAPID_ACTING}', FALSE) AS has_both_rapid_acting_brands_only,
        (window_brand_count = 1 OR COALESCE(window_brands = '{WINDOW_BRANDS_BOTH_RAPID_ACTING}', FALSE))
          AND single_brand_days_seg1 > 0 AND single_brand_days_seg2 > 0 AS has_confirmed_insulin_type
      FROM evidence
    ),

    -- The verdict. Any set of more than one brand other than the two
    -- rapid-acting brands is "multiple" before the periods are looked at, so
    -- "multiple" takes precedence over "not confirmed". A window with the two
    -- rapid-acting brands and a period with no single-brand day is "not confirmed".
    verdict AS (
      SELECT
        *,
        CASE
          WHEN window_brand_count > 1 AND NOT has_both_rapid_acting_brands_only THEN '{WINDOW_INSULIN_MULTIPLE}'
          WHEN has_confirmed_insulin_type AND has_both_rapid_acting_brands_only THEN '{WINDOW_INSULIN_BOTH_RAPID_ACTING}'
          WHEN has_confirmed_insulin_type THEN single_brand
          ELSE '{WINDOW_INSULIN_NOT_CONFIRMED}'
        END AS window_insulin_type
      FROM criteria
    )

    SELECT
      _userId,
      tb_to_ab_seg1_start,
      tb_to_ab_seg1_end,
      tb_to_ab_seg2_start,
      tb_to_ab_seg2_end,
      segment_rank,
      diagnosis_group,
      is_primary_diagnosis,
      tb_to_ab_age_years,
      in_transition_cohort,
      {age_band_sql("tb_to_ab_age_years")} AS age_band,
      single_brand_days_seg1,
      single_brand_days_seg2,
      multiple_brand_days,
      window_brand_count,
      window_brands,
      has_single_brand_day_seg1,
      has_single_brand_day_seg2,
      has_one_brand,
      has_both_rapid_acting_brands_only,
      has_confirmed_insulin_type,
      window_insulin_type,
      {insulin_class_sql("window_insulin_type")} AS insulin_class,
      COALESCE(in_transition_cohort, FALSE) AND has_confirmed_insulin_type AS in_transition_insulin_cohort
    FROM verdict
    ;
    """)

    # Hard check after writing: one row out per row of the transition cohort table.
    input_rows = spark.sql(f"SELECT COUNT(*) AS input_rows FROM {cohort_table}").collect()[0][0]
    output_rows = spark.sql(f"SELECT COUNT(*) AS output_rows FROM {output_table}").collect()[0][0]
    if output_rows != input_rows:
        raise ValueError(
            f"{output_table} holds {output_rows} row(s) and {cohort_table} holds {input_rows}: "
            "the table must hold one row per window"
        )
    print(f"[transition insulin cohort] {output_table} written from {cohort_table} and {insulin_type_by_day_table}")


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841
    _parser = argparse.ArgumentParser()
    _parser.add_argument("--suffix", default="",
                         help="window build: '' (production), _box070, _box090, or a variant")
    _parser.add_argument("--output_table", default=None)
    _parser.add_argument("--cohort_table", default=None)
    _parser.add_argument("--insulin_type_by_day_table", default=INSULIN_TYPE_BY_DAY_TABLE)
    _args, _ = _parser.parse_known_args()
    run(
        spark,
        suffix=_args.suffix,
        output_table=_args.output_table,
        cohort_table=_args.cohort_table,
        insulin_type_by_day_table=_args.insulin_type_by_day_table,
    )
