"""Name each user-day's insulin type from the brand its doses carry.

A projection of dev.fda_510k_rwd.loop_dose_classification to days, for the
insulin class analysis (PLN-RFAI-0001 §7.3 and Appendix C; Test Methods,
"Confirmed Insulin Class"). Loop 3 stamps the insulin the user selected in the
app on every dose it uploads. The plugin route carries it in
plugin_insulin_brand and the Apple Health route in health_insulin_type. The
dose table is one row per logical dose already, so a dose that reached Tidepool
by both routes is counted once here.

Brand of a dose: the brand its plugin copy names, or else the brand its Apple
Health copy names (cohort_constants.insulin_brand_sql, which reads the two
spellings of one brand as one brand and gives NULL for a string that names no
known brand). The two routes disagree on a dose when both name a brand and the
brands differ. The plugin's brand is taken, and the dose is counted in
route_disagreement_doses.

A branded dose is a dose whose brand is in cohort_constants.INSULIN_BRANDS. A
dose whose brand is in cohort_constants.INHALED_INSULIN_BRANDS is an inhaled
dose. It is counted, and it is never the day's insulin type.

Output: one row per user-day with at least one branded dose. A day with inhaled
doses only, or with no brand on any dose, has no row.

  branded_doses               doses with a brand of INSULIN_BRANDS
  inhaled_doses               doses with a brand of INHALED_INSULIN_BRANDS
  brand_count                 distinct brands among the day's branded doses
  brands                      those brands, sorted, joined by +
  insulin_type                the brand with the most branded doses; a tie goes
                              to the brand first in alphabetical order
  insulin_class               cohort_constants.insulin_class_sql(insulin_type)
  is_single_brand_day         brand_count = 1
  branded_doses_plugin        branded doses whose plugin copy names a brand
  branded_doses_apple_health  branded doses whose Apple Health copy names a
                              brand; a dose both copies brand counts in both
  route_disagreement_doses    doses on which the two routes name different
                              brands, inhaled brands included
  has_route_disagreement      route_disagreement_doses > 0

Output table: dev.fda_510k_rwd.insulin_type_by_day, read by
export_dosing_day_insulin_cohort.py and export_transition_insulin_cohort.py.
"""

import argparse
import os
import sys

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _HERE = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/data_staging"
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from cohort_constants import (  # noqa: E402
    BRAND_SEPARATOR,
    INHALED_INSULIN_BRANDS,
    INSULIN_BRANDS,
    insulin_brand_sql,
    insulin_class_sql,
)

CATALOG = "dev.fda_510k_rwd"


def _sql_string_list(values):
    """The values as a SQL list of string literals, for an IN test."""
    return ", ".join(f"'{value}'" for value in values)


def run(
    spark,
    output_table=f"{CATALOG}.insulin_type_by_day",
    dose_table=f"{CATALOG}.loop_dose_classification",
):
    plugin_brand = insulin_brand_sql("plugin_insulin_brand")
    apple_health_brand = insulin_brand_sql("health_insulin_type")
    is_branded = f"brand IN ({_sql_string_list(INSULIN_BRANDS)})"
    is_inhaled = f"brand IN ({_sql_string_list(INHALED_INSULIN_BRANDS)})"
    insulin_class = insulin_class_sql("b.insulin_type")
    spark.sql(f"""
    --begin-sql
    CREATE OR REPLACE TABLE {output_table} AS

    WITH
    -- every dose of the dose table (one row per logical dose), with the brand
    -- each route's copy names: NULL for no copy, no string, or a string that
    -- names no known brand
    route_brands AS (
      SELECT _userId, day,
             {plugin_brand}        AS plugin_brand,
             {apple_health_brand}  AS apple_health_brand
      FROM {dose_table}
    ),

    -- the doses that carry a brand: the plugin's brand, or else Apple Health's.
    -- The routes disagree when both name a brand and the brands differ.
    doses AS (
      SELECT _userId, day, plugin_brand, apple_health_brand,
             COALESCE(plugin_brand, apple_health_brand) AS brand,
             CASE WHEN plugin_brand IS NOT NULL AND apple_health_brand IS NOT NULL
                   AND plugin_brand <> apple_health_brand
                  THEN 1 ELSE 0 END                     AS is_route_disagreement
      FROM route_brands
      WHERE COALESCE(plugin_brand, apple_health_brand) IS NOT NULL
    ),

    -- each user-day's dose counts: branded, inhaled, branded by the route
    -- whose copy names a brand, and doses the routes brand differently
    day_counts AS (
      SELECT _userId, day,
             SUM(CASE WHEN {is_branded} THEN 1 ELSE 0 END)                                    AS branded_doses,
             SUM(CASE WHEN {is_inhaled} THEN 1 ELSE 0 END)                                    AS inhaled_doses,
             SUM(CASE WHEN {is_branded} AND plugin_brand IS NOT NULL THEN 1 ELSE 0 END)       AS branded_doses_plugin,
             SUM(CASE WHEN {is_branded} AND apple_health_brand IS NOT NULL THEN 1 ELSE 0 END) AS branded_doses_apple_health,
             SUM(is_route_disagreement)                                                       AS route_disagreement_doses
      FROM doses
      GROUP BY _userId, day
    ),

    -- the branded doses of each user-day by brand; inhaled doses are left out
    -- here, so an inhaled brand is never the day's type
    brand_doses AS (
      SELECT _userId, day, brand, COUNT(*) AS brand_doses
      FROM doses
      WHERE {is_branded}
      GROUP BY _userId, day, brand
    ),

    -- the brands of a day in order: the brand with the most branded doses is
    -- first, and of two brands with the same number of doses the one first in
    -- alphabetical order wins. A brand has one row a day, so no tie is left.
    ranked_brands AS (
      SELECT _userId, day, brand, brand_doses,
             ROW_NUMBER() OVER (PARTITION BY _userId, day ORDER BY brand_doses DESC, brand ASC) AS brand_rank
      FROM brand_doses
    ),

    -- one row per user-day with a branded dose: how many brands, which, and
    -- the day's insulin type
    day_brands AS (
      SELECT _userId, day,
             COUNT(*)                                                          AS brand_count,
             array_join(sort_array(collect_list(brand)), '{BRAND_SEPARATOR}')  AS brands,
             MAX(CASE WHEN brand_rank = 1 THEN brand END)                      AS insulin_type
      FROM ranked_brands
      GROUP BY _userId, day
    )

    -- the days with a branded dose (the inner join drops a day of inhaled
    -- doses only), with the day's counts beside its type
    SELECT b._userId, b.day,
           c.branded_doses,
           c.inhaled_doses,
           b.brand_count,
           b.brands,
           b.insulin_type,
           {insulin_class}                AS insulin_class,
           b.brand_count = 1              AS is_single_brand_day,
           c.branded_doses_plugin,
           c.branded_doses_apple_health,
           c.route_disagreement_doses,
           c.route_disagreement_doses > 0 AS has_route_disagreement
    FROM day_brands b
    JOIN day_counts c ON c._userId = b._userId AND c.day = b.day
    ;
    """)


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841

    parser = argparse.ArgumentParser()
    parser.add_argument("--dose_table", default=f"{CATALOG}.loop_dose_classification")
    parser.add_argument("--output_table", default=f"{CATALOG}.insulin_type_by_day")
    args, _ = parser.parse_known_args()

    run(spark, output_table=args.output_table, dose_table=args.dose_table)
