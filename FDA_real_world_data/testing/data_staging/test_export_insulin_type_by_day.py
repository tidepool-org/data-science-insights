"""
Unit test for export_insulin_type_by_day.py, the projection of the dose
classification to a day's insulin type.

Each case is one user-day built from dose rows as export_loop_dose_classification.py
writes them (one row per logical dose, the plugin copy's brand in
plugin_insulin_brand and the Apple Health copy's in health_insulin_type). Every
expectation is counted by hand from the rows below.

- D1, plugin only: three doses the plugin brands "NovoLog". A single-brand day
  of Novolog, class RAI, every branded dose counted on the plugin route.
- D1, a second user: one dose. Days are counted per user.
- D2, Apple Health only: two doses Apple Health brands "Humalog". Class RAI,
  every branded dose counted on the Apple Health route.
- D3, two spellings: "NovoLog" on the plugin and "Novolog" on Apple Health are
  one brand. A dose both routes brand counts once as a dose and once on each
  route, and the two spellings are not a disagreement.
- D4, two brands: three Lyumjev and one Fiasp. Not a single-brand day; the type
  is the brand with the most doses (the later one in alphabetical order, so the
  order of names cannot give this result); class URAI.
- D5, a tie: two Novolog and two Humalog, Novolog written first. The type is
  Humalog, the first in alphabetical order.
- D6, inhaled only: no row.
- D7, inhaled and branded: three Afrezza and one Apidra. A row; the inhaled
  doses are counted and outnumber the branded dose; the type is Apidra, a
  single-brand day, class "not on label".
- D8, the routes brand one dose differently: the plugin says Fiasp and Apple
  Health says Humalog. The plugin's brand is taken, so the day has one brand
  (Fiasp, class URAI) and one disagreement, and the dose counts on both routes.
- D9, no brand on any dose: no row.
- D10, unrecognised strings: a dose with an unknown plugin string and nothing
  else is ignored; a dose with an unknown plugin string and "Lyumjev" on Apple
  Health takes Apple Health's brand, counts on the Apple Health route only, and
  is not a disagreement; a brand in lower case with spaces around it is read.
- D11, unrecognised strings only: no row.
- D12, an inhaled brand on one route and a branded one on the other, both ways
  round: the plugin's brand decides whether the dose is inhaled or branded,
  both doses are disagreements, and the branded dose counts on both routes
  because each of its copies names a brand.

Between them the days give the class of every brand: Novolog and Humalog RAI,
Fiasp and Lyumjev URAI, and Apidra "not on label".

Run on Databricks.
"""

import math
import sys
from datetime import date, datetime, timedelta

from pyspark.sql import SparkSession  # type: ignore

import os
try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/data_staging"
sys.path.insert(0, os.path.join(_here, "..", "..", "data_staging"))
sys.path.insert(0, os.path.join(_here, ".."))
from cohort_constants import INHALED_INSULIN_BRANDS, INSULIN_BRANDS, INSULIN_CLASS_OF_BRAND  # type: ignore # noqa: E402
from export_insulin_type_by_day import run  # type: ignore # noqa: E402
from staging_test_helpers import TEST_SCHEMA, read_test_output, teardown_test_tables  # noqa: E402

spark = SparkSession.builder.getOrCreate()

DOSE_TABLE = f"{TEST_SCHEMA}._test_itd_doses"
OUTPUT_TABLE = f"{TEST_SCHEMA}._test_itd_output"
ALL_TABLES = [DOSE_TABLE, OUTPUT_TABLE]

# The columns of the dose table that identify a dose, and the two the script reads.
DOSE_SCHEMA = ("_userId STRING, type STRING, minute_key BIGINT, units DOUBLE, day DATE, dose_time TIMESTAMP, "
               "routes STRING, plugin_insulin_brand STRING, health_insulin_type STRING")

OUTPUT_COLUMNS = [
    "_userId", "day", "branded_doses", "inhaled_doses", "brand_count", "brands", "insulin_type", "insulin_class",
    "is_single_brand_day", "branded_doses_plugin", "branded_doses_apple_health", "route_disagreement_doses",
    "has_route_disagreement",
]

D1, D2, D3, D4 = date(2025, 3, 1), date(2025, 3, 2), date(2025, 3, 3), date(2025, 3, 4)
D5, D6, D7, D8 = date(2025, 3, 5), date(2025, 3, 6), date(2025, 3, 7), date(2025, 3, 8)
D9, D10, D11, D12 = date(2025, 3, 9), date(2025, 3, 10), date(2025, 3, 11), date(2025, 3, 12)

_doses_written = 0


def dose(user, day, plugin_brand=None, health_brand=None):
    """One logical dose row. Each call gives the dose its own minute, so no two rows are one dose."""
    global _doses_written
    _doses_written += 1
    dose_time = datetime(day.year, day.month, day.day, 6) + timedelta(minutes=_doses_written)
    routes = "+".join(route for route, brand in (("apple_health", health_brand), ("plugin", plugin_brand))
                      if brand is not None) or "other"
    return (user, "bolus", int(dose_time.timestamp() // 60), 0.5, day, dose_time, routes, plugin_brand, health_brand)


doses = [
    # D1: plugin only
    dose("u1", D1, plugin_brand="NovoLog"),
    dose("u1", D1, plugin_brand="NovoLog"),
    dose("u1", D1, plugin_brand="NovoLog"),
    # D1, a second user
    dose("u2", D1, health_brand="Humalog"),
    # D2: Apple Health only
    dose("u1", D2, health_brand="Humalog"),
    dose("u1", D2, health_brand="Humalog"),
    # D3: the two spellings of one brand, on one route each and on both
    dose("u1", D3, plugin_brand="NovoLog"),
    dose("u1", D3, health_brand="Novolog"),
    dose("u1", D3, plugin_brand="NovoLog", health_brand="Novolog"),
    # D4: two brands, the one with more doses later in alphabetical order
    dose("u1", D4, plugin_brand="Fiasp"),
    dose("u1", D4, plugin_brand="Lyumjev"),
    dose("u1", D4, plugin_brand="Lyumjev"),
    dose("u1", D4, health_brand="Lyumjev"),
    # D5: a tie, the later brand in alphabetical order written first
    dose("u1", D5, plugin_brand="NovoLog"),
    dose("u1", D5, plugin_brand="NovoLog"),
    dose("u1", D5, plugin_brand="Humalog"),
    dose("u1", D5, plugin_brand="Humalog"),
    # D6: inhaled doses only
    dose("u1", D6, plugin_brand="Afrezza"),
    dose("u1", D6, health_brand="Afrezza"),
    # D7: inhaled doses and one branded dose
    dose("u1", D7, plugin_brand="Afrezza"),
    dose("u1", D7, plugin_brand="Afrezza"),
    dose("u1", D7, health_brand="Afrezza"),
    dose("u1", D7, plugin_brand="Apidra"),
    # D8: one dose the routes brand differently, and one the plugin brands alone
    dose("u1", D8, plugin_brand="Fiasp", health_brand="Humalog"),
    dose("u1", D8, plugin_brand="Fiasp"),
    # D9: no brand on any dose
    dose("u1", D9),
    dose("u1", D9),
    # D10: unrecognised strings beside brands
    dose("u1", D10, plugin_brand="Mystery insulin"),
    dose("u1", D10, plugin_brand="Mystery insulin", health_brand="Lyumjev"),
    dose("u1", D10, plugin_brand="  lyumjev "),
    # D11: unrecognised strings only
    dose("u1", D11, plugin_brand="Mystery insulin", health_brand="Unknown"),
    # D12: an inhaled brand on one route and a branded one on the other
    dose("u1", D12, plugin_brand="Afrezza", health_brand="Novolog"),
    dose("u1", D12, plugin_brand="Humalog", health_brand="Afrezza"),
]

# (user, day): branded_doses, inhaled_doses, brand_count, brands, insulin_type, insulin_class,
#              is_single_brand_day, branded_doses_plugin, branded_doses_apple_health,
#              route_disagreement_doses, has_route_disagreement
EXPECTED = {
    ("u1", D1):  (3, 0, 1, "Novolog",         "Novolog", "RAI",          True,  3, 0, 0, False),
    ("u2", D1):  (1, 0, 1, "Humalog",         "Humalog", "RAI",          True,  0, 1, 0, False),
    ("u1", D2):  (2, 0, 1, "Humalog",         "Humalog", "RAI",          True,  0, 2, 0, False),
    ("u1", D3):  (3, 0, 1, "Novolog",         "Novolog", "RAI",          True,  2, 2, 0, False),
    ("u1", D4):  (4, 0, 2, "Fiasp+Lyumjev",   "Lyumjev", "URAI",         False, 3, 1, 0, False),
    ("u1", D5):  (4, 0, 2, "Humalog+Novolog", "Humalog", "RAI",          False, 4, 0, 0, False),
    ("u1", D7):  (1, 3, 1, "Apidra",          "Apidra",  "not on label", True,  1, 0, 0, False),
    ("u1", D8):  (2, 0, 1, "Fiasp",           "Fiasp",   "URAI",         True,  2, 1, 1, True),
    ("u1", D10): (2, 0, 1, "Lyumjev",         "Lyumjev", "URAI",         True,  1, 1, 0, False),
    ("u1", D12): (1, 1, 1, "Humalog",         "Humalog", "RAI",          True,  1, 1, 2, True),
}
VALUE_COLUMNS = OUTPUT_COLUMNS[2:]


def _isnull(value):
    return value is None or (isinstance(value, float) and math.isnan(value))


def check_day(out, user, day):
    """Compare one output row with its hand-counted expectation, column by column."""
    row = out.loc[(user, day)]
    for column, expected in zip(VALUE_COLUMNS, EXPECTED[(user, day)]):
        actual = row[column]
        assert not _isnull(actual), f"{user} {day} {column}: NULL, expected {expected!r}"
        if isinstance(expected, bool):
            actual = bool(actual)
        elif isinstance(expected, int):
            actual = int(actual)
        assert actual == expected, f"{user} {day} {column}: expected {expected!r}, got {actual!r}"


try:
    # the fixture names every brand the constants hold, so each brand's class is pinned below
    typed_brands = {row[VALUE_COLUMNS.index("insulin_type")] for row in EXPECTED.values()}
    assert typed_brands == set(INSULIN_BRANDS) == set(INSULIN_CLASS_OF_BRAND), \
        f"the expectations name {sorted(typed_brands)}; the constants hold {sorted(INSULIN_BRANDS)}"
    assert INHALED_INSULIN_BRANDS == ("Afrezza",), "the fixture's inhaled doses are Afrezza"

    spark.createDataFrame(doses, schema=DOSE_SCHEMA).write.mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(DOSE_TABLE)
    run(spark, output_table=OUTPUT_TABLE, dose_table=DOSE_TABLE)
    out_flat = read_test_output(spark, OUTPUT_TABLE)

    assert list(out_flat.columns) == OUTPUT_COLUMNS, f"columns {list(out_flat.columns)}"
    print("PASS: the output carries the contract's columns, in order")

    keys = list(zip(out_flat["_userId"], out_flat["day"]))
    assert len(keys) == len(set(keys)), "one row per user-day"
    assert set(keys) == set(EXPECTED), (
        f"rows {sorted(keys)}: a day of inhaled doses only (D6), of doses with no brand (D9), "
        "or of unrecognised strings only (D11) has no row")
    print("PASS: one row per user-day with a branded dose; inhaled-only, unbranded, and unrecognised-only days have none")

    out = out_flat.set_index(["_userId", "day"])

    check_day(out, "u1", D1)
    check_day(out, "u2", D1)
    print("PASS: a plugin-only day is a single-brand day counted on the plugin route, and days are counted per user")

    check_day(out, "u1", D2)
    print("PASS: an Apple Health-only day is a single-brand day counted on the Apple Health route")

    check_day(out, "u1", D3)
    print("PASS: the two spellings of one brand are one brand; a dose both routes brand counts once, and on each route")

    check_day(out, "u1", D4)
    print("PASS: a day with two brands is not a single-brand day, and its type is the brand with the most doses")

    check_day(out, "u1", D5)
    print("PASS: a tie in doses goes to the brand first in alphabetical order")

    check_day(out, "u1", D7)
    print("PASS: inhaled doses are counted and are never the type, even when they outnumber the branded doses")

    check_day(out, "u1", D8)
    print("PASS: a dose the routes brand differently takes the plugin's brand and is counted as a disagreement")

    check_day(out, "u1", D10)
    print("PASS: an unrecognised string is ignored, and a dose falls through to the Apple Health brand without a disagreement")

    check_day(out, "u1", D12)
    print("PASS: an inhaled brand against a branded one is a disagreement, and the plugin's brand decides the dose")

    classes = {row["insulin_type"]: row["insulin_class"] for _, row in out_flat.iterrows()}
    assert classes == {"Novolog": "RAI", "Humalog": "RAI", "Fiasp": "URAI", "Lyumjev": "URAI",
                       "Apidra": "not on label"}, classes
    print("PASS: every brand carries its class, the brand not on the label included")

    print("\nAll tests passed.")

finally:
    teardown_test_tables(spark, *ALL_TABLES)
