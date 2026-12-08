"""Offline test of the insulin vocabulary, the class rule, and the age bands in
data_staging/cohort_constants.py (no Spark).

Pins each SQL expression to its Python twin by evaluating the SQL text with
sqlite on hand-picked values, and the vocabulary to PLN-RFAI-0001 §7.3.

Run locally:
  python testing/data_staging/test_insulin_constants_offline.py
"""

import os
import sqlite3
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, "..", "..", "data_staging"))
sys.path.insert(0, os.path.join(_HERE, ".."))

import cohort_constants as c  # noqa: E402
from offline_test_helpers import run_tests  # noqa: E402


def _sqlite():
    """A sqlite connection that knows the two Spark functions the brand expression uses."""
    connection = sqlite3.connect(":memory:")
    connection.create_function("INITCAP", 1, lambda text: None if text is None else text.capitalize())
    return connection


def _evaluate(expression_of_value, value):
    return _sqlite().execute(f"SELECT {expression_of_value('v')} FROM (SELECT ? AS v)", (value,)).fetchone()[0]


def test_the_vocabulary_is_the_plans():
    assert c.INSULIN_BRANDS == ("Novolog", "Humalog", "Fiasp", "Lyumjev", "Apidra")
    assert c.INHALED_INSULIN_BRANDS == ("Afrezza",)
    assert set(c.INSULIN_CLASS_OF_BRAND) == set(c.INSULIN_BRANDS), "every brand of a day has a class"
    assert [c.INSULIN_CLASS_OF_BRAND[b] for b in ("Novolog", "Humalog")] == ["RAI", "RAI"]
    assert [c.INSULIN_CLASS_OF_BRAND[b] for b in ("Fiasp", "Lyumjev")] == ["URAI", "URAI"]
    assert c.INSULIN_CLASS_OF_BRAND["Apidra"] == c.INSULIN_CLASS_NOT_ON_LABEL


def test_a_brand_is_read_whatever_its_spelling_and_the_sql_agrees():
    cases = {"NovoLog": "Novolog", "Novolog": "Novolog", " humalog ": "Humalog", "FIASP": "Fiasp",
             "Lyumjev": "Lyumjev", "Apidra": "Apidra", "Afrezza": "Afrezza",
             "rapidActingAdult": None, "": None, None: None}
    for raw, expected in cases.items():
        assert c.insulin_brand(raw) == expected, (raw, c.insulin_brand(raw))
        assert _evaluate(c.insulin_brand_sql, raw) == expected, (raw, _evaluate(c.insulin_brand_sql, raw))


def test_the_class_of_a_brand_and_the_sql_agrees():
    for brand in list(c.INSULIN_BRANDS) + ["Afrezza", c.WINDOW_INSULIN_MULTIPLE, c.WINDOW_INSULIN_NOT_CONFIRMED, None]:
        assert _evaluate(c.insulin_class_sql, brand) == c.insulin_class(brand), brand
    assert c.insulin_class("Afrezza") is None and c.insulin_class(c.WINDOW_INSULIN_MULTIPLE) is None


def test_the_age_bands_at_their_edges_and_the_sql_agrees():
    cases = {None: "unknown", 5.9: "under 6", 6.0: "6-11", 11.9: "6-11", 12.0: "12-17",
             17.9: "12-17", 18.0: "18+", 64.0: "18+"}
    for age, expected in cases.items():
        assert c.age_band(age) == expected, (age, c.age_band(age))
        assert _evaluate(c.age_band_sql, age) == expected, (age, _evaluate(c.age_band_sql, age))
    assert c.age_band(float("nan")) == "unknown"
    assert c.AGE_BANDS[0][0] == c.MIN_AGE_YEARS and c.AGE_BANDS[-1][0] == c.PEDIATRIC_AGE_CUTOFF_YEARS


def test_the_first_loop_3_build_is_below_the_version_gate():
    # version_int is major*1000000 + minor*1000 + patch: Loop 3.0.0 is the first build that records
    # the insulin type, and every Loop 3 build the version gate admits is at or above it.
    assert c.LOOP_3_MIN_VERSION_INT == 3 * 1_000_000
    assert c.LOOP_3_MIN_VERSION_INT < c.MAX_LOOP_VERSION_INT


if __name__ == "__main__":
    run_tests([
        test_the_vocabulary_is_the_plans,
        test_a_brand_is_read_whatever_its_spelling_and_the_sql_agrees,
        test_the_class_of_a_brand_and_the_sql_agrees,
        test_the_age_bands_at_their_edges_and_the_sql_agrees,
        test_the_first_loop_3_build_is_below_the_version_gate,
    ], "test_insulin_constants_offline")
