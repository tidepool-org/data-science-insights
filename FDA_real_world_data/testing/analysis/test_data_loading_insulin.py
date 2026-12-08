"""Offline test of the insulin class analysis's loaders (no Spark).

analysis/utils/data_loading.py reads the two cohort tables of the insulin
class analysis (dosing_day_insulin_cohort and transition_insulin_cohort) and
the endpoints table of the dosing days (glycemic_endpoints_dosing_days_insulin).
Hand-built frames pin each re-derived column, the refusal of a table that
disagrees on any one of them, the selection of the population and the
diagnosis groups, and the closure of the endpoints table against the cohort
table's days, subgroup by subgroup. Every user id and value is invented.

Run locally:
  python testing/analysis/test_data_loading_insulin.py
"""

import ast
import os
import sys

import pandas as pd

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, "..", "..", "analysis"))
sys.path.insert(0, os.path.join(_HERE, ".."))

from offline_test_helpers import raises, run_tests  # noqa: E402
from utils import data_loading as dl  # noqa: E402

AUTOBOLUS = "autobolus"
TEMP_BASAL = "temp_basal"
PRIMARY = ("type1", "type1 with LADA label")
# The class of each brand, typed by hand from the Test Methods' table, so that
# the loader's use of the staging's twin is checked against an independent copy.
CLASS_BY_HAND = {"Novolog": "RAI", "Humalog": "RAI", "Fiasp": "URAI", "Lyumjev": "URAI", "Apidra": "not on label"}

# The boolean columns of each cohort table, for the tests of how a flag arrives.
DOSING_DAY_FLAG_COLUMNS = [
    "is_primary_diagnosis", "is_ab_day", "is_temp_basal_day", "is_dosing_day", "is_version_eligible",
    "is_age_eligible", "is_settings_within_guardrails", "is_eligible_dosing_day", "is_coverage_ok",
    "has_branded_dose", "is_single_brand_day", "in_dosing_day_insulin_cohort",
]
TRANSITION_FLAG_COLUMNS = [
    "is_primary_diagnosis", "in_transition_cohort", "has_single_brand_day_seg1", "has_single_brand_day_seg2",
    "has_one_brand", "has_both_rapid_acting_brands_only", "has_confirmed_insulin_type", "in_transition_insulin_cohort",
]


# ---------------------------------------------------------------------------
# The dosing days by insulin type
# ---------------------------------------------------------------------------

def _day(user, day, group, strategy, brand=None, brand_count=None, age=40.0, band="18+",
         version=True, age_ok=True, settings=True, coverage=True, inhaled=0, version_int=3_002_000):
    """One row of dosing_day_insulin_cohort, the derived columns written out
    from the staging script's definitions one row at a time."""
    brand_count = (1 if brand else 0) if brand_count is None else brand_count
    dosing = strategy is not None
    eligible = dosing and version and age_ok and settings
    single = brand_count == 1
    return {
        "_userId": user, "day": pd.Timestamp("2024-03-01") + pd.Timedelta(days=day - 1),
        "diagnosis_group": group, "is_primary_diagnosis": group in PRIMARY,
        "is_ab_day": strategy == AUTOBOLUS, "is_temp_basal_day": strategy == TEMP_BASAL,
        "dosing_strategy": strategy, "is_dosing_day": dosing,
        "is_version_eligible": version, "is_age_eligible": age_ok, "is_settings_within_guardrails": settings,
        "is_eligible_dosing_day": eligible,
        "cbg_day_count": 250 if coverage else 120, "is_coverage_ok": coverage,
        "has_branded_dose": brand_count > 0, "brand_count": brand_count, "branded_doses": 4 * brand_count,
        "insulin_type": brand, "insulin_class": CLASS_BY_HAND.get(brand), "is_single_brand_day": single,
        "inhaled_doses": inhaled, "has_inhaled_dose": inhaled > 0,
        "loop_version_int": version_int, "is_loop_3_day": version_int is not None and version_int >= 3_000_000,
        "age_years": age, "age_band": band,
        "in_dosing_day_insulin_cohort": eligible and coverage and single and not inhaled,
    }


def dosing_days():
    """Five users across the diagnosis groups, every criterion exercised."""
    return pd.DataFrame([
        # a type-1 user crossing from the 6-11 band into the 12-17 band, on two brands of one class
        _day("user_a", 1, "type1", AUTOBOLUS, "Novolog", age=9.9, band="6-11"),           # in
        _day("user_a", 2, "type1", AUTOBOLUS, "Novolog", age=12.0, band="12-17"),         # in
        _day("user_a", 3, "type1", TEMP_BASAL, "Fiasp", age=9.9, band="6-11"),            # in, temporary basal
        _day("user_a", 4, "type1", AUTOBOLUS, "Novolog", age=9.9, band="6-11", coverage=False),   # out: coverage
        _day("user_a", 5, "type1", AUTOBOLUS, "Humalog", age=12.1, band="12-17"),         # in
        # a LADA-labelled JAEB member with no day in the population
        _day("user_b", 1, "type1 with LADA label", AUTOBOLUS, "Novolog", version=False),  # out: version
        _day("user_b", 2, "type1 with LADA label", AUTOBOLUS, "Humalog", brand_count=2),  # out: two brands
        _day("user_b", 3, "type1 with LADA label", AUTOBOLUS),                            # out: no branded dose
        # a type-2 user crossing into the adult band
        _day("user_c", 1, "type2", AUTOBOLUS, "Humalog", age=15.0, band="12-17"),         # in
        _day("user_c", 2, "type2", TEMP_BASAL, "Novolog", settings=False),                # out: settings
        _day("user_c", 3, "type2", AUTOBOLUS, "Humalog", age=18.2, band="18+"),           # in, adult
        # an unknown-group user: a day of neither strategy and a day under the age floor
        _day("user_d", 1, "unknown", None, "Novolog"),                                    # out: no strategy
        _day("user_d", 2, "unknown", AUTOBOLUS, "Novolog", age=4.0, band="under 6", age_ok=False),  # out: age
        # a type-1 user with no date of birth
        _day("user_e", 1, "type1", AUTOBOLUS, "Lyumjev", age=None, band="unknown"),       # in
    ])


def test_consistent_dosing_day_table_passes_and_selects_the_population():
    frame = dosing_days()
    dl.assert_dosing_day_insulin_predicates(frame)
    primary = dl.prepare_dosing_day_insulin_cohort(frame)
    assert list(zip(primary["_userId"], primary["day"].dt.day)) == [
        ("user_a", 1), ("user_a", 2), ("user_a", 3), ("user_a", 5), ("user_e", 1)]
    every = dl.prepare_dosing_day_insulin_cohort(frame, diagnosis_groups=None)
    assert list(zip(every["_userId"], every["day"].dt.day)) == [
        ("user_a", 1), ("user_a", 2), ("user_a", 3), ("user_a", 5), ("user_c", 1), ("user_c", 3), ("user_e", 1)]
    every_day = dl.prepare_dosing_day_insulin_cohort(frame, predicate=None, diagnosis_groups=None)
    assert len(every_day) == 14, "predicate None keeps every day"


def test_dosing_day_predicates_by_hand():
    got = dl.dosing_day_insulin_predicates(dosing_days())
    assert got["dosing_strategy"].tolist() == [
        AUTOBOLUS, AUTOBOLUS, TEMP_BASAL, AUTOBOLUS, AUTOBOLUS, AUTOBOLUS, AUTOBOLUS, AUTOBOLUS,
        AUTOBOLUS, TEMP_BASAL, AUTOBOLUS, None, AUTOBOLUS, AUTOBOLUS]
    assert got["insulin_class"].tolist() == [
        "RAI", "RAI", "URAI", "RAI", "RAI", "RAI", "RAI", None, "RAI", "RAI", "RAI", "RAI", "RAI", "URAI"]
    assert got["age_band"].tolist() == [
        "6-11", "12-17", "6-11", "6-11", "12-17", "18+", "18+", "18+", "12-17", "18+", "18+", "18+",
        "under 6", "unknown"]
    assert got["in_dosing_day_insulin_cohort"].tolist() == [
        True, True, True, False, True, False, False, False, True, False, True, False, False, True]


def _refused(frame, column, match=None):
    """The dosing-day table with `frame`'s one wrong row is refused, naming the column."""
    raises(AssertionError, match or column, lambda: dl.prepare_dosing_day_insulin_cohort(frame))


def _with(frame, row, column, value):
    changed = frame.copy()
    changed[column] = changed[column].astype(object)
    changed.at[row, column] = value
    return changed


def test_wrong_dosing_strategy_is_refused():
    _refused(_with(dosing_days(), 0, "dosing_strategy", TEMP_BASAL), "dosing_strategy")
    _refused(_with(dosing_days(), 11, "dosing_strategy", AUTOBOLUS), "dosing_strategy")   # a day of neither


def test_missing_dosing_strategy_is_refused():
    _refused(_with(dosing_days(), 0, "dosing_strategy", None), "dosing_strategy")


def test_day_of_both_strategies_is_refused():
    _refused(_with(dosing_days(), 0, "is_temp_basal_day", True), "both an autobolus day and a temporary-basal day")


def test_wrong_is_dosing_day_is_refused():
    _refused(_with(dosing_days(), 11, "is_dosing_day", True), "is_dosing_day")


def test_wrong_is_eligible_dosing_day_is_refused():
    _refused(_with(dosing_days(), 5, "is_eligible_dosing_day", True), "is_eligible_dosing_day")


def test_wrong_is_single_brand_day_is_refused():
    _refused(_with(dosing_days(), 6, "is_single_brand_day", True), "is_single_brand_day")


def test_wrong_has_branded_dose_is_refused():
    _refused(_with(dosing_days(), 7, "has_branded_dose", True), "has_branded_dose")


def test_wrong_insulin_class_is_refused():
    _refused(_with(dosing_days(), 0, "insulin_class", "URAI"), "insulin_class")
    _refused(_with(dosing_days(), 0, "insulin_class", None), "insulin_class")
    _refused(_with(dosing_days(), 7, "insulin_class", "RAI"), "insulin_class")   # a class on a day with no brand


def test_wrong_age_band_is_refused():
    _refused(_with(dosing_days(), 0, "age_band", "12-17"), "age_band")
    _refused(_with(dosing_days(), 13, "age_band", "18+"), "age_band")   # an unknown age


def test_wrong_population_column_is_refused():
    _refused(_with(dosing_days(), 3, "in_dosing_day_insulin_cohort", True), "in_dosing_day_insulin_cohort")


def test_a_day_with_an_inhaled_dose_is_not_an_outcome_day():
    """MC, 2026-12-07: a dosing day with a dose of an inhaled insulin is not analyzed."""
    days = pd.DataFrame([_day("u_inhaled", 1, "type1", AUTOBOLUS, brand="Novolog", inhaled=2),
                         _day("u_inhaled", 2, "type1", AUTOBOLUS, brand="Novolog")])
    assert list(days["in_dosing_day_insulin_cohort"]) == [False, True]
    admitted = dl.prepare_dosing_day_insulin_cohort(days)
    assert list(admitted["day"].dt.day) == [2], admitted
    # a table staged without the rule (the day kept) is refused, as is a wrong inhaled flag
    _refused(_with(days, 0, "in_dosing_day_insulin_cohort", True), "in_dosing_day_insulin_cohort")
    _refused(_with(days, 0, "has_inhaled_dose", False), "has_inhaled_dose")


def test_the_loop_3_flag_follows_the_version_and_no_record_is_not_loop_3():
    days = pd.DataFrame([_day("u_version", 1, "type1", AUTOBOLUS, version_int=3_002_000),
                         _day("u_version", 2, "type1", AUTOBOLUS, version_int=2_002_000),
                         _day("u_version", 3, "type1", AUTOBOLUS, version_int=None)])
    assert list(days["is_loop_3_day"]) == [True, False, False]
    dl.prepare_dosing_day_insulin_cohort(days)
    _refused(_with(days, 2, "is_loop_3_day", True), "is_loop_3_day")
    _refused(_with(days, 0, "is_loop_3_day", False), "is_loop_3_day")


def test_dosing_day_flags_as_bools_integers_and_nulls():
    """Python booleans in object columns (Spark booleans with a NULL), 0 and 1,
    and a NULL read as False: the predicates and the population do not move."""
    expected = dl.prepare_dosing_day_insulin_cohort(dosing_days(), diagnosis_groups=None)["_userId"].tolist()
    as_objects = dosing_days().astype({column: object for column in DOSING_DAY_FLAG_COLUMNS})
    as_integers = dosing_days().astype({column: int for column in DOSING_DAY_FLAG_COLUMNS})
    with_nulls = dosing_days().astype({column: object for column in DOSING_DAY_FLAG_COLUMNS})
    with_nulls.at[11, "is_ab_day"] = None                      # a day of neither strategy
    with_nulls.at[3, "is_coverage_ok"] = None                  # the day short of coverage
    with_nulls.at[5, "in_dosing_day_insulin_cohort"] = None    # a staged predicate that is False
    # numbers as Spark decimals arrive: text that holds a number
    with_nulls["brand_count"] = with_nulls["brand_count"].astype(str)
    with_nulls["age_years"] = [None if pd.isna(age) else str(age) for age in with_nulls["age_years"]]
    for frame in (as_objects, as_integers, with_nulls):
        got = dl.prepare_dosing_day_insulin_cohort(frame, diagnosis_groups=None)
        assert got["_userId"].tolist() == expected
    # a NULL where the criteria say True is refused
    refused = dosing_days().astype({"in_dosing_day_insulin_cohort": object})
    refused.at[0, "in_dosing_day_insulin_cohort"] = None
    _refused(refused, "in_dosing_day_insulin_cohort")


# ---------------------------------------------------------------------------
# The closure of the endpoints table against the cohort table
# ---------------------------------------------------------------------------

def _endpoint(user, strategy, insulin_level, insulin_group, age_level, age_group, days):
    return {"_userId": user, "dosing_strategy": strategy, "insulin_group_level": insulin_level,
            "insulin_group": insulin_group, "age_group_level": age_level, "age_group": age_group,
            "cbg_count": 250 * days, "tir": 70.0, "tbr": 2.0, "hypo_events": 1, "outcome_days": days}


def endpoints():
    """The endpoints table the outcome days of dosing_days() give, every row
    counted by hand: a day counts under its class and its brand, and under its
    band, under every age, and under the pediatric group for a band of 6-11 or
    12-17 (never for 18+ or an unknown age)."""
    rows = []
    for insulin_level, insulin_group, bands, pediatric, every_age in [
        ("class", "RAI", {"6-11": 1, "12-17": 2}, 3, 3),
        ("brand", "Novolog", {"6-11": 1, "12-17": 1}, 2, 2),
        ("brand", "Humalog", {"12-17": 1}, 1, 1),
    ]:
        rows += [_endpoint("user_a", AUTOBOLUS, insulin_level, insulin_group, "band", band, days)
                 for band, days in bands.items()]
        rows.append(_endpoint("user_a", AUTOBOLUS, insulin_level, insulin_group, "pediatric", "6-17", pediatric))
        rows.append(_endpoint("user_a", AUTOBOLUS, insulin_level, insulin_group, "all", "all ages", every_age))
    for insulin_level, insulin_group in [("class", "URAI"), ("brand", "Fiasp")]:
        rows += [_endpoint("user_a", TEMP_BASAL, insulin_level, insulin_group, "band", "6-11", 1),
                 _endpoint("user_a", TEMP_BASAL, insulin_level, insulin_group, "pediatric", "6-17", 1),
                 _endpoint("user_a", TEMP_BASAL, insulin_level, insulin_group, "all", "all ages", 1)]
    for insulin_level, insulin_group in [("class", "RAI"), ("brand", "Humalog")]:
        rows += [_endpoint("user_c", AUTOBOLUS, insulin_level, insulin_group, "band", "12-17", 1),
                 _endpoint("user_c", AUTOBOLUS, insulin_level, insulin_group, "band", "18+", 1),
                 _endpoint("user_c", AUTOBOLUS, insulin_level, insulin_group, "pediatric", "6-17", 1),
                 _endpoint("user_c", AUTOBOLUS, insulin_level, insulin_group, "all", "all ages", 2)]
    for insulin_level, insulin_group in [("class", "URAI"), ("brand", "Lyumjev")]:
        rows += [_endpoint("user_e", AUTOBOLUS, insulin_level, insulin_group, "band", "unknown", 1),
                 _endpoint("user_e", AUTOBOLUS, insulin_level, insulin_group, "all", "all ages", 1)]
    return pd.DataFrame(rows)


def _outcome_days(diagnosis_groups=None):
    return dl.prepare_dosing_day_insulin_cohort(dosing_days(), diagnosis_groups=diagnosis_groups)


def _row(frame, user, strategy, insulin_level, insulin_group, age_level, age_group):
    match = ((frame["_userId"] == user) & (frame["dosing_strategy"] == strategy)
             & (frame["insulin_group_level"] == insulin_level) & (frame["insulin_group"] == insulin_group)
             & (frame["age_group_level"] == age_level) & (frame["age_group"] == age_group))
    assert match.sum() == 1, (user, strategy, insulin_level, insulin_group, age_level, age_group)
    return frame.index[match][0]


def _closure_refused(table, match):
    def call():
        dl.prepare_dosing_day_insulin_endpoints(table, _outcome_days())
    try:
        call()
    except AssertionError as error:
        message = str(error)
        assert match in message, f"expected {match!r} in {message!r}"
        assert "user_" not in message, "a refusal never names a user"
        return
    raise AssertionError("an endpoints table that does not close was accepted")


def test_closure_passes_on_a_correct_pair():
    every = dl.prepare_dosing_day_insulin_endpoints(endpoints(), _outcome_days())
    assert len(every) == 29
    assert set(every["diagnosis_group"]) == {"type1", "type2"}
    primary = dl.prepare_dosing_day_insulin_endpoints(endpoints(), _outcome_days(PRIMARY))
    assert len(primary) == 21 and set(primary["_userId"]) == {"user_a", "user_e"}, "the type-2 user's rows leave"
    assert (primary["diagnosis_group"] == "type1").all()
    # numbers and labels as Spark hands them over
    as_text = endpoints().astype(object)
    as_text["outcome_days"] = as_text["outcome_days"].astype(str)
    assert len(dl.prepare_dosing_day_insulin_endpoints(as_text, _outcome_days())) == 29


def test_closure_refuses_an_endpoint_row_whose_day_count_is_off():
    table = endpoints()
    table.loc[_row(table, "user_a", AUTOBOLUS, "class", "RAI", "all", "all ages"), "outcome_days"] = 2
    _closure_refused(table, "autobolus, class RAI, all all ages: 2 day(s) in the endpoints table and 3 in the cohort table")


def test_closure_refuses_a_subgroup_with_days_and_no_endpoint_row():
    table = endpoints()
    table = table.drop(index=_row(table, "user_a", TEMP_BASAL, "brand", "Fiasp", "band", "6-11"))
    _closure_refused(table, "temp_basal, brand Fiasp, band 6-11: 0 day(s) in the endpoints table and 1 in the cohort table")


def test_closure_refuses_an_endpoint_row_with_no_days():
    table = endpoints()
    extra = _endpoint("user_e", AUTOBOLUS, "class", "URAI", "pediatric", "6-17", 1)   # an unknown age is not pediatric
    table = pd.concat([table, pd.DataFrame([extra])], ignore_index=True)
    _closure_refused(table, "autobolus, class URAI, pediatric 6-17: 1 day(s) in the endpoints table and 0 in the cohort table")


def test_closure_refuses_each_age_level_and_each_insulin_level():
    for insulin_level, insulin_group in [("class", "RAI"), ("brand", "Novolog")]:
        for age_level, age_group in [("band", "12-17"), ("pediatric", "6-17"), ("all", "all ages")]:
            table = endpoints()
            index = _row(table, "user_a", AUTOBOLUS, insulin_level, insulin_group, age_level, age_group)
            table.loc[index, "outcome_days"] = table.loc[index, "outcome_days"] + 1
            _closure_refused(table, f"autobolus, {insulin_level} {insulin_group}, {age_level} {age_group}")


def test_pediatric_group_takes_exactly_the_pediatric_bands():
    assert dl.PEDIATRIC_AGE_BANDS == ("6-11", "12-17")
    # user_c's adult day stays out of the pediatric group: one day there, two under every age
    table = endpoints()
    table.loc[_row(table, "user_c", AUTOBOLUS, "class", "RAI", "pediatric", "6-17"), "outcome_days"] = 2
    _closure_refused(table, "autobolus, class RAI, pediatric 6-17: 2 day(s) in the endpoints table and 1")
    # and user_a's two bands pool into it: three days, the sum of the two bands
    counted = dl._subgroup_days(_outcome_days())
    pediatric = counted[(counted["_userId"] == "user_a") & (counted["dosing_strategy"] == AUTOBOLUS)
                        & (counted["insulin_group"] == "RAI") & (counted["age_group_level"] == "pediatric")]
    assert pediatric["cohort_days"].tolist() == [3]
    assert set(counted.loc[counted["age_group_level"] == "pediatric", "_userId"]) == {"user_a", "user_c"}


def test_closure_refuses_outcome_days_outside_the_population():
    every_day = dl.prepare_dosing_day_insulin_cohort(dosing_days(), predicate=None, diagnosis_groups=None)
    raises(AssertionError, "outside the population",
           lambda: dl.prepare_dosing_day_insulin_endpoints(endpoints(), every_day))


def test_subgroup_levels_are_defined_once():
    """The level strings and the subgroup key live in cohort_constants.py; the
    staging script that writes them and the loaders that read them both import
    them, and neither types its own copy."""
    import cohort_constants
    names = ("INSULIN_GROUP_LEVEL_CLASS", "INSULIN_GROUP_LEVEL_BRAND", "AGE_GROUP_LEVEL_BAND",
             "AGE_GROUP_LEVEL_PEDIATRIC", "AGE_GROUP_LEVEL_ALL", "INSULIN_SUBGROUP_COLUMNS")
    for name in names:
        assert getattr(dl, name) is getattr(cohort_constants, name), name
    for relative in (("data_staging", "compute_glycemic_endpoints.py"), ("analysis", "utils", "data_loading.py")):
        with open(os.path.join(_HERE, "..", "..", *relative)) as source:
            tree = ast.parse(source.read())
        assigned = {node.targets[0].id for node in tree.body
                    if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)}
        assert not assigned & set(names), (relative, sorted(assigned & set(names)))


# ---------------------------------------------------------------------------
# The transition windows by insulin type
# ---------------------------------------------------------------------------

def _insulin_window(user, rank, group, in_transition, seg1, seg2, brand_count, brands, window_type,
                    insulin_class, age, band):
    """One row of transition_insulin_cohort: the evidence, the rule's four
    criteria written out one row at a time, and the verdict given by hand."""
    both_rapid_acting = brands == BOTH_RAPID_ACTING_BRANDS
    confirmed = (brand_count == 1 or both_rapid_acting) and seg1 > 0 and seg2 > 0
    return {
        "_userId": user, "tb_to_ab_seg1_start": pd.Timestamp("2024-01-01") + pd.Timedelta(days=30 * rank),
        "segment_rank": rank, "diagnosis_group": group, "is_primary_diagnosis": group in PRIMARY,
        "tb_to_ab_age_years": age, "in_transition_cohort": in_transition, "age_band": band,
        "single_brand_days_seg1": seg1, "single_brand_days_seg2": seg2, "multiple_brand_days": 0,
        "window_brand_count": brand_count, "window_brands": brands,
        "has_single_brand_day_seg1": seg1 > 0, "has_single_brand_day_seg2": seg2 > 0,
        "has_one_brand": brand_count == 1, "has_both_rapid_acting_brands_only": both_rapid_acting,
        "has_confirmed_insulin_type": confirmed,
        "window_insulin_type": window_type, "insulin_class": insulin_class,
        "in_transition_insulin_cohort": bool(in_transition) and confirmed,
    }


MULTIPLE = "multiple"
NOT_CONFIRMED = "not confirmed"
# The two rapid-acting brands on a window's single-brand days and no other brand: the brand list
# as the staging writes it (sorted, joined with "+"), and the window's insulin type.
BOTH_RAPID_ACTING_BRANDS = "Humalog+Novolog"
BOTH_RAPID_ACTING = "Novolog and Humalog"


def transition_windows():
    return pd.DataFrame([
        _insulin_window("user_a", 1, "type1", True, 3, 4, 1, "Novolog", "Novolog", "RAI", 10.0, "6-11"),
        # user_a's second window, outside the transition population
        _insulin_window("user_a", 2, "type1", False, 2, 2, 1, "Fiasp", "Fiasp", "URAI", 10.5, "6-11"),
        # one brand and no single-brand day in the autobolus period
        _insulin_window("user_b", 1, "type1 with LADA label", True, 2, 0, 1, "Humalog", NOT_CONFIRMED, None, 30.0, "18+"),
        _insulin_window("user_c", 1, "type2", True, 1, 1, 2, "Fiasp+Novolog", MULTIPLE, None, 44.0, "18+"),
        # two brands and a period with no single-brand day: "multiple" takes precedence
        _insulin_window("user_d", 1, "unknown", True, 0, 3, 2, "Humalog+Lyumjev", MULTIPLE, None, 52.0, "18+"),
        # no branded day at all, no date of birth
        _insulin_window("user_e", 1, "type1", True, 0, 0, 0, None, NOT_CONFIRMED, None, None, "unknown"),
        # the brand not on the proposed labeling is confirmed and carries its own class
        _insulin_window("user_f", 1, "lada", True, 5, 6, 1, "Apidra", "Apidra", "not on label", 15.0, "12-17"),
        _insulin_window("user_g", 1, "type1", True, 1, 1, 1, "Lyumjev", "Lyumjev", "URAI", 7.0, "6-11"),
        # the two rapid-acting brands and no other, a single-brand day in each period: confirmed
        # in the rapid-acting class, under the label of neither brand
        _insulin_window("user_h", 1, "type1", True, 2, 3, 2, BOTH_RAPID_ACTING_BRANDS, BOTH_RAPID_ACTING, "RAI", 25.0, "18+"),
        # the two rapid-acting brands and no single-brand day in the autobolus period: not confirmed
        _insulin_window("user_i", 1, "type1", True, 3, 0, 2, BOTH_RAPID_ACTING_BRANDS, NOT_CONFIRMED, None, 40.0, "18+"),
    ])


def test_consistent_transition_table_passes_and_selects_the_population():
    frame = transition_windows()
    dl.assert_transition_insulin_predicates(frame)
    got = dl.transition_insulin_predicates(frame)
    assert got["window_insulin_type"].tolist() == [
        "Novolog", "Fiasp", NOT_CONFIRMED, MULTIPLE, MULTIPLE, NOT_CONFIRMED, "Apidra", "Lyumjev",
        BOTH_RAPID_ACTING, NOT_CONFIRMED]
    assert got["insulin_class"].tolist() == ["RAI", "URAI", None, None, None, None, "not on label", "URAI", "RAI", None]
    assert got["has_both_rapid_acting_brands_only"].tolist() == [False] * 8 + [True, True]
    assert got["in_transition_insulin_cohort"].tolist() == [
        True, False, False, False, False, False, True, True, True, False]
    assert dl.prepare_transition_insulin_cohort(frame)["_userId"].tolist() == ["user_a", "user_g", "user_h"]
    every = dl.prepare_transition_insulin_cohort(frame, diagnosis_groups=None)
    assert every["_userId"].tolist() == ["user_a", "user_f", "user_g", "user_h"]
    assert len(dl.prepare_transition_insulin_cohort(frame, predicate=None, diagnosis_groups=None)) == 10
    assert dl.TRANSITION_INSULIN_COHORT_TABLE.format(suffix="_box070") == "transition_insulin_cohort_box070"


def _transition_refused(frame, column):
    raises(AssertionError, column, lambda: dl.prepare_transition_insulin_cohort(frame))


def test_wrong_single_brand_day_in_the_first_period_is_refused():
    _transition_refused(_with(transition_windows(), 4, "has_single_brand_day_seg1", True), "has_single_brand_day_seg1")


def test_wrong_single_brand_day_in_the_second_period_is_refused():
    _transition_refused(_with(transition_windows(), 2, "has_single_brand_day_seg2", True), "has_single_brand_day_seg2")


def test_wrong_has_one_brand_is_refused():
    _transition_refused(_with(transition_windows(), 3, "has_one_brand", True), "has_one_brand")


def test_wrong_has_both_rapid_acting_brands_only_is_refused():
    # a rapid-acting and an ultra-rapid-acting brand are not the two rapid-acting brands
    _transition_refused(_with(transition_windows(), 3, "has_both_rapid_acting_brands_only", True),
                        "has_both_rapid_acting_brands_only")
    _transition_refused(_with(transition_windows(), 8, "has_both_rapid_acting_brands_only", False),
                        "has_both_rapid_acting_brands_only")


def test_wrong_has_confirmed_insulin_type_is_refused():
    _transition_refused(_with(transition_windows(), 2, "has_confirmed_insulin_type", True), "has_confirmed_insulin_type")
    # the two rapid-acting brands with a single-brand day in each period are a confirmed insulin type
    _transition_refused(_with(transition_windows(), 8, "has_confirmed_insulin_type", False), "has_confirmed_insulin_type")


def test_wrong_window_insulin_type_is_refused():
    # a confirmed window must carry its one brand
    _transition_refused(_with(transition_windows(), 0, "window_insulin_type", "Fiasp"), "window_insulin_type")
    # "multiple" takes precedence over "not confirmed"
    _transition_refused(_with(transition_windows(), 4, "window_insulin_type", NOT_CONFIRMED), "window_insulin_type")
    # a window with one brand and a period short is not confirmed, and carries no brand
    _transition_refused(_with(transition_windows(), 2, "window_insulin_type", "Humalog"), "window_insulin_type")
    # the two rapid-acting brands are not "multiple", confirmed or not, and carry neither brand's name
    _transition_refused(_with(transition_windows(), 8, "window_insulin_type", MULTIPLE), "window_insulin_type")
    _transition_refused(_with(transition_windows(), 8, "window_insulin_type", "Novolog"), "window_insulin_type")
    _transition_refused(_with(transition_windows(), 9, "window_insulin_type", MULTIPLE), "window_insulin_type")


def test_wrong_transition_insulin_class_is_refused():
    _transition_refused(_with(transition_windows(), 2, "insulin_class", "RAI"), "insulin_class")   # NULL unless confirmed
    _transition_refused(_with(transition_windows(), 6, "insulin_class", "RAI"), "insulin_class")
    # the window on the two rapid-acting brands is in the rapid-acting class
    _transition_refused(_with(transition_windows(), 8, "insulin_class", None), "insulin_class")


def test_wrong_transition_age_band_is_refused():
    _transition_refused(_with(transition_windows(), 7, "age_band", "12-17"), "age_band")


def test_wrong_transition_population_column_is_refused():
    _transition_refused(_with(transition_windows(), 1, "in_transition_insulin_cohort", True),
                        "in_transition_insulin_cohort")


def test_transition_flags_as_bools_integers_and_nulls():
    expected = ["user_a", "user_f", "user_g", "user_h"]
    as_objects = transition_windows().astype({column: object for column in TRANSITION_FLAG_COLUMNS})
    as_integers = transition_windows().astype({column: int for column in TRANSITION_FLAG_COLUMNS})
    with_nulls = transition_windows().astype({column: object for column in TRANSITION_FLAG_COLUMNS})
    with_nulls.at[1, "in_transition_cohort"] = None       # outside the transition population
    with_nulls.at[2, "in_transition_insulin_cohort"] = None
    with_nulls["tb_to_ab_age_years"] = [None if pd.isna(age) else str(age) for age in with_nulls["tb_to_ab_age_years"]]
    for frame in (as_objects, as_integers, with_nulls):
        got = dl.prepare_transition_insulin_cohort(frame, diagnosis_groups=None)
        assert got["_userId"].tolist() == expected


if __name__ == "__main__":
    run_tests([
        test_consistent_dosing_day_table_passes_and_selects_the_population,
        test_dosing_day_predicates_by_hand,
        test_wrong_dosing_strategy_is_refused,
        test_missing_dosing_strategy_is_refused,
        test_day_of_both_strategies_is_refused,
        test_wrong_is_dosing_day_is_refused,
        test_wrong_is_eligible_dosing_day_is_refused,
        test_wrong_is_single_brand_day_is_refused,
        test_wrong_has_branded_dose_is_refused,
        test_wrong_insulin_class_is_refused,
        test_wrong_age_band_is_refused,
        test_wrong_population_column_is_refused,
        test_a_day_with_an_inhaled_dose_is_not_an_outcome_day,
        test_the_loop_3_flag_follows_the_version_and_no_record_is_not_loop_3,
        test_dosing_day_flags_as_bools_integers_and_nulls,
        test_closure_passes_on_a_correct_pair,
        test_closure_refuses_an_endpoint_row_whose_day_count_is_off,
        test_closure_refuses_a_subgroup_with_days_and_no_endpoint_row,
        test_closure_refuses_an_endpoint_row_with_no_days,
        test_closure_refuses_each_age_level_and_each_insulin_level,
        test_pediatric_group_takes_exactly_the_pediatric_bands,
        test_closure_refuses_outcome_days_outside_the_population,
        test_subgroup_levels_are_defined_once,
        test_consistent_transition_table_passes_and_selects_the_population,
        test_wrong_single_brand_day_in_the_first_period_is_refused,
        test_wrong_single_brand_day_in_the_second_period_is_refused,
        test_wrong_has_one_brand_is_refused,
        test_wrong_has_both_rapid_acting_brands_only_is_refused,
        test_wrong_has_confirmed_insulin_type_is_refused,
        test_wrong_window_insulin_type_is_refused,
        test_wrong_transition_insulin_class_is_refused,
        test_wrong_transition_age_band_is_refused,
        test_wrong_transition_population_column_is_refused,
        test_transition_flags_as_bools_integers_and_nulls,
    ], "data_loading insulin class offline tests")
