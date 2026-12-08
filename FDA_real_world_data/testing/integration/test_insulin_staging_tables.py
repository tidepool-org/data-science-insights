"""Integration test: the five staged tables of the insulin class analysis over the synthetic fixture.

The analysis (PLN-RFAI-0001; Test Methods, "Confirmed Insulin Class") is
staged in five tables: insulin_type_by_day, dosing_day_insulin_cohort,
dosing_day_insulin_cbg, glycemic_endpoints_dosing_days_insulin (mode
dosing_days_insulin of compute_glycemic_endpoints.py), and
transition_insulin_cohort. The nine insulin class archetypes int_user_43..51
of testing/integration/build_synthetic_bddp.py (archetypes.md, "Insulin class
cohort") are the only users whose doses carry a brand. For each of them this
test pins the rows it must have in each table, written out by hand from the
fixture's generator constants; the comment beside each expectation gives the
derivation. Every other user of the fixture must have no branded day, no
outcome day, and only "not confirmed" windows.

The raw facts behind these expectations (brands on each route, doses per day,
readings per day, dates of birth) are checked offline by
test_insulin_archetypes_offline.py. The expectations here are derived by hand
and have not been run: they are verified only when this file passes on
Databricks against the test catalog.

Run on Databricks.
"""

import math
import os
import sys
from datetime import timedelta

import pandas as pd

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/integration"
sys.path.insert(0, os.path.join(_here, "..", ".."))
sys.path.insert(0, os.path.join(_here, "..", "..", "data_staging"))

from testing.integration import build_synthetic_bddp as fixture  # noqa: E402
from testing.integration import run_pipeline  # noqa: E402
import cohort_constants as cc  # type: ignore # noqa: E402
from compute_glycemic_endpoints import (  # type: ignore # noqa: E402
    AGE_GROUP_LEVEL_ALL,
    AGE_GROUP_LEVEL_BAND,
    AGE_GROUP_LEVEL_PEDIATRIC,
    INSULIN_GROUP_LEVEL_BRAND,
    INSULIN_GROUP_LEVEL_CLASS,
)


# ---------------------------------------------------------------------------
# Constants of the fixture the expectations are written from
# ---------------------------------------------------------------------------

INSULIN_USERS = tuple(f"int_user_{number}" for number in range(43, 52))
TRANSITION_USERS = ("int_user_43", "int_user_44", "int_user_45", "int_user_46")

START = fixture.INSULIN_START                 # day 0 = 2024-03-04
DOSES = fixture.INSULIN_DOSES_PER_DAY         # 10 automated doses on an ordinary day
FULL = fixture.INSULIN_FULL_DAY_READINGS      # 288 readings a day
MGDL = fixture.INSULIN_GLUCOSE_MGDL           # Novolog 120, Humalog 150, Fiasp 110, Lyumjev 130, Apidra 145
TEMP_BASAL = cc.DOSING_STRATEGY_TEMP_BASAL
AUTOBOLUS = cc.DOSING_STRATEGY_AUTOBOLUS
ADULT = "18+"
PLUGIN = fixture.INSULIN_ROUTE_PLUGIN
APPLE_HEALTH = fixture.INSULIN_ROUTE_APPLE_HEALTH


def _missing(value):
    return value is None or (isinstance(value, float) and math.isnan(value)) or value is pd.NaT


def _same(observed, expected):
    """Equal values, None equal to NaN, floats to 1e-6."""
    if _missing(expected):
        return _missing(observed)
    if isinstance(expected, float):
        return not _missing(observed) and abs(float(observed) - expected) < 1e-6
    if isinstance(expected, bool):
        return bool(observed) is expected
    return observed == expected


def _check_row(label, row, expected):
    wrong = {column: (row[column], value) for column, value in expected.items() if not _same(row[column], value)}
    assert not wrong, f"{label}: (observed, expected) {wrong}"


def _days(first, last, facts):
    """The same expected facts on days `first`..`last` (day indices from START, both ends included)."""
    return {day_index: facts for day_index in range(first, last + 1)}


def _merge(*plans):
    merged = {}
    for plan in plans:
        merged.update(plan)
    return merged


def _with_day_index(frame):
    frame = frame.copy()
    frame["day_index"] = (pd.to_datetime(frame["day"]) - pd.Timestamp(START)).dt.days
    return frame


# ---------------------------------------------------------------------------
# Expected days: one dict per (user, day index) carrying what tables 1 to 3 read
# ---------------------------------------------------------------------------

def single_brand_day(strategy, brand, branded, route=PLUGIN, inhaled=0, readings=FULL, band=ADULT,
                     diagnosis="type1", ab_day=None):
    """A day whose branded doses all carry `brand`: brand_count 1, the brand its own type,
    the brand's class (cohort_constants.INSULIN_CLASS_OF_BRAND). The day is an outcome day
    when it holds at least MIN_DAILY_CBG_COUNT (201) readings and no dose of an inhaled insulin
    (MC, 2026-12-07: a day with an inhaled dose is not analyzed): every other criterion
    passes for these users (Loop 3.2.0, or no version before 2024-07-13; age 6 or more;
    no pump-settings record)."""
    return dict(
        strategy=strategy, branded_doses=branded, inhaled_doses=inhaled, brand_count=1, brands=brand,
        insulin_type=brand, insulin_class=cc.insulin_class(brand), is_single_brand_day=True,
        branded_doses_plugin=branded if route == PLUGIN else 0,
        branded_doses_apple_health=branded if route == APPLE_HEALTH else 0,
        readings=readings, mgdl=MGDL[brand], band=band, diagnosis=diagnosis,
        in_population=readings >= cc.MIN_DAILY_CBG_COUNT and inhaled == 0,
    )


def unbranded_day(strategy, readings=FULL, band=ADULT):
    """A day whose doses carry no brand: no row in insulin_type_by_day, so the cohort
    table carries has_branded_dose false, counts of 0, no type, and no outcome day."""
    return dict(strategy=strategy, branded_doses=0, inhaled_doses=0, brand_count=0, brands=None,
                insulin_type=None, insulin_class=None, is_single_brand_day=False,
                branded_doses_plugin=0, branded_doses_apple_health=0,
                readings=readings, mgdl=fixture.INSULIN_UNBRANDED_DAY_MGDL, band=band, diagnosis="type1",
                in_population=False)


# int_user_45's switch day (day 13): 12 Humalog and 8 Fiasp temporary basals. Two brands,
# joined in alphabetical order by "+"; the type is the brand with the most doses, Humalog
# (12 > 8), class RAI; not a single-brand day, so not an outcome day.
SWITCH_DAY = dict(
    strategy=TEMP_BASAL,
    branded_doses=fixture.INSULIN_SWITCH_DAY_HUMALOG_DOSES + fixture.INSULIN_SWITCH_DAY_FIASP_DOSES,  # 20
    inhaled_doses=0, brand_count=2, brands="Fiasp" + cc.BRAND_SEPARATOR + "Humalog",
    insulin_type="Humalog", insulin_class=cc.INSULIN_CLASS_RAPID_ACTING, is_single_brand_day=False,
    branded_doses_plugin=20, branded_doses_apple_health=0,
    readings=FULL, mgdl=fixture.INSULIN_TWO_BRAND_DAY_MGDL, band=ADULT, diagnosis="type1", in_population=False,
)


def _pediatric_band(day_index):
    # INSULIN_PEDIATRIC_DATE_OF_BIRTH = 2012-03-11: age 11.9 on day 6, 12.0 on day 7 (2024-03-11).
    return "6-11" if day_index < fixture.INSULIN_PEDIATRIC_BIRTHDAY_DAY else "12-17"


EXPECTED_DAYS = {
    # 14 temporary-basal days of 10 NovoLog basals, then 14 autobolus days of 10 NovoLog
    # automated boluses (the plugin's spelling, read as Novolog); every day an outcome day.
    "int_user_43": _merge(_days(0, 13, single_brand_day(TEMP_BASAL, "Novolog", DOSES)),
                          _days(14, 27, single_brand_day(AUTOBOLUS, "Novolog", DOSES))),
    # The same on the Apple Health route only, Lyumjev (class URAI).
    "int_user_44": _merge(_days(0, 13, single_brand_day(TEMP_BASAL, "Lyumjev", DOSES, route=APPLE_HEALTH)),
                          _days(14, 27, single_brand_day(AUTOBOLUS, "Lyumjev", DOSES, route=APPLE_HEALTH))),
    # Humalog temporary-basal days 0-12, the switch day 13, Fiasp autobolus days 14-27.
    "int_user_45": _merge(_days(0, 12, single_brand_day(TEMP_BASAL, "Humalog", DOSES)),
                          {fixture.INSULIN_SWITCH_DAY: SWITCH_DAY},
                          _days(14, 27, single_brand_day(AUTOBOLUS, "Fiasp", DOSES))),
    # Unbranded temporary-basal days 0-13, Novolog autobolus days 14-27.
    "int_user_46": _merge(_days(0, 13, unbranded_day(TEMP_BASAL)),
                          _days(14, 27, single_brand_day(AUTOBOLUS, "Novolog", DOSES))),
    # 28 Fiasp temporary-basal days; band 6-11 on days 0-6 and 12-17 on days 7-27.
    "int_user_47": {d: single_brand_day(TEMP_BASAL, "Fiasp", DOSES, band=_pediatric_band(d)) for d in range(28)},
    # Day 0: 2 automated boluses and 10 temporary basals, a temporary-basal day (fewer than 3
    # boluses), 12 branded doses. Day 1: 3 and 10, an autobolus day, 13 branded doses. Day 2:
    # 200 readings, under the floor of 201, not an outcome day. Day 3: 201 readings, an
    # outcome day. Days 2-27: 10 automated boluses.
    "int_user_48": _merge(
        {0: single_brand_day(TEMP_BASAL, "Novolog", 12)},
        {1: single_brand_day(AUTOBOLUS, "Novolog", 13)},
        {2: single_brand_day(AUTOBOLUS, "Novolog", DOSES, readings=fixture.INSULIN_EDGE_BELOW_COVERAGE_READINGS)},
        {3: single_brand_day(AUTOBOLUS, "Novolog", DOSES, readings=fixture.INSULIN_EDGE_AT_COVERAGE_READINGS)},
        _days(4, 27, single_brand_day(AUTOBOLUS, "Novolog", DOSES))),
    # Days 0-3: 3 Apidra automated boluses and 4 Afrezza doses; the inhaled doses are counted,
    # the type is Apidra, class "not on label", and the days are not outcome days (an inhaled
    # dose; MC, 2026-12-07). Days 4-27: 10 Apidra automated boluses.
    "int_user_49": _merge(_days(0, 3, single_brand_day(AUTOBOLUS, "Apidra", 3, inhaled=4)),
                          _days(4, 27, single_brand_day(AUTOBOLUS, "Apidra", DOSES))),
    # 28 Novolog autobolus days of a type 2 user: rows and outcome days, group a column.
    "int_user_50": _days(0, 27, single_brand_day(AUTOBOLUS, "Novolog", DOSES, diagnosis="type2")),
    # Novolog autobolus days 0-13, Humalog autobolus days 14-27.
    "int_user_51": _merge(_days(0, 13, single_brand_day(AUTOBOLUS, "Novolog", DOSES)),
                          _days(14, 27, single_brand_day(AUTOBOLUS, "Humalog", DOSES))),
}


# ---------------------------------------------------------------------------
# Expected endpoint rows (table 4), one per user and subgroup
# ---------------------------------------------------------------------------

def _subgroups(user, strategy, insulin_groups, age_groups, outcome_days, cbg_count, mean_glucose):
    """One expected row per (insulin group, age group) pair, all with the same values.
    Every reading is in 70-180, so time in range is 100 and no hypoglycemic event forms."""
    return {
        (user, strategy, insulin_level, insulin_group, age_level, age_group):
            dict(outcome_days=outcome_days, cbg_count=cbg_count, mean_glucose=mean_glucose, tir=100.0, hypo_events=0)
        for insulin_level, insulin_group in insulin_groups
        for age_level, age_group in age_groups
    }


def _class_and_brand(brand):
    return [(INSULIN_GROUP_LEVEL_CLASS, cc.insulin_class(brand)), (INSULIN_GROUP_LEVEL_BRAND, brand)]


ADULT_AGES = [(AGE_GROUP_LEVEL_BAND, ADULT), (AGE_GROUP_LEVEL_ALL, cc.AGE_GROUP_ALL)]

EXPECTED_ENDPOINTS = _merge(
    # int_user_43: 14 days of each strategy, 14 x 288 = 4,032 readings at 120.
    _subgroups("int_user_43", TEMP_BASAL, _class_and_brand("Novolog"), ADULT_AGES, 14, 14 * FULL, MGDL["Novolog"]),
    _subgroups("int_user_43", AUTOBOLUS, _class_and_brand("Novolog"), ADULT_AGES, 14, 14 * FULL, MGDL["Novolog"]),
    # int_user_44: the same counts, Lyumjev (URAI) at 130.
    _subgroups("int_user_44", TEMP_BASAL, _class_and_brand("Lyumjev"), ADULT_AGES, 14, 14 * FULL, MGDL["Lyumjev"]),
    _subgroups("int_user_44", AUTOBOLUS, _class_and_brand("Lyumjev"), ADULT_AGES, 14, 14 * FULL, MGDL["Lyumjev"]),
    # int_user_45: 13 Humalog temporary-basal outcome days (the switch day is not one),
    # 13 x 288 = 3,744 readings at 150; 14 Fiasp autobolus days, 4,032 readings at 110.
    _subgroups("int_user_45", TEMP_BASAL, _class_and_brand("Humalog"), ADULT_AGES, 13, 13 * FULL, MGDL["Humalog"]),
    _subgroups("int_user_45", AUTOBOLUS, _class_and_brand("Fiasp"), ADULT_AGES, 14, 14 * FULL, MGDL["Fiasp"]),
    # int_user_46: only the 14 Novolog autobolus days are outcome days.
    _subgroups("int_user_46", AUTOBOLUS, _class_and_brand("Novolog"), ADULT_AGES, 14, 14 * FULL, MGDL["Novolog"]),
    # int_user_47: temporary basal only. Band 6-11 holds days 0-6 (7 x 288 = 2,016 readings),
    # band 12-17 days 7-27 (21 x 288 = 6,048); the pediatric group 6-17 and every age hold all
    # 28 days (8,064); at 110.
    _subgroups("int_user_47", TEMP_BASAL, _class_and_brand("Fiasp"), [(AGE_GROUP_LEVEL_BAND, "6-11")],
               7, 7 * FULL, MGDL["Fiasp"]),
    _subgroups("int_user_47", TEMP_BASAL, _class_and_brand("Fiasp"), [(AGE_GROUP_LEVEL_BAND, "12-17")],
               21, 21 * FULL, MGDL["Fiasp"]),
    _subgroups("int_user_47", TEMP_BASAL, _class_and_brand("Fiasp"),
               [(AGE_GROUP_LEVEL_PEDIATRIC, cc.AGE_GROUP_PEDIATRIC), (AGE_GROUP_LEVEL_ALL, cc.AGE_GROUP_ALL)],
               28, 28 * FULL, MGDL["Fiasp"]),
    # int_user_48: temporary basal on day 0 only (288 readings); autobolus outcome days are
    # day 1, day 3, and days 4-27 = 26 days (day 2 fails coverage), 288 + 201 + 24 x 288 = 7,401
    # readings; at 120.
    _subgroups("int_user_48", TEMP_BASAL, _class_and_brand("Novolog"), ADULT_AGES, 1, FULL, MGDL["Novolog"]),
    _subgroups("int_user_48", AUTOBOLUS, _class_and_brand("Novolog"), ADULT_AGES,
               26, FULL + fixture.INSULIN_EDGE_AT_COVERAGE_READINGS + 24 * FULL, MGDL["Novolog"]),
    # int_user_49: 24 Apidra autobolus days (days 4-27; days 0-3 carry an inhaled dose), class
    # "not on label", 6,912 readings at 145.
    _subgroups("int_user_49", AUTOBOLUS, _class_and_brand("Apidra"), ADULT_AGES, 24, 24 * FULL, MGDL["Apidra"]),
    # int_user_50: 28 Novolog autobolus days, 8,064 readings at 120 (the endpoints table
    # does not read the diagnosis group).
    _subgroups("int_user_50", AUTOBOLUS, _class_and_brand("Novolog"), ADULT_AGES, 28, 28 * FULL, MGDL["Novolog"]),
    # int_user_51: the RAI class row covers both brands' 28 days, mean (120 + 150) / 2 = 135
    # (equal readings each); each brand row covers its 14 days at its own value.
    _subgroups("int_user_51", AUTOBOLUS, [(INSULIN_GROUP_LEVEL_CLASS, cc.INSULIN_CLASS_RAPID_ACTING)], ADULT_AGES,
               28, 28 * FULL, (MGDL["Novolog"] + MGDL["Humalog"]) / 2),
    _subgroups("int_user_51", AUTOBOLUS, [(INSULIN_GROUP_LEVEL_BRAND, "Novolog")], ADULT_AGES,
               14, 14 * FULL, MGDL["Novolog"]),
    _subgroups("int_user_51", AUTOBOLUS, [(INSULIN_GROUP_LEVEL_BRAND, "Humalog")], ADULT_AGES,
               14, 14 * FULL, MGDL["Humalog"]),
)


# ---------------------------------------------------------------------------
# Expected windows (table 5)
# ---------------------------------------------------------------------------

# Each transition user spans exactly 28 days, so it has one window, days 0-27: period 1
# 2024-03-04..03-17, period 2 2024-03-18..03-31, rank 1, in the transition cohort (full
# glucose, Loop 3.2.0 or no version before 2024-07-13, adult, no pump-settings record).
WINDOW_DATES = dict(
    tb_to_ab_seg1_start=START,
    tb_to_ab_seg1_end=START + timedelta(days=13),
    tb_to_ab_seg2_start=START + timedelta(days=14),
    tb_to_ab_seg2_end=START + timedelta(days=27),
    segment_rank=1, in_transition_cohort=True, diagnosis_group="type1", age_band=ADULT,
)
EXPECTED_WINDOWS = {
    # 14 Novolog single-brand days in each period: confirmed Novolog, RAI.
    "int_user_43": dict(single_brand_days_seg1=14, single_brand_days_seg2=14, multiple_brand_days=0,
                        window_brand_count=1, window_brands="Novolog", has_single_brand_day_seg1=True,
                        has_single_brand_day_seg2=True, has_one_brand=True, has_both_rapid_acting_brands_only=False,
                        has_confirmed_insulin_type=True,
                        window_insulin_type="Novolog", insulin_class=cc.INSULIN_CLASS_RAPID_ACTING,
                        in_transition_insulin_cohort=True),
    # The Apple Health route alone names Lyumjev: confirmed Lyumjev, URAI.
    "int_user_44": dict(single_brand_days_seg1=14, single_brand_days_seg2=14, multiple_brand_days=0,
                        window_brand_count=1, window_brands="Lyumjev", has_single_brand_day_seg1=True,
                        has_single_brand_day_seg2=True, has_one_brand=True, has_both_rapid_acting_brands_only=False,
                        has_confirmed_insulin_type=True,
                        window_insulin_type="Lyumjev", insulin_class=cc.INSULIN_CLASS_ULTRA_RAPID_ACTING,
                        in_transition_insulin_cohort=True),
    # 13 Humalog single-brand days in period 1 (the switch day is not one, and is counted
    # among the days of more than one brand), 14 Fiasp in period 2: a rapid-acting and an
    # ultra-rapid-acting brand, "multiple".
    "int_user_45": dict(single_brand_days_seg1=13, single_brand_days_seg2=14, multiple_brand_days=1,
                        window_brand_count=2, window_brands="Fiasp" + cc.BRAND_SEPARATOR + "Humalog",
                        has_single_brand_day_seg1=True, has_single_brand_day_seg2=True, has_one_brand=False,
                        has_both_rapid_acting_brands_only=False,
                        has_confirmed_insulin_type=False, window_insulin_type=cc.WINDOW_INSULIN_MULTIPLE,
                        insulin_class=None, in_transition_insulin_cohort=False),
    # No branded day in period 1, 14 Novolog days in period 2: one brand and an empty period,
    # "not confirmed".
    "int_user_46": dict(single_brand_days_seg1=0, single_brand_days_seg2=14, multiple_brand_days=0,
                        window_brand_count=1, window_brands="Novolog", has_single_brand_day_seg1=False,
                        has_single_brand_day_seg2=True, has_one_brand=True, has_both_rapid_acting_brands_only=False,
                        has_confirmed_insulin_type=False,
                        window_insulin_type=cc.WINDOW_INSULIN_NOT_CONFIRMED, insulin_class=None,
                        in_transition_insulin_cohort=False),
}
# Every window of any other user has no branded day: zero counts, "not confirmed".
UNBRANDED_WINDOW = dict(single_brand_days_seg1=0, single_brand_days_seg2=0, multiple_brand_days=0,
                        window_brand_count=0, window_brands=None, has_both_rapid_acting_brands_only=False,
                        has_confirmed_insulin_type=False,
                        window_insulin_type=cc.WINDOW_INSULIN_NOT_CONFIRMED, insulin_class=None,
                        in_transition_insulin_cohort=False)


# Held back (MC, 2026-12-05): while the nine users are out of the fixture the harness builds no
# insulin table; stop with the reason before touching Spark. The runner leaves this file out
# (HELD_BACK_TESTS); set the flag False and rebuild with run_pipeline.main(spark) to run it.
assert not fixture.INSULIN_USERS_HELD_BACK, (
    "the insulin class users are held back (build_synthetic_bddp.INSULIN_USERS_HELD_BACK), so the test "
    "catalog holds no insulin table; set the flag False and rebuild with run_pipeline.main(spark) first")
spark = run_pipeline.get_spark()

with run_pipeline.session(spark):
    tables = run_pipeline.TABLES

    # ── Table 1: insulin_type_by_day ──────────────────────────────────────
    by_day = _with_day_index(spark.table(tables["insulin_type_by_day"]).toPandas())
    assert set(by_day["_userId"]) == set(INSULIN_USERS), \
        f"only the nine insulin class users carry a brand; got {sorted(set(by_day['_userId']))}"
    for user, plan in EXPECTED_DAYS.items():
        rows = by_day[by_day["_userId"] == user].set_index("day_index")
        branded_days = sorted(d for d, facts in plan.items() if facts["brand_count"] > 0)
        assert sorted(rows.index) == branded_days, (user, sorted(rows.index), branded_days)
        for day_index in branded_days:
            facts = plan[day_index]
            _check_row(f"insulin_type_by_day {user} day {day_index}", rows.loc[day_index], dict(
                branded_doses=facts["branded_doses"], inhaled_doses=facts["inhaled_doses"],
                brand_count=facts["brand_count"], brands=facts["brands"], insulin_type=facts["insulin_type"],
                insulin_class=facts["insulin_class"], is_single_brand_day=facts["is_single_brand_day"],
                branded_doses_plugin=facts["branded_doses_plugin"],
                branded_doses_apple_health=facts["branded_doses_apple_health"],
                route_disagreement_doses=0, has_route_disagreement=False))
    print("PASS: insulin_type_by_day holds the branded days of the nine users and no other")

    # ── Table 2: dosing_day_insulin_cohort ────────────────────────────────
    cohort = _with_day_index(spark.table(tables["dosing_day_insulin_cohort"]).toPandas())
    others = cohort[~cohort["_userId"].isin(INSULIN_USERS)]
    assert not others["has_branded_dose"].astype(bool).any() and not others["in_dosing_day_insulin_cohort"].astype(bool).any(), \
        "no other user has a branded day, so none has an outcome day"
    for user, plan in EXPECTED_DAYS.items():
        rows = cohort[cohort["_userId"] == user].set_index("day_index")
        # One row per day of the day table: all 28 days carry an automated dose.
        assert sorted(rows.index) == list(range(fixture.INSULIN_DAYS)), (user, sorted(rows.index))
        for day_index, facts in plan.items():
            coverage_ok = facts["readings"] >= cc.MIN_DAILY_CBG_COUNT
            _check_row(f"dosing_day_insulin_cohort {user} day {day_index}", rows.loc[day_index], dict(
                dosing_strategy=facts["strategy"], is_ab_day=facts["strategy"] == AUTOBOLUS,
                is_temp_basal_day=facts["strategy"] == TEMP_BASAL, is_dosing_day=True,
                is_version_eligible=True, is_age_eligible=True, is_settings_within_guardrails=True,
                is_eligible_dosing_day=True, cbg_day_count=facts["readings"], is_coverage_ok=coverage_ok,
                has_branded_dose=facts["brand_count"] > 0, brand_count=facts["brand_count"],
                branded_doses=facts["branded_doses"], insulin_type=facts["insulin_type"],
                insulin_class=facts["insulin_class"], is_single_brand_day=facts["is_single_brand_day"],
                inhaled_doses=facts["inhaled_doses"], has_inhaled_dose=facts["inhaled_doses"] > 0,
                age_band=facts["band"], diagnosis_group=facts["diagnosis"],
                is_primary_diagnosis=facts["diagnosis"] in cc.PRIMARY_DIAGNOSIS_GROUPS,
                in_dosing_day_insulin_cohort=facts["in_population"]))
    # The age on the day, cut to one decimal: 4,382 / 365.25 = 11.997 -> 11.9 on day 6 and
    # 4,383 / 365.25 = 12.0 on day 7.
    pediatric = cohort[cohort["_userId"] == "int_user_47"].set_index("day_index")
    birthday = fixture.INSULIN_PEDIATRIC_BIRTHDAY_DAY
    assert _same(pediatric.loc[birthday - 1, "age_years"], 11.9), pediatric.loc[birthday - 1, "age_years"]
    assert _same(pediatric.loc[birthday, "age_years"], 12.0), pediatric.loc[birthday, "age_years"]
    print("PASS: dosing_day_insulin_cohort carries each day's strategy, brand, coverage, band, and group")

    # ── Table 3: dosing_day_insulin_cbg ───────────────────────────────────
    # One row per plausible reading of an outcome day, with that day's strategy, class,
    # type, and band: the expected days with in_population, each with its readings.
    readings = _with_day_index(spark.table(tables["dosing_day_insulin_cbg"]).toPandas())
    assert set(readings["_userId"]) == set(INSULIN_USERS), sorted(set(readings["_userId"]))
    grouped = readings.groupby(["_userId", "day_index", "dosing_strategy", "insulin_class", "insulin_type", "age_band"])
    observed = {key: (len(group), group["cbg_mg_dl"].min(), group["cbg_mg_dl"].max()) for key, group in grouped}
    expected = {
        (user, day_index, facts["strategy"], facts["insulin_class"], facts["insulin_type"], facts["band"]):
            (facts["readings"], facts["mgdl"], facts["mgdl"])
        for user, plan in EXPECTED_DAYS.items()
        for day_index, facts in plan.items() if facts["in_population"]
    }
    assert set(observed) == set(expected), (sorted(set(observed) ^ set(expected)))[:10]
    for key, (count, low, high) in expected.items():
        assert observed[key][0] == count and _same(observed[key][1], low) and _same(observed[key][2], high), \
            (key, observed[key], (count, low, high))
    print("PASS: dosing_day_insulin_cbg holds the readings of the outcome days and no other")

    # ── Table 4: glycemic_endpoints_dosing_days_insulin ───────────────────
    endpoints = spark.table(tables["glycemic_endpoints_dosing_days_insulin"]).toPandas()
    key_columns = ["_userId", "dosing_strategy", "insulin_group_level", "insulin_group", "age_group_level", "age_group"]
    by_key = {tuple(record[column] for column in key_columns): record for record in endpoints.to_dict("records")}
    assert len(by_key) == len(endpoints), "one row per user and subgroup"
    assert set(by_key) == set(EXPECTED_ENDPOINTS), sorted(set(by_key) ^ set(EXPECTED_ENDPOINTS))[:10]
    for key, values in EXPECTED_ENDPOINTS.items():
        _check_row(f"endpoints {key}", by_key[key], values)
    print("PASS: glycemic_endpoints_dosing_days_insulin holds the expected subgroups and values")

    # ── Table 5: transition_insulin_cohort ────────────────────────────────
    windows = spark.table(tables["transition_insulin_cohort"]).toPandas()
    transition_cohort = spark.table(tables["transition_cohort"]).toPandas()
    assert len(windows) == len(transition_cohort), "one row per window of the transition cohort table"
    for user in INSULIN_USERS:
        rows = windows[windows["_userId"] == user]
        if user not in TRANSITION_USERS:
            # int_user_47 is temporary basal throughout and 48-51 have 13 or fewer temporary-basal
            # days, so none has the 12 of 14 the first period needs.
            assert rows.empty, f"{user} has no window"
            continue
        assert len(rows) == 1, (user, len(rows))
        row = rows.iloc[0]
        _check_row(f"transition_insulin_cohort {user}", row, dict(WINDOW_DATES, **EXPECTED_WINDOWS[user]))
    for _, row in windows[~windows["_userId"].isin(INSULIN_USERS)].iterrows():
        _check_row(f"transition_insulin_cohort {row['_userId']} {row['tb_to_ab_seg1_start']}", row, UNBRANDED_WINDOW)
    print("PASS: transition_insulin_cohort: confirmed Novolog and Lyumjev, multiple, not confirmed, and no other brand")

    print("\nAll integration assertions for the insulin class staging tables passed.")
