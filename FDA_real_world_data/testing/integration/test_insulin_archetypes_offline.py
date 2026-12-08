"""Offline test of the insulin class archetypes of the shared synthetic fixture (no Spark).

The nine users int_user_43..51 of testing/integration/build_synthetic_bddp.py
exist for the insulin class analysis (PLN-RFAI-0001). The staging reads the
brand of a dose from the plugin's insulinFormulation ($.simple.brand) or from
the Apple Health payload key com.loopkit.InsulinKit.MetadataKeyInsulinType
(data_staging/export_loop_dose_classification.py). This test builds the
fixture rows in pandas and checks the raw facts the staging will read, per
archetype: the route of each dose and the brand string it carries, the days,
the automated boluses, temporary basals, and logged inhaled doses of each
day, the glucose readings of each day (the 200- and 201-reading days
included), and the dates of birth and diagnosis types the builders write.
What the staging makes of these facts is pinned on Databricks by
test_insulin_staging_tables.py.

Run locally:
  python testing/integration/test_insulin_archetypes_offline.py
"""

import contextlib
import json
import math
import os
import re
import sys
from collections import Counter
from datetime import datetime, timedelta

import pandas as pd

_here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..", "..", "data_staging")))
sys.path.insert(0, _here)

import build_synthetic_bddp as fixture  # type: ignore # noqa: E402
import build_synthetic_nma_bddp as nma_fixture  # type: ignore # noqa: E402
import cohort_constants  # type: ignore # noqa: E402
from export_loop_dose_classification import (  # type: ignore # noqa: E402
    DECISION_WINDOW_SECONDS,
    LOOP_APP_IDENTIFIER_PATTERN,
)
from offline_test_helpers import run_tests  # noqa: E402


# The nine insulin class archetypes, in the order of archetypes.md.
INSULIN_USERS = tuple(f"int_user_{number}" for number in range(43, 52))

DOSES = fixture.INSULIN_DOSES_PER_DAY        # 10 automated doses on an ordinary day
FULL = fixture.INSULIN_FULL_DAY_READINGS     # 288 readings
MGDL = fixture.INSULIN_GLUCOSE_MGDL


def _day_plan(first, last, automated_boluses=0, temp_basals=0, brands=None, inhaled=0, readings=FULL, mgdl=None):
    """The expected raw facts of days `first`..`last` (day indices from INSULIN_START, both ends included)."""
    facts = dict(automated_boluses=automated_boluses, temp_basals=temp_basals,
                 brands=dict(brands or {}), inhaled=inhaled, readings=readings, mgdl=mgdl)
    return {day_index: facts for day_index in range(first, last + 1)}


def _merge(*plans):
    merged = {}
    for plan in plans:
        merged.update(plan)
    return merged


# What each archetype's days hold, written out by hand from the generator's
# constants (build_synthetic_bddp.py, the insulin class block). `brands` counts
# the doses of each brand among the day's branded (non-inhaled) doses.
EXPECTED_DAYS = {
    # Days 0-13: ten NovoLog temporary basals; days 14-27: ten NovoLog automated boluses; 120 mg/dL.
    "int_user_43": _merge(
        _day_plan(0, 13, temp_basals=DOSES, brands={"Novolog": DOSES}, mgdl=MGDL["Novolog"]),
        _day_plan(14, 27, automated_boluses=DOSES, brands={"Novolog": DOSES}, mgdl=MGDL["Novolog"])),
    # The same shape on the Apple Health route, Lyumjev, 130 mg/dL.
    "int_user_44": _merge(
        _day_plan(0, 13, temp_basals=DOSES, brands={"Lyumjev": DOSES}, mgdl=MGDL["Lyumjev"]),
        _day_plan(14, 27, automated_boluses=DOSES, brands={"Lyumjev": DOSES}, mgdl=MGDL["Lyumjev"])),
    # Days 0-12 Humalog temporary basals (150); day 13 twelve Humalog and eight Fiasp
    # temporary basals (160); days 14-27 Fiasp automated boluses (110).
    "int_user_45": _merge(
        _day_plan(0, 12, temp_basals=DOSES, brands={"Humalog": DOSES}, mgdl=MGDL["Humalog"]),
        _day_plan(13, 13, temp_basals=fixture.INSULIN_SWITCH_DAY_HUMALOG_DOSES + fixture.INSULIN_SWITCH_DAY_FIASP_DOSES,
                  brands={"Humalog": fixture.INSULIN_SWITCH_DAY_HUMALOG_DOSES,
                          "Fiasp": fixture.INSULIN_SWITCH_DAY_FIASP_DOSES},
                  mgdl=fixture.INSULIN_TWO_BRAND_DAY_MGDL),
        _day_plan(14, 27, automated_boluses=DOSES, brands={"Fiasp": DOSES}, mgdl=MGDL["Fiasp"])),
    # Days 0-13 temporary basals with no brand (125); days 14-27 Novolog automated boluses (120).
    "int_user_46": _merge(
        _day_plan(0, 13, temp_basals=DOSES, brands={}, mgdl=fixture.INSULIN_UNBRANDED_DAY_MGDL),
        _day_plan(14, 27, automated_boluses=DOSES, brands={"Novolog": DOSES}, mgdl=MGDL["Novolog"])),
    # Days 0-27 Fiasp temporary basals (110).
    "int_user_47": _day_plan(0, 27, temp_basals=DOSES, brands={"Fiasp": DOSES}, mgdl=MGDL["Fiasp"]),
    # Day 0: two automated boluses and ten temporary basals; day 1: three and ten; days 2-27
    # ten automated boluses; day 2 holds 200 readings and day 3 201; all Novolog (120).
    "int_user_48": _merge(
        _day_plan(0, 0, automated_boluses=2, temp_basals=10, brands={"Novolog": 12}, mgdl=MGDL["Novolog"]),
        _day_plan(1, 1, automated_boluses=3, temp_basals=10, brands={"Novolog": 13}, mgdl=MGDL["Novolog"]),
        _day_plan(2, 2, automated_boluses=DOSES, brands={"Novolog": DOSES}, readings=200, mgdl=MGDL["Novolog"]),
        _day_plan(3, 3, automated_boluses=DOSES, brands={"Novolog": DOSES}, readings=201, mgdl=MGDL["Novolog"]),
        _day_plan(4, 27, automated_boluses=DOSES, brands={"Novolog": DOSES}, mgdl=MGDL["Novolog"])),
    # Days 0-3: three Apidra automated boluses and four logged Afrezza doses; days 4-27 ten
    # Apidra automated boluses; 145 mg/dL.
    "int_user_49": _merge(
        _day_plan(0, 3, automated_boluses=3, brands={"Apidra": 3}, inhaled=4, mgdl=MGDL["Apidra"]),
        _day_plan(4, 27, automated_boluses=DOSES, brands={"Apidra": DOSES}, mgdl=MGDL["Apidra"])),
    # Days 0-27 Novolog automated boluses (120).
    "int_user_50": _day_plan(0, 27, automated_boluses=DOSES, brands={"Novolog": DOSES}, mgdl=MGDL["Novolog"]),
    # Days 0-13 Novolog (120), days 14-27 Humalog (150), automated boluses.
    "int_user_51": _merge(
        _day_plan(0, 13, automated_boluses=DOSES, brands={"Novolog": DOSES}, mgdl=MGDL["Novolog"]),
        _day_plan(14, 27, automated_boluses=DOSES, brands={"Humalog": DOSES}, mgdl=MGDL["Humalog"])),
}

# The route every dose of the user is uploaded by.
EXPECTED_ROUTE = {user: "plugin" for user in INSULIN_USERS}
EXPECTED_ROUTE["int_user_44"] = "apple_health"


# ---------------------------------------------------------------------------
# Reading the raw rows as the staging does
# ---------------------------------------------------------------------------

def _json(text):
    return json.loads(text) if isinstance(text, str) else {}


def _route(origin):
    """The classifier's route: Apple Health by the origin name, plugin by an origin version."""
    parsed = _json(origin)
    if parsed.get("name") == "com.apple.HealthKit":
        return "apple_health"
    return "plugin" if parsed.get("version") is not None else "other"


def _frame(user_id):
    frame = pd.DataFrame(fixture.INSULIN_ARCHETYPES[user_id]())
    frame["timestamp"] = pd.to_datetime(frame["time_string"].str.replace("Z", "", regex=False))
    frame["day_index"] = (frame["timestamp"].dt.normalize() - pd.Timestamp(fixture.INSULIN_START)).dt.days
    return frame


def _doses(frame):
    """The bolus and basal rows with their route, the raw brand on each route, the
    brand the staging reads, and whether a rule the fixture relies on makes the dose
    automated: a Loop decision 0 to DECISION_WINDOW_SECONDS before it on the same day
    (for a bolus also a subType other than normal), or on Apple Health LoopKit's
    automatically-issued key at 1 from a source named Loop."""
    decisions = frame[(frame["type"] == "dosingDecision") & (frame["reason"] == "loop")]
    doses = frame[frame["type"].isin(["bolus", "basal"])].copy()
    doses["route"] = doses["origin"].map(_route)
    doses["plugin_brand_raw"] = doses["insulinFormulation"].map(lambda t: _json(t).get("simple", {}).get("brand"))
    doses["health_brand_raw"] = doses["payload"].map(lambda t: _json(t).get(fixture.INSULIN_TYPE_METADATA_KEY))
    doses["brand"] = [cohort_constants.insulin_brand(p) or cohort_constants.insulin_brand(h)
                      for p, h in zip(doses["plugin_brand_raw"], doses["health_brand_raw"])]

    def automated(row):
        if row["route"] == "apple_health":
            source = _json(row["origin"]).get("payload", {}).get("sourceRevision", {}).get("source", {})
            return source.get("name") == "Loop" and _json(row["payload"]).get(fixture.AUTOMATICALLY_ISSUED_METADATA_KEY) == 1
        gaps = (row["timestamp"] - decisions["timestamp"]).dt.total_seconds()
        same_day = decisions["day_index"] == row["day_index"]
        matched = bool(((gaps >= 0) & (gaps <= DECISION_WINDOW_SECONDS) & same_day).any())
        return matched and (row["type"] == "basal" or row["subType"] not in (None, "normal"))

    doses["is_automated"] = doses.apply(automated, axis=1)
    return doses


def _day_facts(frame):
    """Per day index: automated boluses, temporary basals, branded doses by brand,
    inhaled doses, readings, and the distinct glucose values the staging reads."""
    doses = _doses(frame)
    cbg = frame[frame["type"] == "cbg"]
    facts = {}
    for day_index in sorted(set(doses["day_index"]) | set(cbg["day_index"])):
        day_doses = doses[doses["day_index"] == day_index]
        day_cbg = cbg[cbg["day_index"] == day_index]
        branded = day_doses[day_doses["brand"].isin(cohort_constants.INSULIN_BRANDS)]
        # the reading in mg/dL as cohort_constants.reading_mgdl_sql gives it (rounded to a whole number)
        mgdl = {round(v * cohort_constants.MMOL_TO_MGDL) for v in day_cbg["value"]}
        facts[day_index] = dict(
            automated_boluses=int(((day_doses["type"] == "bolus") & day_doses["is_automated"]).sum()),
            temp_basals=int(((day_doses["type"] == "basal") & day_doses["is_automated"]).sum()),
            brands=dict(Counter(branded["brand"])),
            inhaled=int(day_doses["brand"].isin(cohort_constants.INHALED_INSULIN_BRANDS).sum()),
            readings=len(day_cbg),
            mgdl=mgdl.pop() if len(mgdl) == 1 else mgdl,
        )
    return facts


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

def test_the_nine_users_are_registered_with_demographics():
    assert set(fixture.INSULIN_ARCHETYPES) == set(fixture.INSULIN_DEMOGRAPHICS) == set(INSULIN_USERS)
    for user in INSULIN_USERS:
        assert {r["_userId"] for r in fixture.INSULIN_ARCHETYPES[user]()} == {user}, user
        assert set(fixture.INSULIN_ARCHETYPES[user]()[0]) == set(fixture.BDDP_COLUMNS), "every BDDP column present"
        # in the fixture exactly when the insulin class users are not held back
        in_fixture = not fixture.INSULIN_USERS_HELD_BACK
        assert (user in fixture.ARCHETYPES) == in_fixture and (user in fixture._DEMOGRAPHICS) == in_fixture, user


@contextlib.contextmanager
def _with_the_insulin_users():
    """The fixture's registries with the nine users in, whatever the hold, so their dates and
    diagnosis are checked by the real builders; restored afterwards."""
    archetypes, demographics = dict(fixture.ARCHETYPES), dict(fixture._DEMOGRAPHICS)
    fixture.ARCHETYPES.update(fixture.INSULIN_ARCHETYPES)
    fixture._DEMOGRAPHICS.update(fixture.INSULIN_DEMOGRAPHICS)
    try:
        yield
    finally:
        fixture.ARCHETYPES.clear()
        fixture.ARCHETYPES.update(archetypes)
        fixture._DEMOGRAPHICS.clear()
        fixture._DEMOGRAPHICS.update(demographics)


def test_each_user_holds_the_days_and_doses_of_its_design():
    for user, expected in EXPECTED_DAYS.items():
        observed = _day_facts(_frame(user))
        assert sorted(observed) == list(range(fixture.INSULIN_DAYS)), (user, sorted(observed))
        for day_index, facts in expected.items():
            assert observed[day_index] == facts, (user, day_index, observed[day_index], facts)


def test_each_user_spans_a_candidate_window_and_no_stable_or_durability_span():
    # 28 days from 2024-03-04 to 2024-03-31: a candidate 28-day window (test_analysis_6_3a),
    # fewer than the 44 days a stable segment needs and the 56 days of follow-up durability needs.
    for user in INSULIN_USERS:
        frame = _frame(user)
        dosing_days = sorted(set(_doses(frame)["day_index"]))
        assert dosing_days[0] == 0 and dosing_days[-1] == 27, (user, dosing_days[0], dosing_days[-1])
    assert fixture.INSULIN_START + timedelta(days=fixture.INSULIN_DAYS - 1) < datetime.strptime(
        cohort_constants.MAX_SEG2_END_DATE, "%Y-%m-%d").date(), "the window ends before Loop 3.4.0's release date"


def test_the_brand_strings_on_each_route():
    for user in INSULIN_USERS:
        doses = _doses(_frame(user))
        assert (doses["route"] == EXPECTED_ROUTE[user]).all(), (user, doses["route"].unique())
        plugin = doses[doses["route"] == "plugin"]
        health = doses[doses["route"] == "apple_health"]
        # The plugin brands through insulinFormulation only, Apple Health through the payload key only.
        assert plugin["health_brand_raw"].isna().all() and health["plugin_brand_raw"].isna().all(), user
    # The plugin's spelling of Novolog is "NovoLog"; the staging reads it as Novolog.
    novolog = _doses(_frame("int_user_43"))
    assert set(novolog["plugin_brand_raw"]) == {"NovoLog"} and set(novolog["brand"]) == {"Novolog"}
    # Apple Health names Lyumjev under the insulin-type key.
    lyumjev = _doses(_frame("int_user_44"))
    assert set(lyumjev["health_brand_raw"]) == {"Lyumjev"} and set(lyumjev["brand"]) == {"Lyumjev"}
    # int_user_46's first-period doses carry neither field.
    unbranded = _doses(_frame("int_user_46"))
    first_period = unbranded[unbranded["day_index"] < fixture.INSULIN_PERIOD_DAYS]
    assert first_period["plugin_brand_raw"].isna().all() and first_period["health_brand_raw"].isna().all()
    assert first_period["insulinFormulation"].isna().all()
    # int_user_49's logged doses are Afrezza, never automated.
    afrezza = _doses(_frame("int_user_49"))
    afrezza = afrezza[afrezza["brand"] == "Afrezza"]
    assert len(afrezza) == 4 * fixture.INSULIN_INHALED_DAYS and not afrezza["is_automated"].any()
    assert set(afrezza["plugin_brand_raw"]) == {"Afrezza"}


def test_the_apple_health_user_is_seen_by_the_classifier_rules_and_has_no_plugin_record():
    frame = _frame("int_user_44")
    assert not (frame["type"] == "dosingDecision").any(), "no Loop decision, so no version and no decision match"
    doses = _doses(frame)
    origins = {json.dumps(_json(o), sort_keys=True) for o in doses["origin"]}
    assert len(origins) == 1
    source = _json(doses["origin"].iloc[0])["payload"]["sourceRevision"]["source"]
    assert source["name"] == cohort_constants.HEALTH_SOURCE_NAME_LOOP
    assert re.match(LOOP_APP_IDENTIFIER_PATTERN, source["bundleIdentifier"]), source["bundleIdentifier"]
    payloads = [_json(p) for p in doses["payload"]]
    assert all(p[fixture.AUTOMATICALLY_ISSUED_METADATA_KEY] == 1 for p in payloads)
    basals = doses[doses["type"] == "basal"]
    assert all(fixture.PROGRAMMED_TEMP_BASAL_RATE_METADATA_KEY in _json(p) for p in basals["payload"])
    # The Loop-user query of the classifier: an Apple Health dose whose payload names a LoopKit key.
    assert doses["payload"].str.contains("com.loopkit.InsulinKit.", regex=False).all()


def test_every_dose_is_its_own_logical_dose():
    # The dose table merges copies in the same minute with the same amount and type;
    # every dose of these users has a minute of its own.
    for user in INSULIN_USERS:
        doses = _doses(_frame(user))
        minute = (doses["timestamp"].astype("int64") // 10**9 / 60.0).round()
        units = [normal if pd.notna(normal) else rate for normal, rate in zip(doses["normal"], doses["rate"])]
        keys = list(zip(doses["type"], minute, units))
        assert len(keys) == len(set(keys)), user


def test_the_dates_of_birth_and_the_ages_on_the_days():
    written = {}

    class _Writer:
        def __init__(self, frame):
            self.frame = frame

        def __getattr__(self, _name):
            return lambda *args, **kwargs: self

        def saveAsTable(self, name):  # noqa: N802  (Spark's name)
            written[name] = self.frame

    class _Spark:
        def createDataFrame(self, frame, *args, **kwargs):  # noqa: N802
            writer = _Writer(frame)
            writer.write = writer
            return writer

    with _with_the_insulin_users():
        fixture.build_user_dates(_Spark(), "user_dates")
    dates = written["user_dates"].set_index("userid")
    pediatric_dob = dates.loc["int_user_47", "dob"]
    assert pediatric_dob == fixture.INSULIN_PEDIATRIC_DATE_OF_BIRTH, pediatric_dob

    def age_on(day_index, dob):
        # cohort_constants.age_years_sql: DATEDIFF / 365.25, cut to one decimal
        days = (fixture.INSULIN_START + timedelta(days=day_index) - dob).days
        return math.floor(days / 365.25 * 10) / 10

    birthday = fixture.INSULIN_PEDIATRIC_BIRTHDAY_DAY
    assert age_on(birthday - 1, pediatric_dob) == 11.9 and cohort_constants.age_band(11.9) == "6-11"
    assert age_on(birthday, pediatric_dob) == 12.0 and cohort_constants.age_band(12.0) == "12-17"
    assert all(cohort_constants.age_band(age_on(d, pediatric_dob)) == "6-11" for d in range(birthday))
    assert all(cohort_constants.age_band(age_on(d, pediatric_dob)) == "12-17" for d in range(birthday, 28))
    for user in INSULIN_USERS:
        if user != "int_user_47":
            assert cohort_constants.age_band(age_on(0, dates.loc[user, "dob"])) == "18+", user


def test_the_type2_user_and_type1_everyone_else():
    queries = []

    class _Spark:
        def sql(self, query):
            queries.append(query)

        def table(self, _name):
            return type("Rows", (), {"count": lambda self: 0})()

    with _with_the_insulin_users():
        fixture.build_user_diagnosis_type(_Spark(), "diagnosis", "days")
    fixture.build_user_diagnosis_type(_Spark(), "diagnosis", "days")
    assert fixture.INSULIN_DIAGNOSIS_TYPE_OF_USER == {"int_user_50": "type2"}
    # the fixture as it stands: while the users are held back every user is type 1, as before them
    expected_now = ("'type1'" if fixture.INSULIN_USERS_HELD_BACK
                    else "CASE _userId WHEN 'int_user_50' THEN 'type2' ELSE 'type1' END")
    assert f"{expected_now}     AS diagnosis_group" in queries[1], queries[1]
    # Spark SQL refuses a CASE with no WHEN; neither state may write one
    for written in queries:
        assert not re.search(r"CASE\s+_userId\s+ELSE", written), written
    query = queries[0]
    expression = "CASE _userId WHEN 'int_user_50' THEN 'type2' ELSE 'type1' END"
    for column in ("diagnosis_patients", "diagnosis_type", "diagnosis_group"):
        assert f"{expression}     AS {column}" in query, column
    # cohort_constants.diagnosis_group gives the same group from the type
    assert cohort_constants.diagnosis_group("type2", False) == "type2"


def test_no_other_archetype_carries_a_brand():
    # Every existing FDA archetype and every PLN-1008 archetype has doses with no insulin
    # type on either route, so these nine are the only users with branded days.
    others = [user for user in fixture.ARCHETYPES if user not in INSULIN_USERS]
    assert others, "the fixture's other users"
    rows = [row for user in others for row in fixture.ARCHETYPES[user]()]
    rows += [nma_fixture.to_bddp_row(row) for row in nma_fixture.build_rows()]
    for row in rows:
        assert row.get("insulinFormulation") is None, row["_userId"]
        assert fixture.INSULIN_TYPE_METADATA_KEY not in (row.get("payload") or ""), row["_userId"]


def test_glucose_readings_are_plausible_and_round_trip():
    for user in INSULIN_USERS:
        cbg = _frame(user)
        cbg = cbg[cbg["type"] == "cbg"]
        mgdl = (cbg["value"] * cohort_constants.MMOL_TO_MGDL).round()
        assert mgdl.between(70, 180).all(), user  # every reading in range: no hypoglycemic event
        timestamps = cbg["timestamp"]
        assert (timestamps.dt.second == 0).all() and (timestamps.dt.minute % 5 == 0).all() and timestamps.is_unique


def test_the_harness_builds_the_five_tables_after_their_inputs():
    import run_pipeline  # type: ignore # noqa: E402

    names = ("insulin_type_by_day", "dosing_day_insulin_cohort", "dosing_day_insulin_cbg",
             "glycemic_endpoints_dosing_days_insulin", "transition_insulin_cohort")
    redirected = run_pipeline.RedirectingSpark(None)
    for name in names:
        assert run_pipeline.TABLES[name] == f"{run_pipeline.P}{name}", name
        assert run_pipeline.PROD_TO_TEST[f"dev.fda_510k_rwd.{name}"] == run_pipeline.TABLES[name], name
        assert redirected._redirects.get(f"dev.fda_510k_rwd.{name}") == run_pipeline.TABLES[name], name
    # the two terminals force a rebuild only while the users are in the fixture
    terminals_in = set(run_pipeline.INSULIN_TERMINAL_TABLES) <= set(run_pipeline.TERMINAL_TABLES)
    assert terminals_in == (not fixture.INSULIN_USERS_HELD_BACK), run_pipeline.TERMINAL_TABLES
    assert run_pipeline.HARNESS_STEPS == (40 if fixture.INSULIN_USERS_HELD_BACK else 48)
    with open(os.path.join(_here, "run_pipeline.py")) as handle:
        source = handle.read()
    position = {step: source.index(f'progress.step("{step}"') for step in (
        "export_loop_dose_classification", "export_transition_cohort", "export_ab_day_cohort",
        "export_insulin_type_by_day", "export_dosing_day_insulin_cohort", "export_cbg_from_dosing_days",
        "compute_glycemic_endpoints (dosing_days_insulin)", "export_transition_insulin_cohort")}
    order = sorted(position, key=position.get)
    assert order.index("export_insulin_type_by_day") > order.index("export_loop_dose_classification")
    assert order.index("export_dosing_day_insulin_cohort") > max(order.index("export_ab_day_cohort"),
                                                                 order.index("export_insulin_type_by_day"))
    assert order.index("export_cbg_from_dosing_days") > order.index("export_dosing_day_insulin_cohort")
    assert order.index("compute_glycemic_endpoints (dosing_days_insulin)") > order.index("export_cbg_from_dosing_days")
    assert order.index("export_transition_insulin_cohort") > max(order.index("export_transition_cohort"),
                                                                 order.index("export_insulin_type_by_day"))
    # every announced step is counted: the five insulin steps only when the users are in, and
    # the three exercise steps with them (the session staging reads dosing_day_insulin_cohort)
    insulin_steps, exercise_steps = 5, 3
    assert source.count("progress.step(") == 40 + insulin_steps + exercise_steps, source.count("progress.step(")
    assert run_pipeline.HARNESS_STEPS == 40 + (0 if fixture.INSULIN_USERS_HELD_BACK else insulin_steps + exercise_steps)


if __name__ == "__main__":
    run_tests([
        test_the_harness_builds_the_five_tables_after_their_inputs,
        test_the_nine_users_are_registered_with_demographics,
        test_each_user_holds_the_days_and_doses_of_its_design,
        test_each_user_spans_a_candidate_window_and_no_stable_or_durability_span,
        test_the_brand_strings_on_each_route,
        test_the_apple_health_user_is_seen_by_the_classifier_rules_and_has_no_plugin_record,
        test_every_dose_is_its_own_logical_dose,
        test_the_dates_of_birth_and_the_ages_on_the_days,
        test_the_type2_user_and_type1_everyone_else,
        test_no_other_archetype_carries_a_brand,
        test_glucose_readings_are_plausible_and_round_trip,
    ], "test_insulin_archetypes_offline")
