"""Offline test of the exercise constants and SQL helpers in data_staging/cohort_constants.py and
of the three exercise staging scripts' SQL (no Spark; stdlib only).

Pins each SQL helper to its Python twin by evaluating the SQL text with sqlite on hand-picked
values (the Spark functions the helpers use are registered as sqlite functions, and RLIKE and
TRY_CAST are rewritten to their sqlite spelling); checks that the SQL helpers render every entry
of the lists they are written from; that the reference setting's bounds are the reference and
margin constants; and that the SQL builders of export_exercise_overrides.py,
export_exercise_sessions.py, and export_exercise_endpoints.py render, close every string literal,
and carry the tie-break orderings that keep one record (the exercise presets plan, §9,
"Determinism").

Run locally:
  python3 testing/data_staging/test_exercise_constants_offline.py
"""

import importlib.util
import inspect
import json
import os
import re
import sqlite3
import sys
import types

_HERE = os.path.dirname(os.path.abspath(__file__))
_STAGING = os.path.normpath(os.path.join(_HERE, "..", "..", "data_staging"))
sys.path.insert(0, _STAGING)
sys.path.insert(0, os.path.join(_HERE, ".."))

import cohort_constants as c  # noqa: E402
from offline_test_helpers import run_tests  # noqa: E402


# ---------------------------------------------------------------------------
# sqlite stand-ins for the Spark functions the helpers use
# ---------------------------------------------------------------------------

def _substring_index(text, delimiter, count):
    """Spark's SUBSTRING_INDEX for a positive count: the text before the count-th delimiter."""
    if text is None:
        return None
    return delimiter.join(text.split(delimiter)[:count])


def _get_json_object(text, path):
    """Spark's get_json_object for a path of keys ('$.a.b'): a scalar as its text, an object as
    JSON, NULL for a missing key or text that is not JSON."""
    if text is None:
        return None
    try:
        value = json.loads(text)
    except ValueError:
        return None
    for key in path[2:].split("."):
        if not isinstance(value, dict) or key not in value:
            return None
        value = value[key]
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"))
    return str(value)


def _try_double(text):
    try:
        return float(text)
    except (TypeError, ValueError):
        return None


def _sqlite():
    connection = sqlite3.connect(":memory:")
    connection.create_function("SUBSTRING_INDEX", 3, _substring_index)
    connection.create_function("get_json_object", 2, _get_json_object)
    connection.create_function("try_double", 1, _try_double)
    connection.create_function("REGEXP", 2, lambda pattern, text: text is not None and re.search(pattern, text) is not None)
    return connection


def _to_sqlite(expression):
    """The Spark spelling of the helpers in sqlite's: RLIKE as REGEXP, TRY_CAST(x AS DOUBLE) as try_double(x)."""
    expression = re.sub(r"TRY_CAST\((.+?) AS DOUBLE\)", r"try_double(\1)", expression)
    return expression.replace(" RLIKE ", " REGEXP ")


def _evaluate(expression_of_value, value):
    sql = _to_sqlite(expression_of_value("v"))
    return _sqlite().execute(f"SELECT {sql} FROM (SELECT ? AS v)", (value,)).fetchone()[0]


# ---------------------------------------------------------------------------
# The staging scripts, imported without Spark
# ---------------------------------------------------------------------------

def _load_staging(name):
    """A staging script loaded under a name of its own. compute_glycemic_endpoints needs Spark
    and pandas; while the script imports it, a stand-in takes its place in sys.modules, and
    sys.modules is put back afterwards, so later tests of the same run (testing/run_all_tests.py
    runs every file in one process) import the real module."""
    saved = sys.modules.get("compute_glycemic_endpoints")
    stand_in = types.ModuleType("compute_glycemic_endpoints")
    stand_in.compute_glycemic_endpoints = lambda *args, **kwargs: None
    sys.modules["compute_glycemic_endpoints"] = stand_in
    try:
        spec = importlib.util.spec_from_file_location(f"exercise_offline_{name}", os.path.join(_STAGING, f"{name}.py"))
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        if saved is None:
            sys.modules.pop("compute_glycemic_endpoints", None)
        else:
            sys.modules["compute_glycemic_endpoints"] = saved


OVERRIDES = _load_staging("export_exercise_overrides")
SESSIONS = _load_staging("export_exercise_sessions")
ENDPOINTS = _load_staging("export_exercise_endpoints")

# Table names of the test's own, so a builder that ignores an argument shows.
T = {name: f"cat.sch.offline_{name}" for name in (
    "bddp", "day", "day_cohort", "overrides", "sessions", "record_counts", "override_recording", "cbg", "endpoints",
    "trace")}


def _rendered_statements():
    """Every statement the three scripts run, rendered with the test's table names."""
    return {
        "overrides": OVERRIDES.build_sql(T["overrides"], T["bddp"], T["day"]),
        "workout_records": SESSIONS.workout_records_sql(T["bddp"]),
        "deduplicated_records": SESSIONS.deduplicated_records_sql(),
        "merged_sessions": SESSIONS.merged_sessions_sql(),
        "sessions": SESSIONS.sessions_sql(),
        "record_counts": SESSIONS.record_counts_sql(T["record_counts"], day_cohort_table=T["day_cohort"]),
        "sessions_table": SESSIONS.sessions_table_sql(T["sessions"], T["bddp"], day_cohort_table=T["day_cohort"],
                                                      overrides_table=T["overrides"], cbg_table=T["cbg"]),
        "override_recording": SESSIONS.override_recording_sql(T["override_recording"], T["bddp"],
                                                              overrides_table=T["overrides"], day_table=T["day"],
                                                              day_cohort_table=T["day_cohort"]),
        "windows": ENDPOINTS.windows_sql(T["sessions"]),
        "window_readings": ENDPOINTS.window_readings_sql(T["cbg"]),
        "endpoints_table": ENDPOINTS.endpoints_table_sql(T["endpoints"]),
        "trace_table": ENDPOINTS.trace_table_sql(T["trace"], T["sessions"], T["cbg"], T["endpoints"]),
    }


def _without_comments(sql):
    return "\n".join(line.split("--")[0] for line in sql.splitlines())


def _flat(sql):
    """The statement on one line, comments removed and every run of white space one space."""
    return " ".join(_without_comments(sql).split())


def _string_literals(sql):
    """The string literals of a Spark SQL statement in order, read by Spark's rule: a literal
    runs from a quote to the next quote that a backslash does not escape; comments are skipped.
    Raises on a literal that is never closed. Returns (literals, adjacent), adjacent being the
    literals that follow another with nothing between, which Spark joins into one ('a''b' is
    'ab', not a quote)."""
    literals, adjacent = [], []
    i, end_of_last = 0, None
    while i < len(sql):
        if sql.startswith("--", i):
            i = sql.find("\n", i)
            if i < 0:
                break
            continue
        if sql[i] != "'":
            i += 1
            continue
        start, i, text = i, i + 1, []
        while True:
            if i >= len(sql):
                raise AssertionError(f"a string literal opened at character {start} is never closed: "
                                     f"{sql[start:start + 60]!r}")
            if sql[i] == "\\":
                text.append(sql[i + 1])
                i += 2
            elif sql[i] == "'":
                i += 1
                break
            else:
                text.append(sql[i])
                i += 1
        literal = "".join(text)
        if end_of_last == start:
            adjacent.append(literal)
        literals.append(literal)
        end_of_last = i
    return literals, adjacent


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

def test_a_name_is_exercise_like_by_word_start_and_symbol_and_the_sql_agrees():
    exercise_like = ["Run", "Morning run", "RUNNING", "Soccer practice", "Swimming", "Workout", "Bike ride", "PE",
                     "Gym day", "gymnastics", "Exercise", "Yoga", "Tennis!", "5k-run", "🏃", "🏃‍♀️ morning", "Hike 🥾"]
    other = ["brunch", "Errands", "Sleep", "Tomorrow", "Transport", "pet", "Pregame", "Low", "Pre-meal", "Night", ""]
    for name in exercise_like + other:
        expected = c.EXERCISE_NAME_CLASS_EXERCISE if name in exercise_like else c.EXERCISE_NAME_CLASS_OTHER
        assert c.exercise_name_class(name) == expected, (name, c.exercise_name_class(name))
        assert _evaluate(c.exercise_name_class_sql, name) == expected, (name, _evaluate(c.exercise_name_class_sql, name))


def test_the_activity_type_and_the_sql_agree():
    cases = {"Walking": "walking", "Hiking": "walking", "Running": "running", "Running - Outdoor": "running",
             "Traditional Strength Training - Gym": "strength training", "Cycling": "cycling",
             " Yoga - Morning": "mind-body and flexibility", "Swimming": "swimming and water sports",
             "Curling": c.EXERCISE_ACTIVITY_OTHER, "running": c.EXERCISE_ACTIVITY_OTHER, "": c.EXERCISE_ACTIVITY_OTHER,
             None: c.EXERCISE_ACTIVITY_OTHER}
    for name, expected in cases.items():
        assert c.exercise_activity_type(name) == expected, (name, c.exercise_activity_type(name))
        assert _evaluate(c.exercise_activity_type_sql, name) == expected, (name, _evaluate(c.exercise_activity_type_sql, name))


def test_the_activity_sql_renders_every_workout_type_of_the_list():
    sql = c.exercise_activity_type_sql("name")
    for workout, activity in c.EXERCISE_ACTIVITY_TYPES.items():
        assert f"WHEN '{workout}' THEN '{activity}'" in sql, workout
        assert c.exercise_activity_type(workout) == activity, workout
    assert sql.count(" WHEN ") == len(c.EXERCISE_ACTIVITY_TYPES)
    assert set(c.EXERCISE_ACTIVITY_TYPES.values()) | {c.EXERCISE_ACTIVITY_OTHER} == set(c.EXERCISE_ACTIVITY_ORDER)


def test_the_duration_sql_renders_every_unit_and_reads_each_form():
    sql = c.exercise_duration_seconds_sql("duration")
    for unit, seconds in c.EXERCISE_DURATION_UNIT_SECONDS.items():
        assert f"WHEN '{unit}' THEN" in sql and f" * {seconds} " in sql + " ", unit
    assert sql.count(" WHEN ") == len(c.EXERCISE_DURATION_UNIT_SECONDS)
    cases = [
        ({"units": "minutes", "value": 45}, 2700.0),
        ({"units": "seconds", "value": 2700}, 2700.0),
        ({"units": "hours", "value": 0.5}, 1800.0),
        ({"units": "Minutes", "value": 20}, 1200.0),                         # the unit is read in lower case
        ({"units": "minutes", "value": {"$numberInt": "25"}}, 1500.0),       # the wrapped forms of the extract
        ({"units": "minutes", "value": {"$numberDouble": "25.5"}}, 1530.0),
        ({"units": "minutes", "value": "30"}, 1800.0),                       # a value written as text
        ({"units": "minutes", "value": 0}, 0.0),                             # read; the staging leaves it out
        ({"units": "kilometers", "value": 5}, None),                         # a unit not listed
        ({"units": "minutes", "value": "half an hour"}, None),
        ({"units": "minutes"}, None),
        ({"value": 30}, None),
    ]
    for duration, expected in cases:
        assert _evaluate(c.exercise_duration_seconds_sql, json.dumps(duration)) == expected, duration
    assert _evaluate(c.exercise_duration_seconds_sql, None) is None
    assert _evaluate(c.exercise_duration_seconds_sql, "not json") is None


def test_the_reference_bounds_are_the_reference_and_its_margins():
    needs, needs_margin = c.EXERCISE_REFERENCE_NEEDS_PERCENT, c.EXERCISE_REFERENCE_NEEDS_MARGIN_PERCENT
    low, high, margin = (c.EXERCISE_REFERENCE_TARGET_LOW_MGDL, c.EXERCISE_REFERENCE_TARGET_HIGH_MGDL,
                         c.EXERCISE_REFERENCE_TARGET_MARGIN_MGDL)
    assert (c.EXERCISE_REFERENCE_NEEDS_LOW_PERCENT, c.EXERCISE_REFERENCE_NEEDS_HIGH_PERCENT) == (needs - needs_margin, needs + needs_margin)
    assert (c.EXERCISE_REFERENCE_TARGET_LOW_MINIMUM_MGDL, c.EXERCISE_REFERENCE_TARGET_LOW_MAXIMUM_MGDL) == (low - margin, low + margin)
    assert (c.EXERCISE_REFERENCE_TARGET_HIGH_MINIMUM_MGDL, c.EXERCISE_REFERENCE_TARGET_HIGH_MAXIMUM_MGDL) == (high - margin, high + margin)
    narrow_needs, narrow_target = c.EXERCISE_REFERENCE_NARROW_NEEDS_MARGIN_PERCENT, c.EXERCISE_REFERENCE_NARROW_TARGET_MARGIN_MGDL
    assert (c.EXERCISE_REFERENCE_NARROW_NEEDS_LOW_PERCENT, c.EXERCISE_REFERENCE_NARROW_NEEDS_HIGH_PERCENT) == (
        needs - narrow_needs, needs + narrow_needs)
    assert (c.EXERCISE_REFERENCE_NARROW_TARGET_LOW_MINIMUM_MGDL, c.EXERCISE_REFERENCE_NARROW_TARGET_LOW_MAXIMUM_MGDL) == (
        low - narrow_target, low + narrow_target)
    assert (c.EXERCISE_REFERENCE_NARROW_TARGET_HIGH_MINIMUM_MGDL, c.EXERCISE_REFERENCE_NARROW_TARGET_HIGH_MAXIMUM_MGDL) == (
        high - narrow_target, high + narrow_target)
    # the plan's numbers (§7.9): 15-35%, 120-140 and 130-150 mg/dL; halved, 20-30%, 125-135 and 135-145
    assert (needs - needs_margin, needs + needs_margin, low - margin, low + margin, high - margin, high + margin) == (
        15, 35, 120, 140, 130, 150)
    assert (needs - narrow_needs, needs + narrow_needs, low - narrow_target, low + narrow_target,
            high - narrow_target, high + narrow_target) == (20, 30, 125, 135, 135, 145)


def test_the_builders_render_with_the_tables_they_are_given():
    statements = _rendered_statements()
    writes = {"overrides": T["overrides"], "record_counts": T["record_counts"], "sessions_table": T["sessions"],
              "override_recording": T["override_recording"], "endpoints_table": T["endpoints"], "trace_table": T["trace"]}
    for key, table in writes.items():
        assert f"CREATE OR REPLACE TABLE {table} AS" in statements[key], key
    reads = {"overrides": [T["bddp"], T["day"]], "workout_records": [T["bddp"]], "record_counts": [T["day_cohort"]],
             "sessions_table": [T["bddp"], T["day_cohort"], T["overrides"], T["cbg"]],
             "override_recording": [T["bddp"], T["overrides"], T["day"], T["day_cohort"]],
             "windows": [T["sessions"]], "window_readings": [T["cbg"]],
             "trace_table": [T["sessions"], T["cbg"], T["endpoints"]]}
    for key, tables in reads.items():
        for table in tables:
            assert table in statements[key], (key, table)
    # every table a statement reads or writes is one it was given: no production name is left
    for key, sql in statements.items():
        assert "dev.fda_510k_rwd" not in sql and "fda_510k_rwd" not in sql, key
    # run() passes each table it is given to the builders, and defaults to the production tables
    defaults = {name: parameter.default for name, parameter in inspect.signature(SESSIONS.run).parameters.items()}
    assert {name: defaults[name] for name in ("day_cohort_table", "overrides_table", "day_table", "cbg_table")} == {
        "day_cohort_table": SESSIONS.DAY_COHORT_TABLE, "overrides_table": SESSIONS.OVERRIDES_TABLE,
        "day_table": SESSIONS.DAY_TABLE, "cbg_table": SESSIONS.CBG_TABLE}, defaults
    for constant in ("DAY_COHORT_TABLE", "OVERRIDES_TABLE", "DAY_TABLE", "CBG_TABLE"):
        assert getattr(SESSIONS, constant).startswith("dev.fda_510k_rwd."), constant
    run_statements = []
    SESSIONS.run(types.SimpleNamespace(sql=run_statements.append, table=lambda name: name),
                 **{f"{name}_table": T[key] for name, key in (
                     ("sessions", "sessions"), ("record_counts", "record_counts"),
                     ("override_recording", "override_recording"), ("bddp", "bddp"), ("day_cohort", "day_cohort"),
                     ("overrides", "overrides"), ("day", "day"), ("cbg", "cbg"))})
    assert len(run_statements) == 7 and not any("fda_510k_rwd" in sql for sql in run_statements), (
        "run() sends a production table name to a builder")


def test_every_string_literal_of_the_staging_sql_is_closed_and_stands_alone():
    """A label with an apostrophe written into a SQL literal ends the literal early (Spark then
    fails to parse the statement), and the doubled quote of standard SQL is two literals in
    Spark, joined with the quote dropped."""
    for key, sql in _rendered_statements().items():
        try:
            literals, adjacent = _string_literals(sql)
        except AssertionError as error:
            raise AssertionError(f"{key}: {error}") from None
        assert not adjacent, f"{key}: adjacent literals {adjacent}, which Spark joins with the quote dropped"
    literals, _ = _string_literals(SESSIONS.override_recording_sql(T["override_recording"], T["bddp"]))
    for label in (c.EXERCISE_VERSION_BEFORE_LOOP_3, c.EXERCISE_VERSION_LOOP_3, c.EXERCISE_VERSION_NONE,
                  c.EXERCISE_VERSION_NO_DAY, c.EXERCISE_VERSION_NOT_LOOP_TYPE):
        assert label in literals, f"the version class {label!r} is not a literal of the statement; literals: {literals}"


def test_the_records_kept_and_the_session_type_end_with_a_fixed_order():
    statements = {key: _flat(sql) for key, sql in _rendered_statements().items()}
    # a start to the second, for the overrides and the workout records
    assert "DATE_TRUNC('SECOND', TRY_CAST(time_string AS TIMESTAMP)) AS override_time" in statements["overrides"]
    assert "DATE_TRUNC('SECOND', TRY_CAST(time_string AS TIMESTAMP)) AS record_start" in statements["workout_records"]
    # two tracks: the pre-meal overrides, and the preset and custom overrides
    assert (f"CASE WHEN overrideType = '{c.EXERCISE_PREMEAL_TYPE}' THEN '{c.EXERCISE_TRACK_PREMEAL}' "
            f"ELSE '{c.EXERCISE_TRACK_PRESET}' END AS override_track") in statements["overrides"]
    assert set(c.EXERCISE_OVERRIDE_TYPES) == set(c.EXERCISE_PRESET_TYPES) | {c.EXERCISE_PREMEAL_TYPE}
    # one override per user, track, and start: the latest uploaded, then the record's own values (§7.4)
    assert ("PARTITION BY _userId, override_track, override_time ORDER BY created_timestamp DESC, override_type ASC, "
            "preset_name ASC NULLS LAST, stated_duration_seconds ASC NULLS LAST, basal_rate_scale_factor ASC NULLS LAST, "
            "carb_ratio_scale_factor ASC NULLS LAST, insulin_sensitivity_scale_factor ASC NULLS LAST, "
            "target_low_mgdl ASC NULLS LAST, target_high_mgdl ASC NULLS LAST") in statements["overrides"]
    # the next override of the same track ends one (§7.4; two tracks since 2026-12-08)
    assert ("LEAD(k.override_time) OVER (PARTITION BY k._userId, k.override_track ORDER BY k.override_time)"
            in statements["overrides"])
    # one workout record per user and start: the most recently created, the longest, the first name (§7.1)
    assert ("PARTITION BY _userId, record_start ORDER BY created_timestamp DESC, duration_seconds DESC, "
            "record_name ASC NULLS LAST") in statements["deduplicated_records"]
    # the session's activity type: its longest record, the earliest, the first name (§7.2)
    assert ("PARTITION BY _userId, session_number ORDER BY duration_seconds DESC, record_start ASC, "
            "record_name ASC NULLS LAST") in statements["sessions"]
    # a record opens a session unless an earlier record ends after it starts: touching records stay apart (§7.2)
    assert ("MAX(record_end) OVER ( PARTITION BY _userId ORDER BY record_start "
            "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) > record_start") in statements["merged_sessions"]


def test_no_share_of_a_session_divides_by_a_session_of_no_length():
    """A record with a duration under half a second makes a session of no length (the end is the
    start plus the duration rounded to the second); the first production build stopped on the
    division (2026-12-08). Every division by the session's length goes through NULLIF."""
    sql = _flat(SESSIONS.sessions_table_sql(T["sessions"], T["bddp"]))
    divisor = _flat(SESSIONS.SESSION_SECONDS_OR_NULL)
    assert divisor.startswith("NULLIF(") and divisor.endswith(", 0)"), divisor
    assert sql.count("/ " + divisor) == 3, sql.count("/ " + divisor)
    assert "/ (UNIX_TIMESTAMP(" not in sql
    # the same expression in SQLite: NULL for no length, the share otherwise
    share = lambda start, end: _sqlite().execute(  # noqa: E731
        "SELECT 30.0 / NULLIF(? - ?, 0)", (end, start)).fetchone()[0]
    assert share(100, 100) is None and share(100, 160) == 0.5


def test_the_exposure_groups_are_assigned_in_the_plans_order():
    sql = _flat(SESSIONS.sessions_table_sql(T["sessions"], T["bddp"]))
    positions = [sql.index(f"THEN '{group}'") for group in c.EXERCISE_GROUPS]
    assert positions == sorted(positions), "the groups of §7.5 in their order of precedence"
    assert "(s.previous_session_end IS NULL OR s.previous_session_end <= s.lookback_start) AS is_isolated" in sql
    assert ("(s.next_session_start IS NULL OR s.next_session_start >= s.after_window_end) AS has_no_session_after") in sql
    assert "(a.has_no_session_after AND NOT a.has_override_start_after) AS is_after_window_analyzed" in sql
    # a pre-meal override counted from the lookback, and one in effect at some time in [start, end)
    premeal = f"override_type = '{c.EXERCISE_PREMEAL_TYPE}' AND override_time < session_end"
    assert f"MAX(CASE WHEN {premeal} THEN 1 ELSE 0 END) = 1 AS has_premeal_override" in sql
    assert (f"MAX(CASE WHEN {premeal} AND effective_end > session_start THEN 1 ELSE 0 END) = 1 "
            "AS has_premeal_in_session") in sql
    assert "COALESCE(o.has_premeal_in_session, FALSE) AS has_premeal_in_session" in sql
    # data check 8.4a: the records with no duration and the records with settings, of each group
    recording = _flat(SESSIONS.override_recording_sql(T["override_recording"], T["bddp"]))
    assert "o.stated_duration_seconds IS NULL AS has_no_duration" in recording
    assert "(o.has_needs_factor OR o.has_own_target) AS has_settings" in recording
    assert "TRY_CAST(b.duration AS BIGINT) IS NULL AS has_no_duration" in recording
    assert "COALESCE(TRY_CAST(b.basalRateScaleFactor AS DOUBLE) > 0, FALSE)" in recording
    for bound in ("bgTarget:low", "bgTarget:high"):
        assert f"OR {c.setting_mgdl_sql(bound)} IS NOT NULL" in recording, bound
    assert "SUM(CASE WHEN e.has_no_duration THEN 1 ELSE 0 END) AS records_with_no_duration" in recording
    assert "SUM(CASE WHEN e.has_settings THEN 1 ELSE 0 END) AS records_with_settings" in recording
    assert ("(a.is_eligible_dosing_day AND a.is_override_recording_day AND a.passes_duration AND a.is_isolated) "
            "AS in_exercise_population") in sql


if __name__ == "__main__":
    run_tests([
        test_a_name_is_exercise_like_by_word_start_and_symbol_and_the_sql_agrees,
        test_the_activity_type_and_the_sql_agree,
        test_the_activity_sql_renders_every_workout_type_of_the_list,
        test_the_duration_sql_renders_every_unit_and_reads_each_form,
        test_the_reference_bounds_are_the_reference_and_its_margins,
        test_the_builders_render_with_the_tables_they_are_given,
        test_the_records_kept_and_the_session_type_end_with_a_fixed_order,
        test_no_share_of_a_session_divides_by_a_session_of_no_length,
        test_the_exposure_groups_are_assigned_in_the_plans_order,
        test_every_string_literal_of_the_staging_sql_is_closed_and_stands_alone,
    ], "test_exercise_constants_offline")
