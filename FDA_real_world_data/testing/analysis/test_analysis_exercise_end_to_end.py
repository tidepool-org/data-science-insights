"""End-to-end offline test of the three exercise analyses (no Spark): the pure core of each,
from the loaders' pure halves to the written files, on an invented world of users.

The world: type 1 users (with and without the LADA label), a LADA user, and type 2 users, each
with sessions of every exposure group, sessions outside the population for each criterion of
§7.3, uncovered windows, after windows that are not analyzed, presets at the reference setting
and at other settings, and a user with workout records and no session. The tables, as the
staging writes them, pass the loaders' own checks; then each analysis's produce_outputs writes
its folder. Checked: every file of WRITTEN_FILES appears, no written CSV carries a user
identifier column or a user id, Table 8.1a and data check 8.4a count what the world holds, and
the primary comparison of Table 8.2a and the first comparison of Table 8.3b reproduce an
independent computation. A second world of three users runs every path where the statistics are
withheld. Every user id and value is invented.

Run locally:
  python testing/analysis/test_analysis_exercise_end_to_end.py
"""

import importlib.util
import os
import shutil
import sys
import tempfile

import matplotlib

matplotlib.use("Agg")

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

_HERE = os.path.dirname(os.path.abspath(__file__))
_ANALYSIS_DIR = os.path.join(_HERE, "..", "..", "analysis")
sys.path.insert(0, _ANALYSIS_DIR)
sys.path.insert(0, os.path.join(_HERE, ".."))
sys.path.insert(0, _HERE)

from offline_test_helpers import raises, run_tests  # noqa: E402
from test_data_loading_exercise import (  # noqa: E402
    AT_START,
    AUTOBOLUS,
    CUSTOM,
    ENDED_BEFORE,
    EXERCISE_LIKE,
    NO_OVERRIDE,
    OTHER_NAME,
    PREMEAL_ONLY,
    STARTED_DURING,
    TEMP_BASAL,
    session_row,
    window_row,
)
from utils import data_loading as dl  # noqa: E402
from utils import exercise as ex  # noqa: E402


def _load(file_name, module_name):
    spec = importlib.util.spec_from_file_location(module_name, os.path.join(_ANALYSIS_DIR, file_name))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ANALYSIS_8_1 = _load("analysis_exercise_8-1_preset_use.py", "analysis_exercise_8_1")
ANALYSIS_8_2 = _load("analysis_exercise_8-2_outcomes_with_and_without_presets.py", "analysis_exercise_8_2")
ANALYSIS_8_3 = _load("analysis_exercise_8-3_reference_setting.py", "analysis_exercise_8_3")

SEED = 20261208
USER_PREFIX = "exercise-user-"
TOLERANCE = 1e-9
# The order of a user's in-population sessions: three with a preset at the start, three with no
# override, then one each of the other three groups.
GROUP_CYCLE = [AT_START, AT_START, AT_START, NO_OVERRIDE, NO_OVERRIDE, NO_OVERRIDE, STARTED_DURING, ENDED_BEFORE,
               PREMEAL_ONLY]
KINDS = [EXERCISE_LIKE, OTHER_NAME, CUSTOM]
# The presets at the start. The reference setting is insulin needs of 30 to 50%, whatever the target:
# one preset inside it with an own target, one at its lower edge with none, and two outside it.
REFERENCE_PRESET = {"needs": 40, "has_target": True, "target_low": 130.0, "target_high": 140.0}
OTHER_PRESET = {"needs": 70, "has_target": True, "target_low": 150.0, "target_high": 170.0}
REFERENCE_PRESET_WITHOUT_TARGET = {"needs": 30, "has_target": False}
UNCHANGED_NEEDS_PRESET = {"needs": 100, "has_target": True, "target_low": 120.0, "target_high": 130.0}
REFERENCE_NEEDS_OF_THE_WORLD = (REFERENCE_PRESET["needs"], REFERENCE_PRESET_WITHOUT_TARGET["needs"])
# Every preset started during is in effect for this share of its session; every preset that ended
# before the start started this many minutes before it.
SHARE_IN_EFFECT_DURING = 0.4
STARTED_BEFORE_MINUTES = 75.0


def _user(label):
    return f"{USER_PREFIX}{label}"


def build_world(users_by_group, seed=SEED):
    """The four staged tables and the trace of an invented world. `users_by_group` maps a
    diagnosis group to its number of users."""
    generator = np.random.default_rng(seed)
    sessions, windows, record_counts, trace = [], [], [], []
    for diagnosis_group, count in users_by_group.items():
        for number in range(count):
            user = _user(f"{diagnosis_group.replace(' ', '-')}-{number}")
            day = pd.Timestamp("2024-03-01 10:00")
            user_sessions = []
            for index, group in enumerate(GROUP_CYCLE):
                preset = {}
                if group == AT_START:
                    preset = (REFERENCE_PRESET, OTHER_PRESET, REFERENCE_PRESET_WITHOUT_TARGET if number % 2 else UNCHANGED_NEEDS_PRESET)[index]
                elif group in (STARTED_DURING, ENDED_BEFORE):
                    preset = OTHER_PRESET
                ending = None if index == 4 else float(generator.uniform(80, 200))
                user_sessions.append(session_row(
                    user, day + pd.Timedelta(days=2 * index), group=group, diagnosis_group=diagnosis_group,
                    minutes=int(generator.choice([30, 60, 100])), activity=("walking", "running")[index % 2],
                    strategy=(TEMP_BASAL, AUTOBOLUS)[(index + number) % 2], kind=KINDS[(index + number) % 3],
                    lead_minutes=float(generator.uniform(0, 90)), during_minutes=float(generator.uniform(1, 15)),
                    during_share=SHARE_IN_EFFECT_DURING, started_before_minutes=STARTED_BEFORE_MINUTES,
                    early=index == 6 and number == 0, override_after=index == 5 and number % 3 == 0,
                    starting=float(generator.uniform(70, 200)), ending=ending,
                    carbohydrate=float(10 * (index % 3)), carbohydrate_entries=int(index % 3 > 0),
                    not_loop_records=int(index == 8 and number == 1), records=2 if index == 0 else 1, **preset))
            # one session outside the population for each criterion
            outside = day + pd.Timedelta(days=40)
            user_sessions += [
                session_row(user, outside, diagnosis_group=diagnosis_group, minutes=10),
                session_row(user, outside + pd.Timedelta(days=2), diagnosis_group=diagnosis_group, minutes=300),
                session_row(user, outside + pd.Timedelta(days=4), diagnosis_group=diagnosis_group, eligible=False),
                session_row(user, outside + pd.Timedelta(days=6), diagnosis_group=diagnosis_group, recording=False,
                            version=2_007_000),
                session_row(user, outside + pd.Timedelta(days=8), diagnosis_group=diagnosis_group, isolated=False),
            ]
            sessions += user_sessions
            for row in user_sessions:
                if not row["in_exercise_population"]:
                    continue
                for window, minutes in ((dl.EXERCISE_WINDOW_SESSION, row["duration_minutes"]),
                                        (dl.EXERCISE_WINDOW_AFTER, dl.EXERCISE_AFTER_WINDOW_MINUTES)):
                    tbr = float(generator.uniform(0, 10))
                    tir = float(generator.uniform(50, 85))
                    tar = 100.0 - tir - tbr
                    covered = not (window == dl.EXERCISE_WINDOW_AFTER and row["session_start"].day == 7)
                    windows.append(window_row(user, row["session_start"], window, minutes, covered=covered, tir=tir,
                                              tbr=tbr, tbr_very_low=tbr / 3, tar=tar, tar_very_high=tar / 4,
                                              mean_glucose=float(generator.uniform(110, 190)),
                                              hypo_events=int(generator.integers(0, 2)),
                                              lowest_glucose=float(generator.uniform(45, 100)), below=tbr > 0))
            for group in set(GROUP_CYCLE):
                for minutes in range(-dl.EXERCISE_GLUCOSE_LOOKBACK_MINUTES, dl.EXERCISE_AFTER_WINDOW_MINUTES, 5):
                    trace.append({"_userId": user, "diagnosis_group": diagnosis_group, "exposure_group": group,
                                  "minutes_from_start": minutes, "mean_glucose": float(generator.uniform(90, 200)),
                                  "readings": 1, "sessions": 1})
            n_sessions = len(user_sessions)
            several = sum(1 for row in user_sessions if row["records"] > 1)
            after_duplicates = n_sessions + several
            # one record left out by each rule of §7.1 and one duplicate
            record_counts.append({"_userId": user, "diagnosis_group": diagnosis_group,
                                  "is_primary_diagnosis": diagnosis_group in dl.PRIMARY_DIAGNOSIS_GROUPS,
                                  "records": after_duplicates + 4, "records_with_start": after_duplicates + 3,
                                  "records_with_no_readable_duration": 1, "records_with_duration_not_positive": 1,
                                  "records_with_start_and_duration": after_duplicates + 1,
                                  "records_after_duplicates": after_duplicates, "sessions": n_sessions,
                                  "sessions_of_several_records": several})
    # a user with workout records and no session: no record has a duration above zero
    record_counts.append({"_userId": _user("no-session"), "diagnosis_group": "type1", "is_primary_diagnosis": True,
                          "records": 2, "records_with_start": 2, "records_with_no_readable_duration": 1,
                          "records_with_duration_not_positive": 1, "records_with_start_and_duration": 0,
                          "records_after_duplicates": 0, "sessions": 0, "sessions_of_several_records": 0})
    override_recording = pd.DataFrame([
        {"diagnosis_group": "type1", "record_type": "preset", "version_class": dl.EXERCISE_VERSION_LOOP_3,
         "records": 40, "users": 9, "records_with_no_duration": 4, "records_with_settings": 40},
        {"diagnosis_group": "type1", "record_type": "preset", "version_class": dl.EXERCISE_VERSION_BEFORE_LOOP_3,
         "records": 2, "users": 1, "records_with_no_duration": 0, "records_with_settings": 2},
        {"diagnosis_group": "type1", "record_type": "custom", "version_class": dl.EXERCISE_VERSION_NONE,
         "records": 3, "users": 2, "records_with_no_duration": 1, "records_with_settings": 3},
        {"diagnosis_group": "type2", "record_type": "preprandial", "version_class": dl.EXERCISE_VERSION_LOOP_3,
         "records": 5, "users": 1, "records_with_no_duration": 2, "records_with_settings": 5},
        {"diagnosis_group": "type1", "record_type": "physicalActivity", "version_class": dl.EXERCISE_VERSION_NOT_LOOP_TYPE,
         "records": 7, "users": 3, "records_with_no_duration": 7, "records_with_settings": 0},
    ])
    return (pd.DataFrame(sessions), pd.DataFrame(windows), pd.DataFrame(record_counts), override_recording,
            pd.DataFrame(trace))


def _loaded(world):
    """The world through the loaders' pure halves, as run_analysis hands it over."""
    sessions, endpoints, record_counts, override_recording, trace = world
    every_session = dl.prepare_exercise_sessions(sessions.copy(), predicate=None, diagnosis_groups=None)
    population = dl.prepare_exercise_sessions(sessions.copy(), diagnosis_groups=None)
    every_window = dl.prepare_exercise_endpoints(endpoints.copy(), population, analyzed_only=False)
    analyzed = dl.prepare_exercise_endpoints(endpoints.copy(), population)
    return {"every_session": every_session, "population": population, "every_window": every_window,
            "analyzed": analyzed, "record_counts": record_counts, "override_recording": override_recording,
            "trace": dl.prepare_exercise_glucose_trace(trace.copy(), diagnosis_groups=None)}


def _run_all(loaded, folder):
    """Each analysis's pure core into its own folder under `folder`."""
    outputs = {}
    outputs["8_1"] = ANALYSIS_8_1.produce_outputs(loaded["every_session"], loaded["every_window"],
                                                  loaded["record_counts"], loaded["override_recording"],
                                                  os.path.join(folder, "analysis_8_1"))
    outputs["8_2"] = ANALYSIS_8_2.produce_outputs(loaded["analyzed"], loaded["trace"], os.path.join(folder, "analysis_8_2"))
    outputs["8_3"] = ANALYSIS_8_3.produce_outputs(loaded["population"], loaded["analyzed"],
                                                  os.path.join(folder, "analysis_8_3"))
    return outputs


def _check_written(folder):
    """Every file of each analysis's WRITTEN_FILES appears, no CSV carries a user identifier
    column, and no CSV holds a user id."""
    for module, name in ((ANALYSIS_8_1, "analysis_8_1"), (ANALYSIS_8_2, "analysis_8_2"), (ANALYSIS_8_3, "analysis_8_3")):
        written = sorted(os.listdir(os.path.join(folder, name)))
        assert written == sorted(module.WRITTEN_FILES), f"{name}: {sorted(set(written) ^ set(module.WRITTEN_FILES))}"
        for file_name in written:
            path = os.path.join(folder, name, file_name)
            if not file_name.endswith(".csv"):
                assert os.path.getsize(path) > 0, f"{name}/{file_name} is empty"
                continue
            table = pd.read_csv(path)
            identifying = [c for c in table.columns if str(c).lower().replace("_", "") in ("userid", "ptid")]
            assert not identifying, f"{name}/{file_name} carries {identifying}"
            with open(path, encoding="utf-8") as handle:
                assert USER_PREFIX not in handle.read(), f"{name}/{file_name} holds a user id"


def _independent_primary(analyzed, first_column, first, second, window=dl.EXERCISE_WINDOW_SESSION, column="tbr"):
    """The users paired and the mean paired difference, computed here without the module's pairing."""
    of_window = analyzed[(analyzed["window_name"] == window)
                         & analyzed["diagnosis_group"].isin(dl.PRIMARY_DIAGNOSIS_GROUPS)]
    means = of_window.groupby([first_column, "_userId"])[column].mean()
    first_values, second_values = means.loc[first], means.loc[second]
    paired = first_values.index.intersection(second_values.index)
    return len(paired), float((first_values[paired] - second_values[paired]).mean())


def test_the_three_analyses_end_to_end():
    world = build_world({"type1": 12, "type1 with LADA label": 2, "lada": 1, "type2": 2})
    loaded = _loaded(world)
    folder = tempfile.mkdtemp()
    try:
        outputs = _run_all(loaded, folder)
        _check_written(folder)

        # Table 8.1a: the first record step sums every user's records; the type 1 step counts the
        # type 1 population; the window rows count on it.
        flow = outputs["8_1"]["table_8_1a_population_flow"].set_index("stage")
        assert flow.loc["Workout records of the Loop users", "n_units"] == int(world[2]["records"].sum())
        assert flow.loc["Workout records of the Loop users", "n_users"] == len(world[2])
        # the §7.1 split: the records with a start, less those with no readable duration, less those
        # with a duration of zero or less
        counts = world[2]
        with_start = int(counts["records_with_start"].sum())
        readable = with_start - int(counts["records_with_no_readable_duration"].sum())
        assert flow.loc["With a start that parses", "n_units"] == with_start
        assert flow.loc["With a readable duration", "n_units"] == readable
        assert flow.loc["With a duration above zero", "n_units"] == readable - int(
            counts["records_with_duration_not_positive"].sum())
        # the user whose records all have a duration of zero or less drops out at that step
        assert flow.loc["With a readable duration", "n_users"] == len(counts)
        assert flow.loc["With a duration above zero", "n_users"] == len(counts) - 1
        population = loaded["population"]
        primary = population[population["diagnosis_group"].isin(dl.PRIMARY_DIAGNOSIS_GROUPS)]
        assert flow.loc["Analysis population (type 1 diagnosis)", "n_units"] == len(primary)
        assert flow.loc["Analysis population (type 1 diagnosis)", "n_users"] == primary["_userId"].nunique()
        every_window = loaded["every_window"]
        covered_sessions = every_window[(every_window["window_name"] == dl.EXERCISE_WINDOW_SESSION)
                                        & every_window["is_covered"]
                                        & every_window["diagnosis_group"].isin(dl.PRIMARY_DIAGNOSIS_GROUPS)]
        assert flow.loc["With a covered session window", "n_units"] == len(covered_sessions)
        assert flow.loc["First and last session date", "first_session_date"] == "2024-03-01"

        # Table 8.1b: the overall stratum's sessions add up to the type 1 population.
        table_b = outputs["8_1"]["table_8_1b_sessions_by_exposure_group"]
        assert table_b.loc[table_b["stratum_kind"] == "overall", "n_sessions"].sum() == len(primary)

        # Table 8.4a: the sessions shorter than the minimum, and the review of records before Loop 3.
        checks = outputs["8_1"]["table_8_4a_data_checks"].set_index("check")
        every_session = loaded["every_session"]
        assert checks.loc[f"Sessions shorter than {dl.EXERCISE_MINIMUM_MINUTES} minutes", "value_all_groups"] == int(
            (every_session["duration_minutes"] < dl.EXERCISE_MINIMUM_MINUTES).sum())
        assert checks.loc["Override records on a day before Loop 3.0.0 (above zero is reviewed before the analysis "
                          "is read)", "kind"] == "Review"
        assert checks.loc["Records of type physicalActivity", "value_all_groups"] == 7
        # the records with no duration by type, every group and type 1 only, and no settings review
        assert checks.loc["Override records of type preset with no duration", "value_all_groups"] == 4
        assert checks.loc["Override records of type preprandial with no duration", "value_all_groups"] == 2
        assert checks.loc["Override records of type preprandial with no duration", "value_primary"] == 0
        settings_check = ("Records of the types not analyzed that carry insulin needs or a target (above zero is "
                          "reviewed before the analysis is read)")
        assert checks.loc[settings_check, "kind"] == "Diagnostic"
        assert checks.loc[settings_check, "value_all_groups"] == 0
        assert checks.loc["Records left out: a duration of zero or less", "value_all_groups"] == len(counts)
        assert checks.loc["Records left out: no duration, a value that does not parse, or a unit other than "
                          "seconds, minutes, or hours", "value_all_groups"] == len(counts)

        # Table 8.1d: the started-during group carries the share of the session in effect.
        table_d = outputs["8_1"]["table_8_1d_settings_and_timing"]
        in_effect = table_d[(table_d["group"] == STARTED_DURING) & (table_d["measure"] == "Share of the session in effect")]
        assert len(in_effect) == len(ANALYSIS_8_1.PRESET_KINDS)
        drawn = in_effect[~in_effect["withheld"]]
        assert len(drawn) > 0 and (drawn["median"] == SHARE_IN_EFFECT_DURING).all()

        # Figure 8.1b's data: every group's start on one axis, negative before the session's start.
        starts = ANALYSIS_8_1.preset_start_minutes(primary)
        assert set(starts) == {AT_START, STARTED_DURING, ENDED_BEFORE}
        assert len(starts[ENDED_BEFORE]) > 0 and (starts[ENDED_BEFORE]["minutes"] == -STARTED_BEFORE_MINUTES).all()
        assert (starts[AT_START]["minutes"] <= 0).all() and (starts[STARTED_DURING]["minutes"] > 0).all()

        # Table 8.2a: the users paired and the mean difference of time below range.
        users, difference = _independent_primary(loaded["analyzed"], "exposure_group", AT_START, NO_OVERRIDE)
        table_a = outputs["8_2"]["table_8_2a_parametric"].set_index("endpoint")
        assert table_a.loc["users", "n_pairs"] == users
        assert abs(table_a.loc["tbr", "difference_mean"] - difference) < TOLERANCE
        assert not table_a.loc["tbr", "withheld"]
        # the appendix holds the type 1 series drawn and the type 2 series counted only
        by_series = outputs["8_2"]["table_8_2a_parametric_by_diagnosis_group"]
        drawn = by_series.drop_duplicates("Series").set_index("Series")["Drawn"]
        assert drawn["Type 1"] == 1 and drawn["Type 2"] == 0
        # the mixed model of time below range in the session window was fitted
        models = outputs["8_2"]["table_8_2g_models"]
        fitted = models[(models["endpoint"] == "tbr") & (models["window"] == dl.EXERCISE_WINDOW_SESSION)]
        assert fitted["converged"].all() and fitted["estimate"].notna().all()

        # Table 8.3b: the reference setting against no override, paired independently.
        classified = ex.with_setting_groups(loaded["analyzed"])
        users, difference = _independent_primary(classified, ex.SETTING_GROUP_COLUMN, ex.SETTING_AT_REFERENCE,
                                                 NO_OVERRIDE)
        table_3b = outputs["8_3"]["table_8_3b_parametric"]
        first = table_3b[(table_3b["comparison"] == f"{ex.SETTING_AT_REFERENCE} against {NO_OVERRIDE}")
                         & (table_3b["window"] == dl.EXERCISE_WINDOW_SESSION)].set_index("endpoint")
        assert first.loc["users", "n_pairs"] == users
        assert abs(first.loc["tbr", "difference_mean"] - difference) < TOLERANCE
        # Table 8.3a: the sessions at the reference setting are those whose preset has insulin needs
        # of 40 (with a target) or 30 (with none); the other sessions with a preset are at other settings.
        table_3a = outputs["8_3"]["table_8_3a_sessions_by_setting"].set_index("group")
        at_start = primary[primary["exposure_group"] == AT_START]
        in_range = at_start["at_start_insulin_needs_percent"].isin(REFERENCE_NEEDS_OF_THE_WORLD)
        assert 0 < int(in_range.sum()) < len(at_start)
        assert table_3a.loc[ex.SETTING_AT_REFERENCE, "n_sessions"] == int(in_range.sum())
        assert table_3a.loc[ex.SETTING_OTHER, "n_sessions"] == int((~in_range).sum())
        assert list(table_3a.index) == [ex.SETTING_AT_REFERENCE, ex.SETTING_OTHER, ex.SETTING_PREMEAL_IN_SESSION, NO_OVERRIDE]
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def test_a_world_too_small_for_any_statistic():
    """Three type 1 users: every comparison, band, and model is withheld, the figures say so, and
    every file is still written."""
    loaded = _loaded(build_world({"type1": 3}, seed=SEED + 1))
    folder = tempfile.mkdtemp()
    try:
        outputs = _run_all(loaded, folder)
        _check_written(folder)
        assert outputs["8_2"]["table_8_2a_parametric"]["withheld"].all()
        assert outputs["8_2"]["table_8_2g_models"]["estimate"].isna().all()
        assert outputs["8_3"]["table_8_3b_parametric"]["withheld"].all()
        assert not outputs["8_2"]["figure_8_2c_glucose_by_time"]["drawn"].any()
        assert outputs["8_1"]["table_8_1c_use_by_user"]["withheld"].all()
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def test_record_counts_that_do_not_split_in_full_are_refused():
    """The duration split of §7.1 must account for every record with a start."""
    loaded = _loaded(build_world({"type1": 1}, seed=SEED + 2))
    record_counts = loaded["record_counts"].copy()
    record_counts.loc[0, "records_with_duration_not_positive"] += 1
    raises(AssertionError, "do not add up to their records with a start",
           lambda: ANALYSIS_8_1.table_8_1a(ANALYSIS_8_1.attach_window_coverage(loaded["every_session"],
                                                                                loaded["every_window"]),
                                           record_counts))


def test_an_unknown_version_class_is_refused():
    """A version class the staging does not write (here the old literal) halts the data checks."""
    loaded = _loaded(build_world({"type1": 1}, seed=SEED + 3))
    override_recording = loaded["override_recording"].copy()
    override_recording.loc[override_recording["record_type"] == "physicalActivity", "version_class"] = "not Loop's type"
    sessions = ANALYSIS_8_1.attach_window_coverage(loaded["every_session"], loaded["every_window"])
    raises(AssertionError, "unknown version class",
           lambda: ANALYSIS_8_1.data_checks(sessions, loaded["record_counts"], override_recording))


if __name__ == "__main__":
    run_tests([
        test_the_three_analyses_end_to_end,
        test_a_world_too_small_for_any_statistic,
        test_record_counts_that_do_not_split_in_full_are_refused,
        test_an_unknown_version_class_is_refused,
    ], "test_analysis_exercise_end_to_end")
