"""
Offline test for the by-diagnosis-group tables of the preset analyses of the
transition window (8-2, 8-3, 8-4, and IR-1) and the helpers they share with
analysis 8-1 (analysis/utils/diagnosis_series.py). No Spark.

Every frame is invented and built as the loaders return it with
diagnosis_groups=None: every diagnosis group present, a type-1 series and a
LADA series with enough users, and a type-2, an other, and an unknown series
below MIN_USERS_PER_SERIES. The checks:
- the shared helpers count users by row or by a user column, refuse a user
  with two diagnosis groups or with none, and write the head columns;
- in each analysis the by-group table lists every series, a series with
  enough users repeats the primary table built on its own rows, and a series
  below the minimum carries its count and no statistic.

pytest-free (the run_all_tests.py convention): assertions run from __main__.

Run locally:
    /Users/mconn/miniconda3/envs/tidepool-data-science-simulator-dev/bin/python \\
        FDA_real_world_data/testing/analysis/test_preset_analyses_by_diagnosis_group.py
"""
import importlib.util
import os
import sys

import matplotlib
matplotlib.use("Agg")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.abspath(os.path.join(HERE, "..", ".."))
sys.path.insert(0, os.path.join(PROJECT, "analysis"))
sys.path.insert(0, PROJECT)

from testing.offline_test_helpers import raises  # noqa: E402
from utils import diagnosis_series  # noqa: E402


def load_analysis(module_name, file_name):
    spec = importlib.util.spec_from_file_location(module_name, os.path.join(PROJECT, "analysis", file_name))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


analysis_8_2 = load_analysis("analysis_8_2", "analysis_8-2_glycemic_outcomes_during_preset_activation.py")
analysis_8_3 = load_analysis("analysis_8_3", "analysis_8-3_preset_parameter_changes.py")
analysis_8_4 = load_analysis("analysis_8_4", "analysis_8-4_preset_activation_duration.py")
analysis_ir_1 = load_analysis("analysis_ir_1", "analysis_ir-1_preset_characterization.py")

# Invented users per diagnosis group: type 1 and LADA (both LADA groups
# together) have enough users, the other three series are below the minimum.
USERS_PER_GROUP = {"type1": 8, "type1 with LADA label": 2, "lada": 4, "type2": 3, "other": 1, "unknown": 0}
USERS_PER_SERIES = {"Type 1": 8, "LADA": 6, "Type 2": 3, "Other": 1, "Unknown": 0}
DRAWN_SERIES = {"Type 1": 1, "LADA": 1, "Type 2": 0, "Other": 0, "Unknown": 0}
SERIES_LABELS = [label for label, _ in diagnosis_series.DIAGNOSIS_SERIES]
HEAD_COLUMNS = ["Series", "Groups", "Drawn", "Users"]


def users_and_groups():
    return [(f"{group}_{number}", group) for group, users in USERS_PER_GROUP.items() for number in range(users)]


def check_head(table, label):
    """The head columns of a by-group table: every series, its users, and whether it is drawn."""
    assert list(table.columns[:4]) == HEAD_COLUMNS, (label, list(table.columns))
    assert list(dict.fromkeys(table["Series"])) == SERIES_LABELS, (label, list(dict.fromkeys(table["Series"])))
    first_rows = table.drop_duplicates("Series").set_index("Series")
    assert first_rows["Users"].to_dict() == USERS_PER_SERIES, (label, first_rows["Users"].to_dict())
    assert first_rows["Drawn"].to_dict() == DRAWN_SERIES, (label, first_rows["Drawn"].to_dict())
    assert first_rows.loc["LADA", "Groups"] == "lada + type1 with LADA label", label


def check_series_repeats_primary_table(table, series_label, primary_table, label):
    """A drawn series holds the primary table built on its own rows, cell for cell."""
    rows = table[table["Series"] == series_label].drop(columns=HEAD_COLUMNS).reset_index(drop=True)
    assert rows[list(primary_table.columns)].astype(str).equals(primary_table.reset_index(drop=True).astype(str)), label


def check_count_only(table, statistic_columns, label):
    """A series below the minimum has no value in any statistic column."""
    thin = table[table["Drawn"] == 0]
    assert len(thin) > 0, label
    assert thin[statistic_columns].isna().all().all(), (label, thin[statistic_columns])


# ---------------------------------------------------------------- the shared helpers

def test_series_cover_every_group_and_the_minimum_is_five():
    covered = [group for _, groups in diagnosis_series.DIAGNOSIS_SERIES for group in groups]
    assert sorted(covered) == sorted(USERS_PER_GROUP), covered
    assert diagnosis_series.TYPE1_LADA_SERIES == diagnosis_series.DIAGNOSIS_SERIES[:2]
    assert diagnosis_series.MIN_USERS_PER_SERIES == 5
    print("PASS: the series cover every diagnosis group once; the minimum is 5 users")


def test_series_frames_count_rows_or_distinct_users():
    # four users of type 2 with three rows each: 12 rows, 4 users
    frame = pd.DataFrame([{"_userId": f"u{user}", "diagnosis_group": "type2"} for user in range(4) for _ in range(3)])
    by_rows = {label: drawn for label, _, _, drawn in diagnosis_series.series_frames(frame)}
    by_users = {label: drawn for label, _, _, drawn in diagnosis_series.series_frames(frame, user_column="_userId")}
    assert by_rows["Type 2"] is True, "12 rows reach the minimum when a row is a user"
    assert by_users["Type 2"] is False, "4 distinct users do not"
    print("PASS: a series is counted by rows, or by distinct users when the user column is named")


def test_attach_diagnosis_group_refuses_two_groups_or_none():
    pairs = pd.DataFrame({"_userId": ["a", "a", "b"], "value": [1.0, 2.0, 3.0]})
    source = pd.DataFrame({"_userId": ["a", "a", "b"], "diagnosis_group": ["type1", "type1", "lada"]})
    attached = diagnosis_series.attach_diagnosis_group(pairs, source)
    assert list(attached["diagnosis_group"]) == ["type1", "type1", "lada"] and "diagnosis_group" not in pairs.columns
    two_groups = pd.DataFrame({"_userId": ["a", "a", "b"], "diagnosis_group": ["type1", "type2", "lada"]})
    raises(AssertionError, "more than one diagnosis group",
           lambda: diagnosis_series.attach_diagnosis_group(pairs, two_groups))
    raises(AssertionError, "no diagnosis group",
           lambda: diagnosis_series.attach_diagnosis_group(pairs, source[source["_userId"] == "a"]))
    print("PASS: a user's group is attached by user; two groups or none is refused")


# ---------------------------------------------------------------- analysis 8-2

def activations_8_2():
    """Per-activation rows with endpoints: every user has two activations of one
    preset name in each of the three periods."""
    rng = np.random.default_rng(2)
    rows = []
    for user, group in users_and_groups():
        for segment in (analysis_8_2.TB, analysis_8_2.AB1, analysis_8_2.AB2):
            for _ in range(2):
                time_in_range = rng.uniform(50, 90)
                rows.append({
                    "_userId": user, "diagnosis_group": group, "segment": segment, "overridePreset": "Invented",
                    "brsf": 0.5, "btl": 100, "bth": 110, "crsf": 1.0, "issf": 1.0, "duration": 3600,
                    "outcome_window_seconds": 10800,
                    "tbr_very_low": rng.uniform(0, 1), "tbr": rng.uniform(1, 4), "tir": time_in_range,
                    "tar": 96 - time_in_range, "tar_very_high": rng.uniform(0, 5),
                    "mean_glucose": rng.uniform(110, 170), "cv": rng.uniform(20, 40),
                    "hypo_events": int(rng.integers(0, 2)), "window_hours": 3.0,
                    "is_valid_name_only_seg2": True, "is_valid_name_only_seg3": True,
                })
    return pd.DataFrame(rows)


def test_8_2_tables_by_diagnosis_series():
    activations = activations_8_2()
    table_a = analysis_8_2.create_table_8_2a_by_diagnosis(activations)
    check_head(table_a, "Table 8.2a")
    type1 = activations[activations["diagnosis_group"] == "type1"]
    check_series_repeats_primary_table(table_a, "Type 1", analysis_8_2.create_table_8_2a(type1), "Table 8.2a")
    thin = table_a[table_a["Series"] == "Type 2"]
    assert len(thin) == 1 and thin["Characteristic"].iloc[0] == analysis_8_2.USERS_IN_BOTH_PERIODS_LABEL
    assert thin["N or Median [IQR]"].iloc[0] == "3", "a thin series keeps its count of users and no other row"

    pairs = analysis_8_2.pooled_endpoint_pairs_all_groups(activations, analysis_8_2.AB1)
    parametric, nonparametric = analysis_8_2.create_endpoint_table_by_diagnosis(pairs, "Autobolus")
    for table in (parametric, nonparametric):
        check_head(table, "Table 8.2b")
        assert set(table["Override Type"]) == {analysis_8_2.POOLED_PRESETS}, "pooled across preset names only"
    primary_parametric, primary_nonparametric = analysis_8_2.create_endpoint_table(
        {analysis_8_2.POOLED_PRESETS: pairs[pairs["diagnosis_group"] == "type1"]}, "Autobolus")
    check_series_repeats_primary_table(parametric, "Type 1", primary_parametric, "Table 8.2b parametric")
    check_series_repeats_primary_table(nonparametric, "Type 1", primary_nonparametric, "Table 8.2b nonparametric")
    check_count_only(parametric, ["Temp Basal Mean ± SD", "Autobolus Mean ± SD", "Paired Diff Mean ± SD",
                                  "p (paired t-test)"], "Table 8.2b parametric")
    check_count_only(nonparametric, ["Temp Basal Median [IQR]", "Autobolus Median [IQR]",
                                     "Paired Diff Median [IQR]", "p (Wilcoxon signed-rank)"], "Table 8.2b nonparametric")
    type2 = parametric[parametric["Series"] == "Type 2"]
    assert len(type2) == len(analysis_8_2.ENDPOINTS) and set(type2["N"]) == {3}
    assert set(parametric[parametric["Series"] == "Unknown"]["N"]) == {0}, "a series with no user is a row of zero"
    print("PASS: 8-2 Tables 8.2a and 8.2b per series; thin series are counts only")


def test_8_2_writes_one_by_group_file_per_table():
    import tempfile
    activations = activations_8_2()
    with tempfile.TemporaryDirectory() as output_dir:
        analysis_8_2.write_by_diagnosis_outputs(activations, activations, output_dir)
        assert sorted(os.listdir(output_dir)) == [
            "table_8_2a_by_diagnosis_group.csv",
            "table_8_2b_nonparametric_by_diagnosis_group.csv",
            "table_8_2b_parametric_by_diagnosis_group.csv",
            "table_8_2c_nonparametric_by_diagnosis_group.csv",
            "table_8_2c_parametric_by_diagnosis_group.csv",
        ], sorted(os.listdir(output_dir))
        second = pd.read_csv(os.path.join(output_dir, "table_8_2c_parametric_by_diagnosis_group.csv"))
        assert "Autobolus (2nd) Mean ± SD" in second.columns, "Table 8.2c keeps its own column label"
    print("PASS: 8-2 writes Table 8.2a, 8.2b, and 8.2c by diagnosis group, five files")


# ---------------------------------------------------------------- analysis 8-3

def pairs_8_3():
    """Two presets per user: the paired (user, preset) rows load_data returns."""
    rng = np.random.default_rng(3)
    rows = []
    for user, group in users_and_groups():
        for preset in ("Invented A", "Invented B"):
            row = {"_userId": user, "overridePreset": preset, "diagnosis_group": group}
            for _, first_column, second_column, _ in analysis_8_3.PARAMETERS:
                row[first_column] = rng.uniform(0.5, 1.5)
                row[second_column] = row[first_column] + rng.normal(0, 0.1)
            rows.append(row)
    return pd.DataFrame(rows)


def test_8_3_table_by_diagnosis_series():
    pairs = pairs_8_3()
    parametric, nonparametric = analysis_8_3.create_table_8_3a_by_diagnosis(pairs)
    primary = analysis_8_3.create_table_8_3a(pairs[pairs["diagnosis_group"].isin(("lada", "type1 with LADA label"))])
    for table, primary_table in ((parametric, primary[0]), (nonparametric, primary[1])):
        check_head(table, "Table 8.3a")
        check_series_repeats_primary_table(table, "LADA", primary_table, "Table 8.3a")
    assert set(parametric[parametric["Series"] == "Type 1"]["N"]) == {16}, "N counts pairs: two presets per user"
    type2 = parametric[parametric["Series"] == "Type 2"]
    assert set(type2["N"]) == {6} and set(type2["Users"]) == {3}, "six pairs of three users is a count only"
    check_count_only(parametric, ["Temp Basal Mean ± SD", "Autobolus Mean ± SD", "Paired Diff Mean ± SD (95% CI)",
                                  "p (paired t-test)"], "Table 8.3a parametric")
    check_count_only(nonparametric, ["Temp Basal Median [IQR]", "Paired Diff Median [IQR]",
                                     "p (Wilcoxon signed-rank)", "Normality (Shapiro p)"], "Table 8.3a nonparametric")
    print("PASS: 8-3 Table 8.3a per series; the minimum is on users, not on pairs")


# ---------------------------------------------------------------- analysis 8-4

def users_8_4():
    """One row per user, as load_data returns it; every other user has no preset use."""
    rng = np.random.default_rng(4)
    rows = []
    for number, (user, group) in enumerate(users_and_groups()):
        row = {"_userId": user, "diagnosis_group": group}
        for period in ("seg1", "seg2"):
            activations = 0 if number % 2 else int(rng.integers(1, 9))
            hours = float(activations * rng.uniform(0.5, 3))
            row[f"total_duration_hr_{period}"] = hours
            row[f"n_activations_{period}"] = activations
            row[f"mean_duration_hr_{period}"] = hours / activations if activations else np.nan
        rows.append(row)
    return pd.DataFrame(rows)


def test_8_4_table_by_diagnosis_series():
    users = users_8_4()
    parametric, nonparametric = analysis_8_4.create_table_8_4a_by_diagnosis(users)
    primary = analysis_8_4.create_table_8_4a(users[users["diagnosis_group"] == "type1"])
    for table, primary_table in ((parametric, primary[0]), (nonparametric, primary[1])):
        check_head(table, "Table 8.4a")
        check_series_repeats_primary_table(table, "Type 1", primary_table, "Table 8.4a")
    type2 = parametric[parametric["Series"] == "Type 2"]
    assert list(type2["Outcome"]) == [label for label, *_ in analysis_8_4.OUTCOMES], "one row per outcome, no n (%) row"
    assert type2["N"].iloc[0] == 3
    check_count_only(parametric, ["Temp Basal Mean ± SD", "Autobolus Mean ± SD", "Paired Diff Mean ± SD (95% CI)",
                                  "p (paired t-test)"], "Table 8.4a parametric")
    check_count_only(nonparametric, ["Temp Basal Median [IQR]", "Autobolus Median [IQR]", "Paired Diff Median [IQR]",
                                     "p (Wilcoxon signed-rank)"], "Table 8.4a nonparametric")
    print("PASS: 8-4 Table 8.4a per series; thin series are counts only")


# ---------------------------------------------------------------- analysis IR-1

def activations_and_cohort_users_ir_1():
    """Activations as prepare_activations returns them, and the cohort user
    list with twice the users: every user with activations plus one without."""
    rng = np.random.default_rng(1)
    activations, cohort_users = [], []
    for user, group in users_and_groups():
        cohort_users.append({"_userId": user, "diagnosis_group": group})
        cohort_users.append({"_userId": f"{user}_no_preset", "diagnosis_group": group})
        for segment, _ in analysis_ir_1.PERIODS:
            for _ in range(2):
                activations.append({
                    "_userId": user, "diagnosis_group": group, "segment": segment, "overridePreset": "Invented",
                    "basalRateScaleFactor": rng.uniform(0.5, 1.5), "carbRatioScaleFactor": rng.uniform(0.7, 1.4),
                    "insulinSensitivityScaleFactor": rng.uniform(0.7, 1.4),
                    "bg_target_low": 100.0, "bg_target_high": float(rng.integers(110, 150)),
                    "duration": float(rng.integers(600, 7200)), "stated_duration": 7200.0,
                })
    activations = analysis_ir_1.prepare_activations(pd.DataFrame(activations))
    return activations, pd.DataFrame(cohort_users)


def test_ir_1_tables_by_diagnosis_series():
    activations, cohort_users = activations_and_cohort_users_ir_1()
    tables = analysis_ir_1.create_tables_ir1_by_diagnosis(activations, cohort_users)
    assert list(tables) == ["table_ir1a_parameter_distributions", "table_ir1b_activation_durations",
                            "table_ir1c_per_user_full_cohort", "table_ir1d_per_user_preset_users"]
    type1_activations = activations[activations["diagnosis_group"] == "type1"]
    type1_cohort_users = cohort_users[cohort_users["diagnosis_group"] == "type1"]
    primary = {
        "table_ir1a_parameter_distributions": analysis_ir_1.create_table_ir1a(type1_activations),
        "table_ir1b_activation_durations": analysis_ir_1.create_table_ir1b(type1_activations),
        "table_ir1c_per_user_full_cohort": analysis_ir_1.create_table_ir1c(type1_activations, type1_cohort_users),
        "table_ir1d_per_user_preset_users": analysis_ir_1.create_table_ir1d(type1_activations),
    }
    statistic_columns = ["Mean ± SD", "Min–Max", "Median [IQR]"]
    periods = [label for _, label in analysis_ir_1.PERIODS]
    for stem, table in tables.items():
        assert list(table.columns[:4]) == HEAD_COLUMNS, stem
        assert list(dict.fromkeys(table["Series"])) == SERIES_LABELS, stem
        check_series_repeats_primary_table(table, "Type 1", primary[stem], stem)
        check_count_only(table, statistic_columns, stem)
        other = table[table["Series"] == "Other"]
        assert list(other["Period"]) == periods, (stem, "one row per period for a thin series")

    # Activation tables count the users with an activation; the zero-filled
    # table counts cohort users, twice as many here.
    users_of = lambda table: table.drop_duplicates("Series").set_index("Series")["Users"].to_dict()  # noqa: E731
    assert users_of(tables["table_ir1a_parameter_distributions"]) == USERS_PER_SERIES
    assert users_of(tables["table_ir1c_per_user_full_cohort"]) == {k: 2 * v for k, v in USERS_PER_SERIES.items()}
    drawn_of = lambda table: table.drop_duplicates("Series").set_index("Series")["Drawn"].to_dict()  # noqa: E731
    assert drawn_of(tables["table_ir1d_per_user_preset_users"]) == DRAWN_SERIES
    assert drawn_of(tables["table_ir1c_per_user_full_cohort"]) == dict(DRAWN_SERIES, **{"Type 2": 1}), \
        "six cohort users reach the minimum for the zero-filled table although three have an activation"
    thin_users = tables["table_ir1b_activation_durations"]
    assert set(thin_users[thin_users["Series"] == "Type 2"]["N users"]) == {3}
    print("PASS: IR-1 Tables IR-1a to IR-1d per series; each table's minimum is on the users its statistics rest on")


if __name__ == "__main__":
    test_series_cover_every_group_and_the_minimum_is_five()
    test_series_frames_count_rows_or_distinct_users()
    test_attach_diagnosis_group_refuses_two_groups_or_none()
    test_8_2_tables_by_diagnosis_series()
    test_8_2_writes_one_by_group_file_per_table()
    test_8_3_table_by_diagnosis_series()
    test_8_4_table_by_diagnosis_series()
    test_ir_1_tables_by_diagnosis_series()
    print("test_preset_analyses_by_diagnosis_group: all checks passed")
