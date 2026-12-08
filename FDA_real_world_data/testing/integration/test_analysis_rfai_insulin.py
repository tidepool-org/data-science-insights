"""Integration test for the insulin class analysis (PLN-RFAI-0001) on the synthetic fixture.

Builds or reuses the test catalog (run_pipeline.session), runs analysis 8-1 into one
temporary folder, then analysis/analysis_rfai_insulin_class_outcomes.py into another,
both over a RedirectingSpark so they read the test_* tables. The insulin class analysis
is handed analysis 8-1's folder: the all-users block of its Table 8.2a must reproduce
analysis 8-1's Table 8.1a of the same run.

The analysis makes its hard checks inside run_analysis and raises when one fails, so a
return means every one passed: the loaders' derived columns, the endpoints closed against
the outcome days, every window of the transition population in the insulin table once,
the all-users block against analysis 8-1's Table 8.1a, the autobolus class values against
glycemic_endpoints_ab_days, and no user identifier column in a written file.

The assertions after it pin the written tables. Each expectation is derived by hand in
the comment beside it from two facts of the fixture (testing/integration/archetypes.md):

  - The nine insulin class archetypes int_user_43..51 are the only users whose doses
    carry a brand. No other user has an outcome day here, and no other window has a
    single-brand day.
  - The transition population is the windows of int_user_01, 02, 03, 08, 09, 12, 13, 14,
    15, 16, and 24 (test_transition_cohort.py and test_analysis_8_5.py name them) and
    the windows of int_user_43, 44, 45, and 46 (test_insulin_staging_tables.py). Every
    one of these users is type 1. int_user_50, the one type 2 user, has autobolus days
    only and so no window.

The days behind each archetype are in test_insulin_staging_tables.py (EXPECTED_DAYS):

  user  temporary-basal outcome days   autobolus outcome days            window
  43    0-13 Novolog (14, RAI)         14-27 Novolog (14, RAI)           confirmed Novolog
  44    0-13 Lyumjev (14, URAI)        14-27 Lyumjev (14, URAI)          confirmed Lyumjev
  45    0-12 Humalog (13, RAI)         14-27 Fiasp (14, URAI)            multiple
  46    none (days 0-13 unbranded)     14-27 Novolog (14, RAI)           not confirmed
  47    0-27 Fiasp (28, URAI)          none                              none
  48    day 0 Novolog (1, RAI)         days 1 and 3-27 Novolog (26, RAI) none
  49    none                           4-27 Apidra (24, not on label)    none
  50    none                           0-27 Novolog (28, RAI), type 2    none
  51    none                           0-13 Novolog, 14-27 Humalog       none
                                       (28, RAI)

int_user_45's day 13 holds two brands and int_user_48's day 2 holds 200 readings, under
the floor of 201, so neither is an outcome day.

The expectations have not been run. They are verified only when this file passes on
Databricks against the test catalog.

Held back (MC, 2026-12-05): while build_synthetic_bddp.INSULIN_USERS_HELD_BACK is True the
nine users are not in the fixture and the harness builds none of the insulin tables, so
this test cannot pass; the test runner leaves it out (HELD_BACK_TESTS), and the file run
by itself stops with that reason before it touches Spark. To run it: set the flag False,
rebuild the catalog (run_pipeline.main(spark)), and run this file, or the runner with
ONLY=analysis_rfai_insulin.

Run on Databricks.
"""

import csv
import importlib.util
import os
import shutil
import sys
import tempfile

import pandas as pd

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/integration"
sys.path.insert(0, os.path.join(_here, "..", ".."))
sys.path.insert(0, os.path.join(_here, "..", "..", "analysis"))

from testing.integration import build_synthetic_bddp as fixture  # noqa: E402
from testing.integration import run_pipeline  # noqa: E402


def _load_analysis(file_name, module_name):
    """An analysis file as a module; the file names carry hyphens, so they cannot be imported by name."""
    spec = importlib.util.spec_from_file_location(module_name, os.path.join(_here, "..", "..", "analysis", file_name))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


analysis_8_1 = _load_analysis(
    "analysis_8-1_comparative_clinical_performance_and_safety_of_autobolus_vs_temporary_basal_dosing_strategies.py",
    "analysis_8_1")
analysis_insulin = _load_analysis("analysis_rfai_insulin_class_outcomes.py", "analysis_rfai_insulin")


# ---------------------------------------------------------------------------
# Labels, as the analysis writes them
# ---------------------------------------------------------------------------

TEMP_BASAL = analysis_insulin.DOSING_STRATEGY_TEMP_BASAL
AUTOBOLUS = analysis_insulin.DOSING_STRATEGY_AUTOBOLUS
RAI = analysis_insulin.RAPID_ACTING[0]
URAI = analysis_insulin.ULTRA_RAPID_ACTING[0]
NOT_ON_LABEL = analysis_insulin.NOT_ON_LABEL[0]
FIASP = analysis_insulin.FIASP[0]
LYUMJEV = analysis_insulin.LYUMJEV[0]
NOVOLOG = analysis_insulin.NOVOLOG[0]
HUMALOG = analysis_insulin.HUMALOG[0]
ALL_USERS = analysis_insulin.ALL_USERS
SMALL_SUBGROUP_USERS = analysis_insulin.SMALL_SUBGROUP_USERS  # 5


# ---------------------------------------------------------------------------
# Expectations, each derived from the table in the docstring
# ---------------------------------------------------------------------------

# The transition population: eleven older windows and four insulin class windows, one per user.
OLDER_TRANSITION_USERS = {"int_user_01", "int_user_02", "int_user_03", "int_user_08", "int_user_09", "int_user_12",
                          "int_user_13", "int_user_14", "int_user_15", "int_user_16", "int_user_24"}
INSULIN_TRANSITION_USERS = {"int_user_43", "int_user_44", "int_user_45", "int_user_46"}
EXPECTED_TRANSITION_POPULATION = OLDER_TRANSITION_USERS | INSULIN_TRANSITION_USERS  # 15 windows

# Table 8.4a, the data checks.
EXPECTED_DATA_CHECKS = {
    # The users whose autobolus outcome days of the outcomes by guardrail group (ab_day_cohort's
    # is_outcome_day) are all outcome days here, of one class: 43 (RAI), 44 (URAI), 45 (URAI;
    # its Humalog days are temporary-basal days), 46 (RAI), 48 (RAI; day 2 fails coverage in
    # both tables), 50 (RAI), and 51 (RAI; Novolog and Humalog are one class). 7 users. 49 is
    # not compared: its days 0-3 carry an inhaled dose, so they are autobolus outcome days
    # there and not here (MC, 2026-12-07). This check is not restricted to the primary groups: run_analysis hands
    # check_reproduces_ab_days every user-day and every endpoint row, so int_user_50 (type 2)
    # is compared. int_user_47 has no autobolus day. Every other user's autobolus outcome days
    # carry no brand, so none of them is an outcome day here.
    "Users compared with the outcomes by guardrail group": 7,
    # int_user_49's days 0-3: an Apidra autobolus day with four Afrezza doses, not analyzed
    f"{AUTOBOLUS}: of which a single brand and a dose of an inhaled insulin, not analyzed": 4,
    f"{TEMP_BASAL}: of which a single brand and a dose of an inhaled insulin, not analyzed": 0,
    # The window counts read the primary groups only. That leaves every window in: the
    # population is all type 1, and int_user_50 has no window.
    "Windows of the transition population": 15,          # 11 older + 43, 44, 45, 46
    "of which a confirmed insulin type": 2,              # 43 (Novolog) and 44 (Lyumjev)
    # no window of the fixture carries Novolog and Humalog and no other brand
    "of which confirmed on the two rapid-acting brands, in the class and in neither brand's group": 0,
    "of which more than one insulin type": 1,            # 45 (Humalog, then Fiasp)
    "of which no confirmed insulin type": 12,            # the 11 older windows (no branded day) + 46
                                                         # (no single-brand day in the first period)
    "of which confirmed on the brand not on the labeling": 0,  # 49, the Apidra user, has no window
}
# The hard checks the table lists: six, every one passed, the reproduction of the outcomes by
# guardrail group included (the analysis reads glycemic_endpoints_ab_days, so it runs).
EXPECTED_HARD_CHECKS = 6

# Table 8.1b, the dosing days by class at all ages, the primary groups (int_user_50 out):
# (dosing strategy, class) -> (users, outcome days).
EXPECTED_TABLE_8_1B = {
    (TEMP_BASAL, RAI): (3, 28),           # 43 (14) + 45 (13) + 48 (1)
    (TEMP_BASAL, URAI): (2, 42),          # 44 (14) + 47 (28)
    (TEMP_BASAL, NOT_ON_LABEL): (0, 0),   # no Apidra temporary-basal day
    (AUTOBOLUS, RAI): (4, 82),            # 43 (14) + 46 (14) + 48 (26) + 51 (28); 50's 28 type 2 days are out
    (AUTOBOLUS, URAI): (2, 28),           # 44 (14) + 45 (14)
    (AUTOBOLUS, NOT_ON_LABEL): (1, 24),   # 49 (24; days 0-3 carry an inhaled dose)
}
# Every subgroup has fewer than SMALL_SUBGROUP_USERS (5) users, so every one is withheld:
# counts only, no statistic. The largest is autobolus RAI with 4; int_user_50 leaking into the
# primary groups would make it 5 and not withheld.

# Table 8.2, the flow of the windows: the "all" group (every diagnosis group) at each stage, one
# window per user, so users and windows agree.
EXPECTED_FLOW_WINDOWS = [
    15,  # the transition population (above)
    3,   # a single-brand day in the temporary-basal period: 43 (14), 44 (14), 45 (13); 46's are unbranded
    3,   # a single-brand day in both periods: the same three, 14 autobolus days each
    2,   # one brand: 43 and 44; 45 carries Humalog and Fiasp
]

# Table 8.2a: the blocks in order, each with its number of windows (N on each of the eight
# endpoint rows) and whether it is withheld (fewer than SMALL_SUBGROUP_USERS windows). Only the
# all-users block holds statistics. Every insulin group has one window or none on a fixture this
# small, so every one is withheld.
EXPECTED_TABLE_8_2A = [
    (ALL_USERS, 15, False),  # every window of the transition population, confirmed or not
    (RAI, 1, True),          # 43
    (URAI, 1, True),         # 44
    (FIASP, 0, True),        # 45 is "multiple", so no confirmed Fiasp window
    (LYUMJEV, 1, True),      # 44
    (NOVOLOG, 1, True),      # 43
    (HUMALOG, 0, True),      # 45 is "multiple"
]

# Column names that identify a user, compared in lower case without underscores.
USER_ID_NAMES = ("userid", "ptid")


# ---------------------------------------------------------------------------
# Checks on the written folder
# ---------------------------------------------------------------------------

def _read_text(folder, name):
    """A written table with every value as its text, a missing value as ''."""
    return pd.read_csv(os.path.join(folder, name), dtype=str, keep_default_na=False)


def check_written_files(folder):
    """(1) Every file of WRITTEN_TABLES and WRITTEN_FIGURES is written, with the adult windows'
    tables (the fixture's windows are of adults) and no other file but the tables of an age group
    with a window (AGE_REPEAT_TABLES): no brand has SMALL_SUBGROUP_USERS windows, so the test
    across the brands never runs and no post-hoc table is written. No file has a column that
    names a user."""
    written = set(os.listdir(folder))
    adult_tables = {name for name in analysis_insulin.AGE_REPEAT_TABLES if name.startswith("table_8_3c")}
    expected = set(analysis_insulin.WRITTEN_TABLES) | set(analysis_insulin.WRITTEN_FIGURES) | adult_tables
    allowed = expected | set(analysis_insulin.AGE_REPEAT_TABLES)
    assert expected <= written <= allowed, f"missing {sorted(expected - written)}; unexpected {sorted(written - allowed)}"
    for name in sorted(name for name in written if name.endswith(".csv")):
        with open(os.path.join(folder, name), newline="") as handle:
            header = next(csv.reader(handle), [])
        identifying = [column for column in header
                       if any(word in column.lower().replace("_", "") for word in USER_ID_NAMES)]
        assert not identifying, f"{name} carries user identifier column(s) {identifying}"
    print(f"PASS: the {len(expected)} files of WRITTEN_TABLES and WRITTEN_FIGURES are written, no table with a user identifier column")


def check_data_checks(folder):
    """(2) Table 8.4a: every hard check passed, the users compared with the outcomes by guardrail
    group, and the window counts."""
    table = _read_text(folder, "table_8_4a_data_checks.csv")
    hard = table[table["kind"] == "Hard check"]
    assert len(hard) == EXPECTED_HARD_CHECKS and (hard["value"] == "passed").all(), hard.to_string(index=False)
    for check, expected in EXPECTED_DATA_CHECKS.items():
        rows = table[table["check"] == check]
        assert len(rows) == 1, f"table 8.4a: {len(rows)} row(s) named {check!r}"
        observed = int(rows["value"].iloc[0])
        assert observed == expected, f"table 8.4a, {check}: expected {expected}, got {observed}"
    print("PASS: table 8.4a: hard checks passed; 7 users compared with the outcomes by guardrail group; "
          "windows 15, confirmed 2, more than one insulin type 1, not confirmed 12, not on the labeling 0")


def check_table_8_1b(folder):
    """(3) Table 8.1b: users and outcome days of each (dosing strategy, class) at all ages, and
    beside it for the pediatric (6-17), adult (18+), and age-unknown groups, each subgroup
    withheld with no statistic. The one pediatric user is int_user_47 (temporary basal, Fiasp, 28
    days at 11.9 to 12.0 years); every other insulin class user is an adult of known age, so the
    adult rows are the all-ages rows less int_user_47 and the age-unknown rows are empty."""
    table = pd.read_csv(os.path.join(folder, "table_8_1b_parametric.csv"))
    age_unknown = analysis_insulin.AGE_GROUP_AS_WRITTEN[analysis_insulin.AGE_BAND_UNKNOWN]
    age_groups = [analysis_insulin.AGE_GROUP_ALL, analysis_insulin.AGE_GROUP_PEDIATRIC, analysis_insulin.ADULT_AGE_BAND,
                  age_unknown]
    assert len(table) == len(EXPECTED_TABLE_8_1B) * len(age_groups), f"table 8.1b: {len(table)} rows"
    assert set(table["age_group"].astype(str)) == set(age_groups), set(table["age_group"])
    pediatric = {key: (0, 0) for key in EXPECTED_TABLE_8_1B}
    pediatric[(TEMP_BASAL, URAI)] = (1, 28)
    expected = {
        analysis_insulin.AGE_GROUP_ALL: EXPECTED_TABLE_8_1B,
        analysis_insulin.AGE_GROUP_PEDIATRIC: pediatric,
        analysis_insulin.ADULT_AGE_BAND: {key: (users - pediatric[key][0], days - pediatric[key][1])
                                          for key, (users, days) in EXPECTED_TABLE_8_1B.items()},
        age_unknown: {key: (0, 0) for key in EXPECTED_TABLE_8_1B},
    }
    statistics = [column for column in table.columns if column.endswith(
        tuple(f"_{statistic}" for statistic in analysis_insulin.PARAMETRIC_STATISTICS))]
    for age_group, cells in expected.items():
        for (strategy, label), (users, days) in cells.items():
            rows = table[(table["dosing_strategy"] == strategy) & (table["insulin_group"] == label)
                         & (table["age_group"].astype(str) == age_group)]
            assert len(rows) == 1, f"table 8.1b: {len(rows)} row(s) for {strategy}, {label}, {age_group}"
            row = rows.iloc[0]
            observed = (int(row["n_users"]), int(row["n_days"]))
            assert observed == (users, days), (
                f"table 8.1b, {strategy}, {label}, {age_group}: expected {(users, days)}, got {observed}")
            assert str(row["withheld"]) == "True", f"table 8.1b, {strategy}, {label}, {age_group}: must be withheld"
            assert row[statistics].isna().all(), f"table 8.1b, {strategy}, {label}, {age_group}: a withheld statistic"
    print("PASS: table 8.1b: users and days of each strategy, class, and age group, every subgroup withheld")


def check_table_8_2_flow(folder):
    """(4) Table 8.2: the windows of the "all" group at each stage of the flow."""
    table = pd.read_csv(os.path.join(folder, "table_8_2_flow.csv"))
    every_group = table[table["group"] == "all"]
    stages = [stage.name for stage in analysis_insulin.transition_insulin_stages()]
    assert list(every_group["stage"]) == stages, list(every_group["stage"])
    assert list(every_group["n_windows"]) == EXPECTED_FLOW_WINDOWS, list(every_group["n_windows"])
    assert list(every_group["n_users"]) == EXPECTED_FLOW_WINDOWS, list(every_group["n_users"])
    print(f"PASS: table 8.2: windows at each stage {EXPECTED_FLOW_WINDOWS}")


def check_table_8_2a(folder, folder_8_1):
    """(5) Table 8.2a: the N of the all-users block and of each insulin group, which blocks are
    withheld, and the all-users block as analysis 8-1 wrote its Table 8.1a, text for text."""
    table = _read_text(folder, "table_8_2a_parametric.csv")
    endpoints = [label for label, _, _ in analysis_insulin.TRANSITION_ENDPOINTS]
    labels = list(dict.fromkeys(table["Insulin group"]))
    assert labels == [label for label, _, _ in EXPECTED_TABLE_8_2A], labels
    table_8_1a = _read_text(folder_8_1, analysis_insulin.TABLE_8_1A_FILES[0])
    statistics = [column for column in table_8_1a.columns if column not in ("Endpoint", "N")]
    for label, windows, withheld in EXPECTED_TABLE_8_2A:
        block = table[table["Insulin group"] == label]
        assert list(block["Endpoint"]) == endpoints, (label, list(block["Endpoint"]))
        assert [int(n) for n in block["N"]] == [windows] * len(endpoints), (label, list(block["N"]))
        assert (block["withheld"] == str(withheld)).all(), (label, list(block["withheld"]))
        if withheld:
            assert (block[statistics] == "").all().all(), f"table 8.2a, {label}: a withheld block has a statistic"
        else:
            assert block[table_8_1a.columns].values.tolist() == table_8_1a.values.tolist(), (
                f"table 8.2a, {label}: the block differs from analysis 8-1's {analysis_insulin.TABLE_8_1A_FILES[0]}")
    print("PASS: table 8.2a: all users N = 15 as analysis 8-1 wrote it; every insulin group (N 0 or 1) withheld")


class RecordingRedirectingSpark(run_pipeline.RedirectingSpark):
    """RedirectingSpark that records every table name an analysis asks for, so the test can
    show that each one was redirected: a name missing from PROD_TO_TEST is read from production."""

    def __init__(self, spark):
        super().__init__(spark)
        self.tables_read = []

    def table(self, name):
        self.tables_read.append(name)
        return super().table(name)


if __name__ == "__main__":
    assert not fixture.INSULIN_USERS_HELD_BACK, (
        "the insulin class users are held back (build_synthetic_bddp.INSULIN_USERS_HELD_BACK), so the test "
        "catalog holds no insulin table; set the flag False and rebuild with run_pipeline.main(spark) first")
    spark = run_pipeline.get_spark()

    folder_8_1 = tempfile.mkdtemp(prefix="int_test_rfai_8_1_")
    folder_insulin = tempfile.mkdtemp(prefix="int_test_rfai_insulin_")
    try:
        with run_pipeline.session(spark):
            # Precondition of every count below: the transition population, read from the
            # staged insulin table, which carries in_transition_cohort from transition_cohort.
            staged_windows = spark.table(run_pipeline.TABLES["transition_insulin_cohort"]).toPandas()
            population = set(staged_windows.loc[staged_windows["in_transition_cohort"].eq(True), "_userId"])
            assert population == EXPECTED_TRANSITION_POPULATION, (
                f"transition population: unexpected {sorted(population - EXPECTED_TRANSITION_POPULATION)}, "
                f"missing {sorted(EXPECTED_TRANSITION_POPULATION - population)}")
            print(f"PASS: the transition population is the {len(population)} expected windows")

            redirected = RecordingRedirectingSpark(spark)
            analysis_8_1.run_analysis(redirected, output_dir=folder_8_1)
            tables = analysis_insulin.run_analysis(redirected, output_dir=folder_insulin,
                                                   production_8_1_dir=folder_8_1)
            print("PASS: run_analysis returned, so every hard check of the analysis passed")

            unmapped = sorted(set(redirected.tables_read) - set(run_pipeline.PROD_TO_TEST))
            assert not unmapped, f"table(s) read without a test redirect, so from production: {unmapped}"
            always = {name[:-len(".csv")] for name in analysis_insulin.WRITTEN_TABLES}
            by_age_group = {name[:-len(".csv")] for name in analysis_insulin.AGE_REPEAT_TABLES}
            assert always <= set(tables) <= always | by_age_group, sorted(set(tables) ^ always)
            print(f"PASS: the two analyses read {len(set(redirected.tables_read))} tables, every one a test table")

            check_written_files(folder_insulin)
            check_data_checks(folder_insulin)
            check_table_8_1b(folder_insulin)
            check_table_8_2_flow(folder_insulin)
            check_table_8_2a(folder_insulin, folder_8_1)

            print("\nAll integration assertions for the insulin class analysis passed.")
    finally:
        shutil.rmtree(folder_8_1, ignore_errors=True)
        shutil.rmtree(folder_insulin, ignore_errors=True)
