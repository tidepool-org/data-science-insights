"""Offline checks for the PLN-1008 export script (no Spark, no Databricks).

pytest-free (run_all_tests.py convention): assertions run from __main__. Pins: the window
choice keeps, per person, the window with the most replayable days of the scarcer kind and
drops a person without enough of each (run on invented days in SQLite); the cohort view
carries every column the transition export's steps read; the window table and the day files
carry the alias and never the raw id; and the note and manifest values are swapped in only
while the outputs are written.

Run locally:
    /Users/mconn/miniconda3/envs/tidepool-data-science-simulator-dev/bin/python \
        loopeval_export/testing/test_export_nma_cohort.py
"""
import datetime as dt
import os
import re
import sqlite3
import sys
import tempfile

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.abspath(os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(PROJECT, "export"))

import export_loopeval_nma_cohort as nma            # noqa: E402
import export_loopeval_transition_cohort as transition  # noqa: E402


def _day(offset):
    return (dt.date(2024, 1, 1) + dt.timedelta(days=offset)).isoformat()


def _invented_days():
    """Three invented people. Columns: raw id, day offset, replayable, no announcement, announcement."""
    rows = []
    # Person A: a sparse early stretch, then a dense stretch 100 days later (the better window).
    for offset in (0, 10):
        rows.append(("A", offset, 1, 1, 0))
    for offset in (1, 2, 3):
        rows.append(("A", offset, 1, 0, 1))
    for offset in range(100, 107):
        rows.append(("A", offset, 1, 1, 0))
    for offset in range(107, 116):
        rows.append(("A", offset, 1, 0, 1))
    # Person B: many days without an announcement but too few with carb entries.
    for offset in range(0, 20):
        rows.append(("B", offset, 1, 1, 0))
    for offset in (20, 21):
        rows.append(("B", offset, 1, 0, 1))
    # Person C: enough days of each kind, but those without an announcement are not replayable.
    for offset in range(0, 8):
        rows.append(("C", offset, 0, 1, 0))
    for offset in range(8, 20):
        rows.append(("C", offset, 1, 0, 1))
    frame = pd.DataFrame(rows, columns=["raw_id", "offset", "is_replayable", "no_announcement", "announcement"])
    frame["day"] = frame["offset"].map(_day)
    frame["is_eligible"] = 1
    frame["passes_loop_version_gate"] = (frame["raw_id"] != "A").astype(int)
    frame["loop_version_int"] = 3002000
    frame["diagnosis_group"] = "type1"
    frame["cbg_count"] = 280
    return frame.drop(columns="offset")


def _run_window_choice(days):
    """The export's window choice on SQLite: Spark's DATE_ADD and LEAST are supplied, and STRING is
    spelled TEXT (SQLite reads an unknown type name as a number)."""
    connection = sqlite3.connect(":memory:")
    connection.create_function("DATE_ADD", 2, lambda day, count: (dt.date.fromisoformat(day) + dt.timedelta(days=count)).isoformat())
    connection.create_function("LEAST", 2, min)
    days.to_sql("lex_nma_days", connection, index=False)
    statement = nma.WINDOW_CHOICE_SELECT.replace("AS STRING)", "AS TEXT)")
    return pd.read_sql_query(statement, connection).set_index("_userId")


def test_window_choice_keeps_the_best_window_and_drops_people_without_enough_days():
    chosen = _run_window_choice(_invented_days())
    assert list(chosen.index) == ["A"], f"only person A has enough replayable days of each kind: {list(chosen.index)}"
    row = chosen.loc["A"]
    assert row.window_start == _day(100), "the dense stretch wins over the sparse early one"
    assert (row.no_announcement_days, row.announcement_days) == (7, 9)
    assert not bool(row.passes_loop_version_gate), "an eligible day that fails the version rule fails the window"
    assert row.pipeline_cbg_count == 280 * 16, "the CGM reference counts every day row inside the window"


def test_minimum_and_window_come_from_the_constants():
    assert f">= {nma.MINIMUM_DAYS_OF_EACH_KIND}" in nma.WINDOW_CHOICE_SELECT
    assert nma.WINDOW_CHOICE_SELECT.count(f"{nma.WINDOW_DAYS})") == 2
    assert nma.HALF_WINDOW_DAYS * 2 == nma.WINDOW_DAYS
    assert f"loop_decisions >= {nma.MINIMUM_DECISIONS_PER_DAY}" in nma.NMA_DAYS_SELECT
    assert f"settings_age_days <= {nma.LONGEST_SETTINGS_AGE_DAYS}" in nma.NMA_DAYS_SELECT
    assert f"d.{nma.NO_ANNOUNCEMENT_ARM}, FALSE) AS no_announcement" in nma.NMA_DAYS_SELECT
    assert f"d.{nma.ANNOUNCEMENT_ARM}, FALSE) AS announcement" in nma.NMA_DAYS_SELECT


def test_cohort_view_carries_every_column_the_transition_steps_read():
    read_by_transition = set(re.findall(r"\bc\.(\w+)", transition.WINDOWS_SQL + transition.BRAND_VIEWS_SQL + transition.COHORT_DAYS_SQL))
    carried = set(re.findall(r"AS (\w+)", nma.COHORT_VIEW_SQL)) | {"_userId", "diagnosis_group", "loop_version_int",
                                                                   "passes_loop_version_gate", "pipeline_cbg_count"}
    missing = read_by_transition - carried
    assert not missing, f"the cohort view lacks column(s) the transition export reads: {sorted(missing)}"
    assert "CREATE OR REPLACE TEMP VIEW lex_transition_cohort AS" in nma.COHORT_VIEW_SQL


def test_day_file_columns_are_all_selected():
    for column in nma.DAY_FILE_COLUMNS:
        if column == "day":
            continue
        assert f"d.{column}" in nma.DAY_FILE_SELECT, column
        assert re.search(rf"\b{column}\b", nma.NMA_DAYS_SELECT), f"{column} is not in the day view"


def test_window_table_and_day_files_carry_the_alias_only():
    chosen = pd.DataFrame({"_userId": ["rawid-one", "rawid-two"], "window_start": ["2024-01-01", "2024-03-01"],
                           "no_announcement_days": [6, 9], "announcement_days": [20, 30]})
    table = nma.window_table(chosen)
    assert set(table.user_alias) == {transition.user_alias("rawid-one"), transition.user_alias("rawid-two")}
    assert "_userId" not in table.columns
    by_alias = table.set_index("user_alias")
    assert by_alias.loc[transition.user_alias("rawid-one"), "window_end"] == "2024-02-25", "56 days, both ends counted"

    day_rows = pd.DataFrame({column: [0, 0, 0] for column in nma.DAY_FILE_COLUMNS})
    day_rows["day"] = ["2024-01-02", "2024-01-01", "2024-01-01"]
    day_rows["_userId"] = ["rawid-one", "rawid-one", "rawid-two"]
    with tempfile.TemporaryDirectory() as run_root:
        os.makedirs(os.path.join(run_root, transition.user_alias("rawid-one")))   # person two's export failed: no folder
        assert nma.write_day_files(day_rows, run_root) == 1
        written_path = os.path.join(run_root, transition.user_alias("rawid-one"), "nma_days.csv")
        written = pd.read_csv(written_path)
        assert list(written.columns) == nma.DAY_FILE_COLUMNS
        assert list(written.day) == ["2024-01-01", "2024-01-02"], "days in order"
        assert "rawid" not in open(written_path).read()
        assert not os.path.exists(os.path.join(run_root, transition.user_alias("rawid-two")))


def test_note_and_manifest_values_are_swapped_only_while_outputs_are_written():
    before = (transition.PROJECT_DIR, transition.COHORT_TABLE, transition.COHORT_VIEW_SQL)
    with nma.nma_provenance():
        note_path = os.path.join(transition.PROJECT_DIR, "docs", "export_hand_over.md")
        assert open(note_path, encoding="utf-8").read() == nma.BUNDLE_NOTE
        assert transition.COHORT_TABLE == nma.NMA_TABLE
        assert nma.WINDOW_CHOICE_SELECT in transition.COHORT_VIEW_SQL
    assert (transition.PROJECT_DIR, transition.COHORT_TABLE, transition.COHORT_VIEW_SQL) == before
    assert not os.path.exists(note_path)


def test_note_passes_the_bundle_identifier_scan():
    with tempfile.TemporaryDirectory() as folder:
        with open(os.path.join(folder, "README.md"), "w", encoding="utf-8") as note_file:
            note_file.write(nma.BUNDLE_NOTE)
        assert transition.scan_for_identifiers(folder) == []


if __name__ == "__main__":
    tests = [value for name, value in sorted(globals().items()) if name.startswith("test_") and callable(value)]
    for test in tests:
        test()
        print(f"passed: {test.__name__}")
    print(f"All {len(tests)} checks passed.")
