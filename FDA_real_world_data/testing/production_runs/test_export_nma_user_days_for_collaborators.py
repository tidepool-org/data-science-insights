"""
Unit test for production_runs/export_nma_user_days_for_collaborators.py (no Spark).

An invented snapshot of four persons is exported, and the tests check which rows
are kept; that no alias and no date reaches the file; that the order of a
person's days and the gaps between them survive as study_day; that age is given
once, at the first day, and capped; that sex has three categories; that a second
export given the first one's crosswalk keeps each person's id and day zero; that
no existing file is overwritten; and that a left-out column which is not
constant stops the export.
"""

import json
import os
import sys
import tempfile
import zipfile

import pandas as pd

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _here = ("/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/"
             "FDA_real_world_data/testing/production_runs")
sys.path.insert(0, os.path.join(_here, "..", "..", "production_runs"))
sys.path.insert(0, os.path.join(_here, ".."))

import export_nma_user_days_for_collaborators as export  # noqa: E402
from offline_test_helpers import raises, run_tests  # noqa: E402

ALIAS_KEPT_ADULT = "u00000000000000aa"
ALIAS_KEPT_CHILD = "u00000000000000bb"
ALIAS_OTHER_DIAGNOSIS = "u00000000000000cc"
ALIAS_OUTSIDE_COHORT = "u00000000000000dd"


def _day_row(alias, day, *, age, gender, carb_entries=1, manual_boluses=2, in_cohort=True, primary=True, insulin=30.0):
    """One invented row of the snapshot, with every column the real one has."""
    row = {column: 0 for column in export.WITHHELD_COLUMNS}
    row.update({
        "_userId": alias, "local_day": day, "age_years": age, "gender": gender,
        "loop_version": "3.2.0+57", "diagnosis_group": "type1" if primary else "type2", "basal_source": "healthkit",
        "carb_entry_count": carb_entries, "carb_grams_total": 30.0 * carb_entries, "bolus_entry_count": manual_boluses,
        "automatic_bolus_count": 4, "delivery_strategy": "autobolus_on",
        "in_ce0_be0": carb_entries == 0 and manual_boluses == 0, "in_ce0_be_le1": carb_entries == 0 and manual_boluses <= 1,
        "in_ce0_be_inf": carb_entries == 0, "in_ce_gt0": carb_entries > 0, "in_ce_ge3_be_ge3": carb_entries >= 3 and manual_boluses >= 3,
        "cbg_count": 280, "tir": 71.0714285714286, "tbr": 1.5, "tbr_very_low": 0.25, "tar": 27.4285714285714,
        "tar_very_high": 3.0, "mean_glucose": 151.123456789012, "cv": 31.5, "hypo_events": 0.0,
        "basal_units": insulin / 2, "bolus_units": insulin / 2, "tdd_units": insulin,
        "is_pediatric": age < 18,
        "ce_eq_0": carb_entries == 0, "be_eq_0": manual_boluses == 0, "be_le_1": manual_boluses <= 1, "in_strategy_contrast": True,
        "passes_loop_version_gate": True, "day_eligible": True, "user_eligible": True, "passes_age_gate": True,
        "in_analysis_cohort": in_cohort, "is_primary_diagnosis": primary,
    })
    return row


def _invented_snapshot(folder, spoil=None):
    """Write the invented snapshot and return its path. `spoil` changes the frame before it is written."""
    rows = [
        _day_row(ALIAS_KEPT_ADULT, "2023-03-10", age=93.4, gender="other", carb_entries=0, manual_boluses=0, insulin=20.0),
        _day_row(ALIAS_KEPT_ADULT, "2023-03-11", age=93.4, gender="other", insulin=30.0),
        _day_row(ALIAS_KEPT_ADULT, "2023-03-15", age=93.5, gender="other", insulin=40.0),
        _day_row(ALIAS_KEPT_ADULT, "2023-03-02", age=93.4, gender="other", in_cohort=False),
        _day_row(ALIAS_KEPT_CHILD, "2024-01-05", age=17.9, gender="Female", insulin=10.0),
        _day_row(ALIAS_KEPT_CHILD, "2024-01-06", age=18.0, gender="Female", insulin=14.0),
        _day_row(ALIAS_OTHER_DIAGNOSIS, "2023-05-01", age=40.0, gender="male", primary=False),
        _day_row(ALIAS_OUTSIDE_COHORT, "2023-06-01", age=40.0, gender="male", in_cohort=False),
    ]
    frame = pd.DataFrame(rows)
    in_file = frame["in_analysis_cohort"] & frame["is_primary_diagnosis"]
    frame["n_eligible_days_for_tdd"] = frame["_userId"].map(frame[in_file].groupby("_userId").size()).fillna(0).astype(int)
    frame["mean_tdd_user"] = frame["_userId"].map(frame[in_file].groupby("_userId")["tdd_units"].mean())
    frame["median_tdd_user"] = frame["_userId"].map(frame[in_file].groupby("_userId")["tdd_units"].median())
    frame["tdd_ratio"] = frame["tdd_units"] / frame["mean_tdd_user"]
    if spoil:
        spoil(frame)
    path = os.path.join(folder, "nma_user_day_analysis_ready.csv.gz")
    frame.to_csv(path, index=False)
    return path


def _export(folder, **options):
    out_folder = os.path.join(folder, options.pop("out", "out"))
    export.run(_invented_snapshot(folder), out_folder, date_label="2026-01-01", **options)
    transfer = os.path.join(out_folder, export.TRANSFER_FOLDER)
    written = pd.read_csv(os.path.join(transfer, "nma_user_days_deidentified_2026-01-01.zip"))
    crosswalk = pd.read_csv(os.path.join(out_folder, export.TIDEPOOL_ONLY_FOLDER, export.CROSSWALK_FILE))
    return out_folder, written, crosswalk


def test_only_the_analysis_population_with_the_primary_diagnosis_is_kept():
    with tempfile.TemporaryDirectory() as folder:
        _, written, crosswalk = _export(folder)
        assert len(written) == 5 and written["user_id"].nunique() == 2
        assert set(crosswalk["_userId"]) == {ALIAS_KEPT_ADULT, ALIAS_KEPT_CHILD}
        assert tuple(written.columns) == export.OUTPUT_COLUMNS


def test_no_alias_and_no_date_is_in_any_transferred_file():
    with tempfile.TemporaryDirectory() as folder:
        out_folder, _, _ = _export(folder)
        transfer = os.path.join(out_folder, export.TRANSFER_FOLDER)
        assert sorted(os.listdir(transfer)) == ["README.md", "manifest.json", "nma_user_days_deidentified_2026-01-01.zip"]
        for name in os.listdir(transfer):
            if name.endswith(".zip"):       # one CSV inside, named as the zip, with the fixed member time
                with zipfile.ZipFile(os.path.join(transfer, name)) as archive:
                    assert archive.namelist() == [name[:-len(".zip")] + ".csv"]
                    assert archive.infolist()[0].date_time == export.ZIP_MEMBER_TIME
                    text = archive.read(archive.namelist()[0]).decode("utf-8")
            else:
                with open(os.path.join(transfer, name)) as handle:
                    text = handle.read()
            assert not export.ALIAS_PATTERN.search(text), name
            assert "2023-" not in text and "2024-" not in text, name
        with open(os.path.join(transfer, "manifest.json")) as handle:
            assert json.load(handle)["rows"] == 5


def test_study_day_keeps_order_and_gaps_and_starts_at_the_first_kept_day():
    with tempfile.TemporaryDirectory() as folder:
        _, written, crosswalk = _export(folder)
        adult = crosswalk.set_index("_userId").loc[ALIAS_KEPT_ADULT]
        assert adult["day_zero"] == "2023-03-10"            # the earlier day outside the cohort does not count
        days = written[written["user_id"] == adult["user_id"]].set_index("study_day")
        assert list(days.index) == [0, 1, 5]
        assert list(days["tdd_units"]) == [20.0, 30.0, 40.0] and days.loc[0, "in_ce0_be0"]


def test_age_is_given_once_at_the_first_day_and_capped_and_sex_has_three_categories():
    with tempfile.TemporaryDirectory() as folder:
        _, written, crosswalk = _export(folder)
        ids = crosswalk.set_index("_userId")["user_id"]
        adult = written[written["user_id"] == ids[ALIAS_KEPT_ADULT]]
        child = written[written["user_id"] == ids[ALIAS_KEPT_CHILD]]
        assert set(adult["age_years_at_first_day"]) == {export.AGE_TOP_CODE} and set(adult["sex"]) == {"other_or_unknown"}
        assert set(child["age_years_at_first_day"]) == {17.9} and set(child["sex"]) == {"female"}
        assert list(child.sort_values("study_day")["is_pediatric"]) == [True, False]


def test_a_second_export_with_the_first_crosswalk_keeps_ids_and_day_zeros():
    with tempfile.TemporaryDirectory() as folder:
        first_folder, first, first_crosswalk = _export(folder)
        earlier = os.path.join(first_folder, export.TIDEPOOL_ONLY_FOLDER, export.CROSSWALK_FILE)
        _, second, second_crosswalk = _export(folder, out="second", earlier_crosswalk_path=earlier)
        assert first_crosswalk.sort_values("_userId").reset_index(drop=True).equals(second_crosswalk.sort_values("_userId").reset_index(drop=True))
        assert first.equals(second)


def test_an_existing_file_is_never_overwritten():
    with tempfile.TemporaryDirectory() as folder:
        _export(folder)
        raises(AssertionError, "never overwrites", lambda: _export(folder))


def test_a_left_out_column_that_is_not_constant_stops_the_export():
    def one_day_fails_coverage(frame):
        frame.loc[frame["_userId"] == ALIAS_KEPT_CHILD, "day_eligible"] = False

    with tempfile.TemporaryDirectory() as folder:
        path = _invented_snapshot(folder, spoil=one_day_fails_coverage)
        raises(AssertionError, "day_eligible is left out", lambda: export.run(path, os.path.join(folder, "out"), date_label="2026-01-01"))
        assert not os.path.exists(os.path.join(folder, "out", export.TRANSFER_FOLDER))


if __name__ == "__main__":
    run_tests([
        test_only_the_analysis_population_with_the_primary_diagnosis_is_kept,
        test_no_alias_and_no_date_is_in_any_transferred_file,
        test_study_day_keeps_order_and_gaps_and_starts_at_the_first_kept_day,
        test_age_is_given_once_at_the_first_day_and_capped_and_sex_has_three_categories,
        test_a_second_export_with_the_first_crosswalk_keeps_ids_and_day_zeros,
        test_an_existing_file_is_never_overwritten,
        test_a_left_out_column_that_is_not_constant_stops_the_export,
    ], "export_nma_user_days_for_collaborators")
