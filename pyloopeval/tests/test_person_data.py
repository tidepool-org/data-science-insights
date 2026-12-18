"""Tests of the person loader and of the invented person. Every value here is made up."""

import json
import os
import sys
import tempfile

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyloopeval import person_data
from pyloopeval import synthetic_person
from pyloopeval.records import (
    BASAL_RATE_COLUMNS,
    CARB_ENTRY_COLUMNS,
    CARB_RATIO_COLUMNS,
    DELIVERY_TYPE_BASAL,
    DELIVERY_TYPE_BOLUS,
    DOSE_COLUMNS,
    GLUCOSE_COLUMNS,
    INSULIN_SENSITIVITY_COLUMNS,
    STEP,
    TARGET_RANGE_COLUMNS,
)

# The type every time column must have.
UTC_TIME_COLUMN_TYPE = "datetime64[ns, UTC]"

# A small hand-written person folder, in LoopEval's file format, with the cases the loader
# must handle: unsorted samples, times with and without milliseconds, missing optional
# fields, and keys the loader ignores.
HAND_WRITTEN_GLUCOSE = [
    {"startDate": "2026-01-03T00:05:00.000Z", "quantity": 112.0},
    {"startDate": "2026-01-01T00:00:00Z", "quantity": 100.0, "receivedDate": "2026-02-01T00:00:00.000Z"},
    {"startDate": "2026-01-01T00:05:00.000Z", "quantity": 104.0},
]
HAND_WRITTEN_DOSES = [
    # A bolus with a programmed duration and no `automatic` flag.
    {"deliveryType": "bolus", "startDate": "2026-01-01T08:00:00.000Z", "endDate": "2026-01-01T08:02:00.000Z",
     "volume": 2.5, "insulinType": "rapidActingAdult"},
    # A manual bolus.
    {"deliveryType": "bolus", "startDate": "2026-01-01T12:00:00.000Z", "endDate": "2026-01-01T12:00:00.000Z",
     "volume": 4.0, "insulinType": "rapidActingAdult", "automatic": False},
    # A basal segment the file marks as not automatic.
    {"deliveryType": "basal", "startDate": "2026-01-01T00:00:00.000Z", "endDate": "2026-01-01T00:30:00.000Z",
     "volume": 0.4, "tempRate": 0.8, "basalType": "temp", "insulinType": "rapidActingAdult", "automatic": False},
]
HAND_WRITTEN_CARBS = [
    # No absorption time and no entry date.
    {"startDate": "2026-01-01T12:00:00.000Z", "grams": 45.0},
    # An absorption time of two hours, logged ten minutes before eating.
    {"startDate": "2026-01-01T08:00:00.000Z", "entryDate": "2026-01-01T07:50:00.000Z",
     "dosingVisibleDate": "2026-01-01T07:50:10.000Z", "grams": 30.0, "absorptionTime": 7200.0},
]
HAND_WRITTEN_THERAPY = {
    "basal": [{"startDate": "2026-01-01T00:00:00.000Z", "endDate": "2026-01-04T00:00:00.000Z", "value": 0.8}],
    "sensitivity": [{"startDate": "2026-01-01T00:00:00.000Z", "endDate": "2026-01-04T00:00:00.000Z", "value": 50.0}],
    "carbRatio": [{"startDate": "2026-01-01T00:00:00.000Z", "endDate": "2026-01-04T00:00:00.000Z", "value": 10.0}],
    "target": [{"startDate": "2026-01-01T00:00:00.000Z", "endDate": "2026-01-04T00:00:00.000Z",
                "lowerBound": 100.0, "upperBound": 110.0}],
    "rawBasal": [{"startDate": "2026-01-01T00:00:00.000Z", "endDate": "2026-01-04T00:00:00.000Z", "value": 9.9}],
    "overrideWindows": [{"start": "2026-01-02T00:00:00.000Z", "end": "2026-01-02T01:00:00.000Z", "factor": 0.5}],
    "maxBolusTimeline": [{"startDate": "2026-01-01T00:00:00.000Z", "endDate": "2026-01-04T00:00:00.000Z", "value": 1.0}],
    "suspendThreshold": 70.0,
    "maxBolus": 10.0,
    "maxBasalRate": 4.0,
    "insulinType": "rapidActingAdult",
}


def write_hand_written_person_folder(folder, manifest):
    """Write the hand-written person as files; `manifest` is a dict, or None for no manifest."""
    os.makedirs(folder, exist_ok=True)
    contents_by_file_name = {
        "glucose.json": HAND_WRITTEN_GLUCOSE,
        "doses.json": HAND_WRITTEN_DOSES,
        "carbs.json": HAND_WRITTEN_CARBS,
        "therapy.json": HAND_WRITTEN_THERAPY,
    }
    if manifest is not None:
        contents_by_file_name["_export_manifest.json"] = manifest
    for file_name, content in contents_by_file_name.items():
        with open(os.path.join(folder, file_name), "w", encoding="utf-8") as file_handle:
            json.dump(content, file_handle)


def utc_time(text):
    return pd.Timestamp(text, tz="UTC")


def all_tables_of(person):
    """Every table of a person, with the column list it must have."""
    return [
        ("glucose", person.glucose, GLUCOSE_COLUMNS),
        ("doses", person.doses, DOSE_COLUMNS),
        ("carb_entries", person.carb_entries, CARB_ENTRY_COLUMNS),
        ("basal_rate", person.settings.basal_rate, BASAL_RATE_COLUMNS),
        ("insulin_sensitivity", person.settings.insulin_sensitivity, INSULIN_SENSITIVITY_COLUMNS),
        ("carb_ratio", person.settings.carb_ratio, CARB_RATIO_COLUMNS),
        ("target_range", person.settings.target_range, TARGET_RANGE_COLUMNS),
    ]


def assert_columns_and_times_are_right(person):
    """Column names equal the constants of records.py, and every time is UTC."""
    for table_name, table, expected_columns in all_tables_of(person):
        assert list(table.columns) == expected_columns, table_name
        for column in expected_columns:
            if column.endswith("time"):
                assert str(table[column].dtype) == UTC_TIME_COLUMN_TYPE, table_name + "." + column
    for window_time in [person.window_start, person.window_end]:
        assert isinstance(window_time, pd.Timestamp)
        assert window_time.tzinfo is not None
        assert window_time.utcoffset() == pd.Timedelta(0)


# ---------------------------------------------------------------------------
# The invented person
# ---------------------------------------------------------------------------

def test_synthetic_person_has_the_contract_columns_and_utc_times():
    person = synthetic_person.make_synthetic_person()
    assert_columns_and_times_are_right(person)


def test_synthetic_person_is_plausible():
    number_of_days = 3
    person = synthetic_person.make_synthetic_person(number_of_days=number_of_days, random_seed=0)

    # CGM every five minutes from 2026-01-01 UTC, inside the range a sensor reports.
    assert len(person.glucose) == number_of_days * 288
    assert person.glucose["time"].iloc[0] == utc_time("2026-01-01T00:00:00")
    assert (person.glucose["time"].diff().dropna() == STEP).all()
    assert person.glucose["glucose_mgdl"].between(40, 400).all()
    assert person.glucose["glucose_mgdl"].std() > 5

    # Basal segments, manual boluses, and automatic boluses are all present.
    is_basal = person.doses["delivery_type"] == DELIVERY_TYPE_BASAL
    is_bolus = person.doses["delivery_type"] == DELIVERY_TYPE_BOLUS
    assert is_basal.sum() == number_of_days * 24
    assert (is_bolus & ~person.doses["is_automatic"]).sum() == len(person.carb_entries)
    assert (is_bolus & person.doses["is_automatic"]).sum() > 0
    assert person.doses.loc[is_basal, "is_automatic"].all()
    assert (person.doses.loc[is_bolus, "start_time"] == person.doses.loc[is_bolus, "end_time"]).all()
    assert (person.doses.loc[is_basal, "end_time"] > person.doses.loc[is_basal, "start_time"]).all()
    assert person.doses["start_time"].is_monotonic_increasing

    # The settings cover the whole record, and the window leaves a warm-up day.
    assert person.settings.basal_rate["start_time"].iloc[0] <= person.glucose["time"].iloc[0]
    assert person.settings.basal_rate["end_time"].iloc[-1] >= person.glucose["time"].iloc[-1]
    assert person.settings.insulin_type == "novolog"
    assert person.window_start == utc_time("2026-01-02T00:00:00")
    assert person.window_end == person.glucose["time"].iloc[-1]


def test_synthetic_person_repeats_for_one_seed_and_differs_for_another():
    first = synthetic_person.make_synthetic_person(random_seed=1)
    again = synthetic_person.make_synthetic_person(random_seed=1)
    other = synthetic_person.make_synthetic_person(random_seed=2)
    pd.testing.assert_frame_equal(first.glucose, again.glucose)
    pd.testing.assert_frame_equal(first.doses, again.doses)
    assert not first.glucose["glucose_mgdl"].equals(other.glucose["glucose_mgdl"])


# ---------------------------------------------------------------------------
# Round trip: invented person -> files -> load_person
# ---------------------------------------------------------------------------

def test_round_trip_gives_equal_tables():
    person = synthetic_person.make_synthetic_person(number_of_days=3, random_seed=0)
    with tempfile.TemporaryDirectory() as temporary_folder:
        person_folder = os.path.join(temporary_folder, person.alias)
        synthetic_person.write_synthetic_person_folder(person, person_folder)
        assert sorted(os.listdir(person_folder)) == ["carbs.json", "doses.json", "glucose.json", "therapy.json"]
        loaded = person_data.load_person(person_folder)

    assert_columns_and_times_are_right(loaded)
    original_tables = all_tables_of(person)
    loaded_tables = all_tables_of(loaded)
    for (table_name, original_table, _), (_, loaded_table, _) in zip(original_tables, loaded_tables):
        pd.testing.assert_frame_equal(original_table, loaded_table, obj=table_name)

    assert loaded.alias == person.alias
    assert loaded.settings.suspend_threshold_mgdl == person.settings.suspend_threshold_mgdl
    assert loaded.settings.maximum_bolus_units == person.settings.maximum_bolus_units
    assert loaded.settings.maximum_basal_rate_units_per_hour == person.settings.maximum_basal_rate_units_per_hour
    assert loaded.settings.insulin_type == person.settings.insulin_type
    assert loaded.window_start == person.window_start
    assert loaded.window_end == person.window_end


# ---------------------------------------------------------------------------
# Reading LoopEval's file format, from a hand-written folder
# ---------------------------------------------------------------------------

def test_load_person_reads_the_core_fields_of_a_hand_written_folder():
    with tempfile.TemporaryDirectory() as temporary_folder:
        person_folder = os.path.join(temporary_folder, "u00000000000000aa")
        write_hand_written_person_folder(person_folder, manifest=None)
        person = person_data.load_person(person_folder)

    assert_columns_and_times_are_right(person)
    assert person.alias == "u00000000000000aa"

    # Glucose is sorted by time, and a time without milliseconds is read.
    assert list(person.glucose["glucose_mgdl"]) == [100.0, 104.0, 112.0]
    assert person.glucose["time"].iloc[0] == utc_time("2026-01-01T00:00:00")

    # Doses are sorted by start time: the basal segment, then the two boluses.
    assert list(person.doses["delivery_type"]) == [DELIVERY_TYPE_BASAL, DELIVERY_TYPE_BOLUS, DELIVERY_TYPE_BOLUS]
    assert list(person.doses["units"]) == [0.4, 2.5, 4.0]
    # A basal segment keeps its period and is always automatic.
    assert person.doses["end_time"].iloc[0] == utc_time("2026-01-01T00:30:00")
    assert bool(person.doses["is_automatic"].iloc[0]) is True
    # A bolus is one instant, and a missing `automatic` reads as automatic.
    assert person.doses["end_time"].iloc[1] == person.doses["start_time"].iloc[1]
    assert bool(person.doses["is_automatic"].iloc[1]) is True
    assert bool(person.doses["is_automatic"].iloc[2]) is False

    # Carb entries are sorted by the time eaten; absorption is in hours.
    assert list(person.carb_entries["grams"]) == [30.0, 45.0]
    assert list(person.carb_entries["absorption_hours"]) == [2.0, person_data.DEFAULT_ABSORPTION_HOURS]
    assert person_data.DEFAULT_ABSORPTION_HOURS == 3.0
    # The time the controller first sees the entry is the dosingVisibleDate, not the entryDate.
    assert person.carb_entries["entered_time"].iloc[0] == utc_time("2026-01-01T07:50:10")
    assert person.carb_entries["entered_time"].iloc[1] == person.carb_entries["eaten_time"].iloc[1]

    # Settings: the schedules as written (not the raw copies), the scalar limits, the insulin.
    assert list(person.settings.basal_rate["units_per_hour"]) == [0.8]
    assert list(person.settings.insulin_sensitivity["mgdl_per_unit"]) == [50.0]
    assert list(person.settings.carb_ratio["grams_per_unit"]) == [10.0]
    assert list(person.settings.target_range["lower_mgdl"]) == [100.0]
    assert list(person.settings.target_range["upper_mgdl"]) == [110.0]
    assert person.settings.basal_rate["end_time"].iloc[0] == utc_time("2026-01-04T00:00:00")
    assert person.settings.suspend_threshold_mgdl == 70.0
    assert person.settings.maximum_bolus_units == 10.0
    assert person.settings.maximum_basal_rate_units_per_hour == 4.0
    assert person.settings.insulin_type == "novolog"


def test_window_without_a_manifest_is_the_glucose_span_less_a_warm_up_day():
    with tempfile.TemporaryDirectory() as temporary_folder:
        person_folder = os.path.join(temporary_folder, "u00000000000000aa")
        write_hand_written_person_folder(person_folder, manifest=None)
        person = person_data.load_person(person_folder)
    assert person.window_start == utc_time("2026-01-02T00:00:00")
    assert person.window_end == utc_time("2026-01-03T00:05:00")


def test_window_from_the_analysis_periods_of_the_manifest():
    manifest = {
        "user_alias": "u00000000000000bb",
        "window": {"start": "2026-01-01", "end": "2026-02-03"},
        "segment_dates": {"seg1_start": "2026-01-03", "seg1_end": "2026-01-16",
                          "seg2_start": "2026-01-18", "seg2_end": "2026-01-31"},
    }
    with tempfile.TemporaryDirectory() as temporary_folder:
        person_folder = os.path.join(temporary_folder, "some_folder_name")
        write_hand_written_person_folder(person_folder, manifest=manifest)
        person = person_data.load_person(person_folder)
    # First day of the first period to the end of the last day of the second period.
    assert person.window_start == utc_time("2026-01-03T00:00:00")
    assert person.window_end == utc_time("2026-02-01T00:00:00")
    assert person.alias == "u00000000000000bb"
    assert_columns_and_times_are_right(person)


def test_window_from_the_export_window_of_the_manifest():
    manifest = {"window": {"start": "2026-01-01", "end": "2026-02-03"}}
    with tempfile.TemporaryDirectory() as temporary_folder:
        person_folder = os.path.join(temporary_folder, "u00000000000000cc")
        write_hand_written_person_folder(person_folder, manifest=manifest)
        person = person_data.load_person(person_folder)
    # One warm-up day after the export window's start, to its end.
    assert person.window_start == utc_time("2026-01-02T00:00:00")
    assert person.window_end == utc_time("2026-02-03T00:00:00")
    assert person.alias == "u00000000000000cc"


def test_load_person_reads_empty_dose_and_carb_files():
    with tempfile.TemporaryDirectory() as temporary_folder:
        person_folder = os.path.join(temporary_folder, "u00000000000000dd")
        write_hand_written_person_folder(person_folder, manifest=None)
        for file_name in ["doses.json", "carbs.json"]:
            with open(os.path.join(person_folder, file_name), "w", encoding="utf-8") as file_handle:
                json.dump([], file_handle)
        person = person_data.load_person(person_folder)
    assert len(person.doses) == 0
    assert len(person.carb_entries) == 0
    assert_columns_and_times_are_right(person)


def test_load_person_rejects_an_unknown_insulin_type():
    with tempfile.TemporaryDirectory() as temporary_folder:
        person_folder = os.path.join(temporary_folder, "u00000000000000ee")
        write_hand_written_person_folder(person_folder, manifest=None)
        therapy = dict(HAND_WRITTEN_THERAPY)
        therapy["insulinType"] = "not_an_insulin"
        with open(os.path.join(person_folder, "therapy.json"), "w", encoding="utf-8") as file_handle:
            json.dump(therapy, file_handle)
        raised = False
        try:
            person_data.load_person(person_folder)
        except ValueError:
            raised = True
    assert raised


# ---------------------------------------------------------------------------
# Listing the person folders of a bundle
# ---------------------------------------------------------------------------

def test_list_person_folders_returns_only_person_folders_sorted():
    with tempfile.TemporaryDirectory() as bundle_folder:
        # Two person folders, made out of order.
        os.makedirs(os.path.join(bundle_folder, "uffffffffffffffff"))
        os.makedirs(os.path.join(bundle_folder, "u0123456789abcdef"))
        # Names that are not person folders: wrong length, capital letters, wrong first letter.
        os.makedirs(os.path.join(bundle_folder, "u0123"))
        os.makedirs(os.path.join(bundle_folder, "uABCDEF9876543210"))
        os.makedirs(os.path.join(bundle_folder, "x0123456789abcdef"))
        os.makedirs(os.path.join(bundle_folder, "figures"))
        # Files, one of them with the shape of an alias.
        for file_name in ["run_manifest.json", "cohort_windows.csv", "uaaaaaaaaaaaaaaaa"]:
            with open(os.path.join(bundle_folder, file_name), "w", encoding="utf-8") as file_handle:
                file_handle.write("")

        person_folders = person_data.list_person_folders(bundle_folder)

        assert person_folders == [
            os.path.join(bundle_folder, "u0123456789abcdef"),
            os.path.join(bundle_folder, "uffffffffffffffff"),
        ]


if __name__ == "__main__":
    tests = [
        test_synthetic_person_has_the_contract_columns_and_utc_times,
        test_synthetic_person_is_plausible,
        test_synthetic_person_repeats_for_one_seed_and_differs_for_another,
        test_round_trip_gives_equal_tables,
        test_load_person_reads_the_core_fields_of_a_hand_written_folder,
        test_window_without_a_manifest_is_the_glucose_span_less_a_warm_up_day,
        test_window_from_the_analysis_periods_of_the_manifest,
        test_window_from_the_export_window_of_the_manifest,
        test_load_person_reads_empty_dose_and_carb_files,
        test_load_person_rejects_an_unknown_insulin_type,
        test_list_person_folders_returns_only_person_folders_sorted,
    ]
    for test in tests:
        test()
        print("passed: " + test.__name__)
