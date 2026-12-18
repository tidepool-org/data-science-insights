"""Read one person's LoopEval input folder into the records of records.py.

A person folder of a LoopEval export holds four JSON files and, when the export wrote one,
a manifest. This module reads only the core of each file.

What is read
    glucose.json   startDate, quantity
    doses.json     deliveryType, startDate, endDate, volume, automatic
    carbs.json     startDate, dosingVisibleDate (else entryDate), grams, absorptionTime
    therapy.json   basal, sensitivity, carbRatio, target, suspendThreshold, maxBolus,
                   maxBasalRate, insulinType
    _export_manifest.json (optional)   user_alias, segment_dates, window

What is ignored, on purpose, to keep the replay small
    glucose.json   receivedDate (when Loop first held a late sample). Every sample is treated
                   as seen at its own time.
    doses.json     receivedDate, basalType, tempRate, and the insulinType of each dose (the
                   person's one insulin type comes from therapy.json). The endDate of a bolus
                   is ignored too: a bolus is one instant here, not its programmed duration.
                   The `automatic` flag of a basal segment is ignored: every basal segment is
                   marked automatic.
    carbs.json     foodType, revisionKey.
    therapy.json   overrideWindows (preset and override periods), the raw* copies of the four
                   schedules (rawBasal, rawSensitivity, rawCarbRatio, rawTarget),
                   scheduleShifts, the insulin-type changes, the three limit timelines
                   (maxBolusTimeline, maxBasalRateTimeline, suspendThresholdTimeline: the
                   scalar limits, each the last value in the window, are used throughout),
                   utcOffsetTimeline, profileEditTimes, and every other key.
    the other files of the folder   carb_revisions.json (edited carb entries: only the final
                   version in carbs.json is used), decision_times.csv, disruptions.csv,
                   stale_cgm.csv, cgm_quality.csv, dose_doubt.csv, low_response_trigger.json.

The schedules of therapy.json are read as written. They already have the person's overrides
applied, so a preset period shows up as a change in a schedule and not as a separate event.

The period to simulate (window_start, window_end)
    1. The manifest gives the two analysis periods (segment_dates): from the first day of the
       first period to the end of the last day of the second period.
    2. Otherwise the manifest gives the export window (window): from one warm-up day after
       its start to its end.
    3. Otherwise: from one warm-up day after the first glucose sample to the last glucose
       sample.
"""

import json
import os
import re

import pandas as pd

from pyloopeval.records import (
    BASAL_RATE_COLUMNS,
    CARB_ENTRY_COLUMNS,
    CARB_RATIO_COLUMNS,
    DELIVERY_TYPE_BASAL,
    DELIVERY_TYPE_BOLUS,
    DOSE_COLUMNS,
    GLUCOSE_COLUMNS,
    INSULIN_SENSITIVITY_COLUMNS,
    TARGET_RANGE_COLUMNS,
    PersonData,
    TherapySettings,
)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# The files of a person folder.
GLUCOSE_FILE_NAME = "glucose.json"
DOSES_FILE_NAME = "doses.json"
CARBS_FILE_NAME = "carbs.json"
THERAPY_FILE_NAME = "therapy.json"
MANIFEST_FILE_NAME = "_export_manifest.json"

# A person folder is named by the person's alias: "u" and 16 hexadecimal characters.
PERSON_FOLDER_NAME_PATTERN = re.compile(r"u[0-9a-f]{16}")

# The absorption time given to a carb entry that carries none.
DEFAULT_ABSORPTION_HOURS = 3.0
SECONDS_PER_HOUR = 3600.0

# The replay needs insulin and carb history before its first step, so when the window comes
# from the start of the record it begins this long after that start.
WARM_UP_PERIOD = pd.Timedelta(days=1)
ONE_DAY = pd.Timedelta(days=1)

# Every time column has this type: timezone-aware, UTC.
TIME_COLUMN_TYPE = "datetime64[ns, UTC]"

# LoopEval names an insulin by its action-curve preset; LoopAlgorithm names it by a brand.
# All rapid-acting brands share one curve, so "novolog" stands for the adult rapid curve.
# LoopAlgorithm's brand list has no child curve, so the child preset is replayed on the
# adult rapid curve.
LOOP_ALGORITHM_INSULIN_NAME_BY_LOOPEVAL_PRESET = {
    "rapidActingAdult": "novolog",
    "rapidActingChild": "novolog",
    "fiasp": "fiasp",
    "lyumjev": "lyumjev",
    "afrezza": "afrezza",
}


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def read_json_file(file_path):
    """Read one JSON file and return its content."""
    with open(file_path, encoding="utf-8") as file_handle:
        return json.load(file_handle)


def parse_times(time_texts):
    """Turn a list of ISO 8601 texts into a timezone-aware UTC time column."""
    if len(time_texts) == 0:
        return pd.Series([], dtype=TIME_COLUMN_TYPE)
    times = pd.to_datetime(pd.Series(time_texts), utc=True, format="ISO8601")
    return times.astype(TIME_COLUMN_TYPE)


def parse_day_start(day_text):
    """Turn a date text such as "2026-01-01" into the first instant of that day, UTC."""
    day = pd.Timestamp(day_text)
    if day.tzinfo is None:
        return day.tz_localize("UTC")
    return day.tz_convert("UTC")


def sort_by_time(table, time_column):
    """Sort a table by one time column, keeping the file's order among equal times."""
    sorted_table = table.sort_values(time_column, kind="stable")
    return sorted_table.reset_index(drop=True)


# ---------------------------------------------------------------------------
# One table from one file
# ---------------------------------------------------------------------------

def build_glucose_table(glucose_entries):
    """Turn the entries of glucose.json into the glucose table."""
    time_texts = []
    glucose_values = []
    for entry in glucose_entries:
        time_texts.append(entry["startDate"])
        glucose_values.append(float(entry["quantity"]))

    glucose = pd.DataFrame({
        "time": parse_times(time_texts),
        "glucose_mgdl": pd.Series(glucose_values, dtype="float64"),
    })
    return sort_by_time(glucose[GLUCOSE_COLUMNS], "time")


def build_dose_table(dose_entries):
    """Turn the entries of doses.json into the dose table.

    A bolus becomes one instant (end_time equal to start_time). A basal segment keeps its
    period, and its `volume` is the insulin it delivered.
    """
    delivery_types = []
    start_time_texts = []
    end_time_texts = []
    units = []
    automatic_flags = []
    for entry in dose_entries:
        delivery_type = entry["deliveryType"]
        if delivery_type == DELIVERY_TYPE_BOLUS:
            end_time_text = entry["startDate"]
            # LoopEval reads a missing `automatic` as true.
            is_automatic = bool(entry.get("automatic", True))
        elif delivery_type == DELIVERY_TYPE_BASAL:
            end_time_text = entry["endDate"]
            is_automatic = True
        else:
            raise ValueError("Unknown deliveryType in doses.json: " + str(delivery_type))
        delivery_types.append(delivery_type)
        start_time_texts.append(entry["startDate"])
        end_time_texts.append(end_time_text)
        units.append(float(entry["volume"]))
        automatic_flags.append(is_automatic)

    doses = pd.DataFrame({
        "delivery_type": pd.Series(delivery_types, dtype="object"),
        "start_time": parse_times(start_time_texts),
        "end_time": parse_times(end_time_texts),
        "units": pd.Series(units, dtype="float64"),
        "is_automatic": pd.Series(automatic_flags, dtype="bool"),
    })
    return sort_by_time(doses[DOSE_COLUMNS], "start_time")


def build_carb_entry_table(carb_entries):
    """Turn the entries of carbs.json into the carb entry table.

    The file gives the absorption time in seconds; the table holds hours. An entry with no
    absorption time gets DEFAULT_ABSORPTION_HOURS.

    The time a controller first sees an entry is the file's dosingVisibleDate. LoopEval's
    export sets it to the time the entry was logged, moved to just after the bolus the
    person gave with the entry when there is one. A person who logs a meal in Loop gives
    the meal bolus in the same action, so the controller never sees the carbs without the
    bolus. Without this rule the replayed controller doses for the meal first and the
    person's full bolus then lands on top. An entry with no dosingVisibleDate uses its
    entryDate, and one with neither is taken as logged when it was eaten.
    """
    eaten_time_texts = []
    entered_time_texts = []
    grams = []
    absorption_hours = []
    for entry in carb_entries:
        eaten_time_texts.append(entry["startDate"])
        entered_time_text = entry.get("dosingVisibleDate")
        if entered_time_text is None:
            entered_time_text = entry.get("entryDate", entry["startDate"])
        entered_time_texts.append(entered_time_text)
        grams.append(float(entry["grams"]))
        absorption_seconds = entry.get("absorptionTime")
        if absorption_seconds is None:
            absorption_hours.append(DEFAULT_ABSORPTION_HOURS)
        else:
            absorption_hours.append(float(absorption_seconds) / SECONDS_PER_HOUR)

    carbs = pd.DataFrame({
        "eaten_time": parse_times(eaten_time_texts),
        "entered_time": parse_times(entered_time_texts),
        "grams": pd.Series(grams, dtype="float64"),
        "absorption_hours": pd.Series(absorption_hours, dtype="float64"),
    })
    return sort_by_time(carbs[CARB_ENTRY_COLUMNS], "eaten_time")


def build_single_value_timeline(schedule_entries, columns):
    """Turn one schedule of therapy.json (startDate, endDate, value) into a timeline.

    `columns` is the timeline's column list from records.py; its third name is the value.
    """
    value_column = columns[2]
    start_time_texts = []
    end_time_texts = []
    values = []
    for entry in schedule_entries:
        start_time_texts.append(entry["startDate"])
        end_time_texts.append(entry["endDate"])
        values.append(float(entry["value"]))

    timeline = pd.DataFrame({
        "start_time": parse_times(start_time_texts),
        "end_time": parse_times(end_time_texts),
        value_column: pd.Series(values, dtype="float64"),
    })
    return sort_by_time(timeline[columns], "start_time")


def build_target_range_timeline(target_entries):
    """Turn the target schedule of therapy.json into the target range timeline."""
    start_time_texts = []
    end_time_texts = []
    lower_values = []
    upper_values = []
    for entry in target_entries:
        start_time_texts.append(entry["startDate"])
        end_time_texts.append(entry["endDate"])
        lower_values.append(float(entry["lowerBound"]))
        upper_values.append(float(entry["upperBound"]))

    timeline = pd.DataFrame({
        "start_time": parse_times(start_time_texts),
        "end_time": parse_times(end_time_texts),
        "lower_mgdl": pd.Series(lower_values, dtype="float64"),
        "upper_mgdl": pd.Series(upper_values, dtype="float64"),
    })
    return sort_by_time(timeline[TARGET_RANGE_COLUMNS], "start_time")


def build_therapy_settings(therapy):
    """Turn the content of therapy.json into a TherapySettings record."""
    loopeval_preset = therapy["insulinType"]
    if loopeval_preset not in LOOP_ALGORITHM_INSULIN_NAME_BY_LOOPEVAL_PRESET:
        raise ValueError("Unknown insulinType in therapy.json: " + str(loopeval_preset))

    return TherapySettings(
        basal_rate=build_single_value_timeline(therapy["basal"], BASAL_RATE_COLUMNS),
        insulin_sensitivity=build_single_value_timeline(therapy["sensitivity"], INSULIN_SENSITIVITY_COLUMNS),
        carb_ratio=build_single_value_timeline(therapy["carbRatio"], CARB_RATIO_COLUMNS),
        target_range=build_target_range_timeline(therapy["target"]),
        suspend_threshold_mgdl=float(therapy["suspendThreshold"]),
        maximum_bolus_units=float(therapy["maxBolus"]),
        maximum_basal_rate_units_per_hour=float(therapy["maxBasalRate"]),
        insulin_type=LOOP_ALGORITHM_INSULIN_NAME_BY_LOOPEVAL_PRESET[loopeval_preset],
    )


# ---------------------------------------------------------------------------
# The period to simulate
# ---------------------------------------------------------------------------

def find_simulation_window(manifest, glucose):
    """Return (window_start, window_end), the period to simulate.

    `manifest` is the content of the person's manifest, or None when the folder has none.
    The three sources, in order of preference, are described in the module docstring.
    """
    # 1. The two analysis periods. Their dates are whole days, the last one included.
    if manifest is not None and "segment_dates" in manifest:
        segment_dates = manifest["segment_dates"]
        window_start = parse_day_start(segment_dates["seg1_start"])
        window_end = parse_day_start(segment_dates["seg2_end"]) + ONE_DAY
        return window_start, window_end

    # 2. The export window. Its start is the first day of data and its end is the first
    #    day after the data, so a warm-up period is left before the first simulated step.
    if manifest is not None and "window" in manifest:
        export_window = manifest["window"]
        window_start = parse_day_start(export_window["start"]) + WARM_UP_PERIOD
        window_end = parse_day_start(export_window["end"])
        return window_start, window_end

    # 3. The span of the glucose record, less the warm-up period.
    if len(glucose) == 0:
        raise ValueError("The person has no manifest and no glucose, so no period to simulate.")
    window_start = glucose["time"].iloc[0] + WARM_UP_PERIOD
    window_end = glucose["time"].iloc[-1]
    return window_start, window_end


# ---------------------------------------------------------------------------
# The two public functions
# ---------------------------------------------------------------------------

def load_person(person_folder) -> PersonData:
    """Read one person's LoopEval input folder and return the person's PersonData."""
    # Read the four input files.
    glucose_entries = read_json_file(os.path.join(person_folder, GLUCOSE_FILE_NAME))
    dose_entries = read_json_file(os.path.join(person_folder, DOSES_FILE_NAME))
    carb_entries = read_json_file(os.path.join(person_folder, CARBS_FILE_NAME))
    therapy = read_json_file(os.path.join(person_folder, THERAPY_FILE_NAME))

    # Read the manifest when the folder has one.
    manifest = None
    manifest_path = os.path.join(person_folder, MANIFEST_FILE_NAME)
    if os.path.exists(manifest_path):
        manifest = read_json_file(manifest_path)

    # Turn each file into its table.
    glucose = build_glucose_table(glucose_entries)
    doses = build_dose_table(dose_entries)
    carbs = build_carb_entry_table(carb_entries)
    settings = build_therapy_settings(therapy)

    # The alias is the manifest's when it names one, and the folder's name otherwise.
    alias = os.path.basename(os.path.normpath(person_folder))
    if manifest is not None and "user_alias" in manifest:
        alias = manifest["user_alias"]

    # Find the period to simulate.
    window_start, window_end = find_simulation_window(manifest, glucose)

    return PersonData(
        alias=alias,
        glucose=glucose,
        doses=doses,
        carb_entries=carbs,
        settings=settings,
        window_start=window_start,
        window_end=window_end,
    )


def list_person_folders(bundle_folder) -> list[str]:
    """Return the paths of the person folders of an export bundle, sorted by name."""
    person_folders = []
    for name in sorted(os.listdir(bundle_folder)):
        folder_path = os.path.join(bundle_folder, name)
        if not os.path.isdir(folder_path):
            continue
        if PERSON_FOLDER_NAME_PATTERN.fullmatch(name) is None:
            continue
        person_folders.append(folder_path)
    return person_folders
