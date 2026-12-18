"""An invented person, for tests and for trying the replay without anyone's data.

`make_synthetic_person` builds a PersonData whose every value is made up: CGM every five
minutes (a smooth daily pattern, a bump after each meal, a little noise), a scheduled basal
segment for every hour, three meals a day each with a carb entry and a manual bolus, a few
automatic boluses after each meal, and flat settings.

`write_synthetic_person_folder` writes a PersonData as the four JSON files of a LoopEval
person folder (glucose.json, doses.json, carbs.json, therapy.json), so that
`person_data.load_person` reads the same person back.
"""

import json
import os

import numpy as np
import pandas as pd

from pyloopeval import person_data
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
    STEP_MINUTES,
    TARGET_RANGE_COLUMNS,
    PersonData,
    TherapySettings,
)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# The invented person's alias (the shape of a real alias, all zeros) and first instant.
SYNTHETIC_ALIAS = "u0000000000000000"
SYNTHETIC_START_TIME = pd.Timestamp("2026-01-01T00:00:00Z")

# The window to simulate starts one warm-up day in, so the person needs at least two days.
MINIMUM_NUMBER_OF_DAYS = 2
MINUTES_PER_DAY = 24 * 60
MINUTES_PER_HOUR = 60

# Flat therapy settings.
BASAL_RATE_UNITS_PER_HOUR = 0.8
INSULIN_SENSITIVITY_MGDL_PER_UNIT = 50.0
CARB_RATIO_GRAMS_PER_UNIT = 10.0
TARGET_LOWER_MGDL = 100.0
TARGET_UPPER_MGDL = 110.0
SUSPEND_THRESHOLD_MGDL = 70.0
MAXIMUM_BOLUS_UNITS = 10.0
MAXIMUM_BASAL_RATE_UNITS_PER_HOUR = 4.0
INSULIN_TYPE = "novolog"

# Glucose: a level, a daily wave around it, a bump after each meal, and sensor noise.
GLUCOSE_LEVEL_MGDL = 120.0
DAILY_WAVE_HEIGHT_MGDL = 15.0
DAILY_WAVE_PEAK_HOUR = 9.0
MEAL_BUMP_PEAK_MGDL_PER_GRAM = 1.2
MEAL_BUMP_PEAK_MINUTES = 75.0
SENSOR_NOISE_MGDL = 2.0
LOWEST_GLUCOSE_MGDL = 40.0
HIGHEST_GLUCOSE_MGDL = 400.0

# Meals: three a day at about these times, each moved by up to half an hour.
MEAL_MINUTES_OF_DAY = [8 * 60, 12 * 60 + 30, 18 * 60 + 30]
MEAL_TIME_SHIFT_STEPS = 6
MEAL_GRAMS_LOWEST = 30
MEAL_GRAMS_HIGHEST = 70
MEAL_ABSORPTION_HOURS = 3.0
# The person logs the meal and takes the manual bolus this long before eating.
MINUTES_ENTERED_BEFORE_EATING = 5

# Boluses are whole multiples of the pump's smallest step.
BOLUS_STEP_UNITS = 0.05
# Automatic boluses: one at each of these delays after a meal, of 2 to 8 pump steps.
AUTOMATIC_BOLUS_MINUTES_AFTER_MEAL = [60, 75, 90]
AUTOMATIC_BOLUS_STEPS_LOWEST = 2
AUTOMATIC_BOLUS_STEPS_HIGHEST = 8

# The names LoopEval's files use.
LOOPEVAL_PRESET_BY_LOOP_ALGORITHM_INSULIN_NAME = {
    "novolog": "rapidActingAdult",
    "humalog": "rapidActingAdult",
    "apidra": "rapidActingAdult",
    "fiasp": "fiasp",
    "lyumjev": "lyumjev",
    "afrezza": "afrezza",
}
LOOPEVAL_BASAL_TYPE_SCHEDULED = "scheduled"


# ---------------------------------------------------------------------------
# Building the invented person
# ---------------------------------------------------------------------------

def time_column(times):
    """Turn a list of timestamps into a time column of the type every table uses."""
    return pd.Series(list(times)).astype(person_data.TIME_COLUMN_TYPE)


def make_meals(number_of_days, random_generator):
    """Invent the meals: returns a list of (eaten_time, grams), in time order."""
    meals = []
    for day_number in range(number_of_days):
        day_start = SYNTHETIC_START_TIME + pd.Timedelta(days=day_number)
        for meal_minute_of_day in MEAL_MINUTES_OF_DAY:
            shift_steps = int(random_generator.integers(-MEAL_TIME_SHIFT_STEPS, MEAL_TIME_SHIFT_STEPS + 1))
            eaten_time = day_start + pd.Timedelta(minutes=meal_minute_of_day + shift_steps * STEP_MINUTES)
            grams = float(random_generator.integers(MEAL_GRAMS_LOWEST, MEAL_GRAMS_HIGHEST + 1))
            meals.append((eaten_time, grams))
    return meals


def make_glucose_table(number_of_days, meals, random_generator):
    """Invent the CGM record: one sample every five minutes for the whole span."""
    number_of_samples = number_of_days * MINUTES_PER_DAY // STEP_MINUTES
    times = pd.date_range(SYNTHETIC_START_TIME, periods=number_of_samples, freq=STEP)
    minutes_since_start = np.arange(number_of_samples) * float(STEP_MINUTES)

    # The daily wave: highest at DAILY_WAVE_PEAK_HOUR, lowest twelve hours later.
    hours_of_day = (minutes_since_start % MINUTES_PER_DAY) / MINUTES_PER_HOUR
    daily_wave = DAILY_WAVE_HEIGHT_MGDL * np.cos(2.0 * np.pi * (hours_of_day - DAILY_WAVE_PEAK_HOUR) / 24.0)

    # One bump per meal: zero before the meal, a rise to its peak, then a slow fall.
    meal_bumps = np.zeros(number_of_samples)
    for eaten_time, grams in meals:
        meal_minutes_since_start = (eaten_time - SYNTHETIC_START_TIME).total_seconds() / 60.0
        minutes_since_meal = np.clip(minutes_since_start - meal_minutes_since_start, 0.0, None)
        relative_time = minutes_since_meal / MEAL_BUMP_PEAK_MINUTES
        bump_shape = relative_time * np.exp(1.0 - relative_time)
        meal_bumps = meal_bumps + grams * MEAL_BUMP_PEAK_MGDL_PER_GRAM * bump_shape

    # Add the parts, then round to whole mg/dL inside the range a sensor reports.
    sensor_noise = random_generator.normal(0.0, SENSOR_NOISE_MGDL, number_of_samples)
    glucose_values = GLUCOSE_LEVEL_MGDL + daily_wave + meal_bumps + sensor_noise
    glucose_values = np.clip(np.round(glucose_values), LOWEST_GLUCOSE_MGDL, HIGHEST_GLUCOSE_MGDL)

    glucose = pd.DataFrame({
        "time": time_column(times),
        "glucose_mgdl": pd.Series(glucose_values, dtype="float64"),
    })
    return glucose[GLUCOSE_COLUMNS]


def make_carb_entry_table(meals):
    """Turn the meals into carb entries, each logged a few minutes before it was eaten."""
    eaten_times = []
    entered_times = []
    grams_values = []
    absorption_hours = []
    for eaten_time, grams in meals:
        eaten_times.append(eaten_time)
        entered_times.append(eaten_time - pd.Timedelta(minutes=MINUTES_ENTERED_BEFORE_EATING))
        grams_values.append(grams)
        absorption_hours.append(MEAL_ABSORPTION_HOURS)

    carbs = pd.DataFrame({
        "eaten_time": time_column(eaten_times),
        "entered_time": time_column(entered_times),
        "grams": pd.Series(grams_values, dtype="float64"),
        "absorption_hours": pd.Series(absorption_hours, dtype="float64"),
    })
    return person_data.sort_by_time(carbs[CARB_ENTRY_COLUMNS], "eaten_time")


def make_dose_table(number_of_days, meals, random_generator):
    """Invent the doses: hourly scheduled basal, a manual bolus per meal, automatic boluses."""
    delivery_types = []
    start_times = []
    end_times = []
    units_values = []
    automatic_flags = []

    # One scheduled basal segment for every hour of the span.
    one_hour = pd.Timedelta(hours=1)
    for hour_number in range(number_of_days * 24):
        segment_start = SYNTHETIC_START_TIME + hour_number * one_hour
        delivery_types.append(DELIVERY_TYPE_BASAL)
        start_times.append(segment_start)
        end_times.append(segment_start + one_hour)
        units_values.append(BASAL_RATE_UNITS_PER_HOUR)
        automatic_flags.append(True)

    for eaten_time, grams in meals:
        # The manual bolus covers the meal by the carb ratio, taken when the meal is logged.
        bolus_time = eaten_time - pd.Timedelta(minutes=MINUTES_ENTERED_BEFORE_EATING)
        bolus_steps = round(grams / CARB_RATIO_GRAMS_PER_UNIT / BOLUS_STEP_UNITS)
        delivery_types.append(DELIVERY_TYPE_BOLUS)
        start_times.append(bolus_time)
        end_times.append(bolus_time)
        units_values.append(round(bolus_steps * BOLUS_STEP_UNITS, 2))
        automatic_flags.append(False)

        # A few small automatic boluses follow each meal.
        for minutes_after_meal in AUTOMATIC_BOLUS_MINUTES_AFTER_MEAL:
            automatic_bolus_time = eaten_time + pd.Timedelta(minutes=minutes_after_meal)
            automatic_bolus_steps = int(random_generator.integers(AUTOMATIC_BOLUS_STEPS_LOWEST, AUTOMATIC_BOLUS_STEPS_HIGHEST + 1))
            delivery_types.append(DELIVERY_TYPE_BOLUS)
            start_times.append(automatic_bolus_time)
            end_times.append(automatic_bolus_time)
            units_values.append(round(automatic_bolus_steps * BOLUS_STEP_UNITS, 2))
            automatic_flags.append(True)

    doses = pd.DataFrame({
        "delivery_type": pd.Series(delivery_types, dtype="object"),
        "start_time": time_column(start_times),
        "end_time": time_column(end_times),
        "units": pd.Series(units_values, dtype="float64"),
        "is_automatic": pd.Series(automatic_flags, dtype="bool"),
    })
    return person_data.sort_by_time(doses[DOSE_COLUMNS], "start_time")


def make_flat_timeline(span_start, span_end, columns, values):
    """Make a one-row settings timeline that holds `values` over the whole span."""
    row = {
        "start_time": time_column([span_start]),
        "end_time": time_column([span_end]),
    }
    value_columns = columns[2:]
    for value_column, value in zip(value_columns, values):
        row[value_column] = pd.Series([value], dtype="float64")
    return pd.DataFrame(row)[columns]


def make_synthetic_person(number_of_days=3, random_seed=0) -> PersonData:
    """Invent one person with `number_of_days` days of data starting 2026-01-01 UTC."""
    if number_of_days < MINIMUM_NUMBER_OF_DAYS:
        raise ValueError("A synthetic person needs at least " + str(MINIMUM_NUMBER_OF_DAYS) + " days.")
    random_generator = np.random.default_rng(random_seed)

    # Invent the meals first: the glucose, the carb entries, and the doses all follow them.
    meals = make_meals(number_of_days, random_generator)
    glucose = make_glucose_table(number_of_days, meals, random_generator)
    carb_entries = make_carb_entry_table(meals)
    doses = make_dose_table(number_of_days, meals, random_generator)

    # Flat settings over the whole span.
    span_start = SYNTHETIC_START_TIME
    span_end = SYNTHETIC_START_TIME + pd.Timedelta(days=number_of_days)
    settings = TherapySettings(
        basal_rate=make_flat_timeline(span_start, span_end, BASAL_RATE_COLUMNS, [BASAL_RATE_UNITS_PER_HOUR]),
        insulin_sensitivity=make_flat_timeline(span_start, span_end, INSULIN_SENSITIVITY_COLUMNS, [INSULIN_SENSITIVITY_MGDL_PER_UNIT]),
        carb_ratio=make_flat_timeline(span_start, span_end, CARB_RATIO_COLUMNS, [CARB_RATIO_GRAMS_PER_UNIT]),
        target_range=make_flat_timeline(span_start, span_end, TARGET_RANGE_COLUMNS, [TARGET_LOWER_MGDL, TARGET_UPPER_MGDL]),
        suspend_threshold_mgdl=SUSPEND_THRESHOLD_MGDL,
        maximum_bolus_units=MAXIMUM_BOLUS_UNITS,
        maximum_basal_rate_units_per_hour=MAXIMUM_BASAL_RATE_UNITS_PER_HOUR,
        insulin_type=INSULIN_TYPE,
    )

    # The period to simulate: the same rule load_person applies to a folder with no manifest.
    window_start = glucose["time"].iloc[0] + person_data.WARM_UP_PERIOD
    window_end = glucose["time"].iloc[-1]

    return PersonData(
        alias=SYNTHETIC_ALIAS,
        glucose=glucose,
        doses=doses,
        carb_entries=carb_entries,
        settings=settings,
        window_start=window_start,
        window_end=window_end,
    )


# ---------------------------------------------------------------------------
# Writing a person as LoopEval's files
# ---------------------------------------------------------------------------

def format_time(time):
    """Write a timestamp the way LoopEval's files do: ISO 8601, UTC, milliseconds."""
    utc_time = time.tz_convert("UTC")
    milliseconds = utc_time.microsecond // 1000
    return utc_time.strftime("%Y-%m-%dT%H:%M:%S") + ".%03dZ" % milliseconds


def write_json_file(content, file_path):
    """Write one JSON file."""
    with open(file_path, "w", encoding="utf-8") as file_handle:
        json.dump(content, file_handle, indent=1)


def single_value_schedule_entries(timeline, value_column):
    """Turn a one-value settings timeline into the entries of a therapy.json schedule."""
    entries = []
    for row in timeline.itertuples(index=False):
        entries.append({
            "startDate": format_time(row.start_time),
            "endDate": format_time(row.end_time),
            "value": float(getattr(row, value_column)),
        })
    return entries


def write_synthetic_person_folder(person, folder):
    """Write a PersonData as glucose.json, doses.json, carbs.json, and therapy.json.

    The window to simulate and the alias are not written: load_person derives the window
    from the glucose record and takes the alias from the folder's name.
    """
    os.makedirs(folder, exist_ok=True)
    loopeval_insulin_preset = LOOPEVAL_PRESET_BY_LOOP_ALGORITHM_INSULIN_NAME[person.settings.insulin_type]

    # glucose.json: one entry per CGM sample.
    glucose_entries = []
    for row in person.glucose.itertuples(index=False):
        glucose_entries.append({
            "startDate": format_time(row.time),
            "quantity": float(row.glucose_mgdl),
        })
    write_json_file(glucose_entries, os.path.join(folder, person_data.GLUCOSE_FILE_NAME))

    # doses.json: a bolus is one instant; a basal segment has a period and its rate.
    dose_entries = []
    for row in person.doses.itertuples(index=False):
        entry = {
            "deliveryType": row.delivery_type,
            "startDate": format_time(row.start_time),
            "endDate": format_time(row.end_time),
            "volume": float(row.units),
            "insulinType": loopeval_insulin_preset,
            "automatic": bool(row.is_automatic),
        }
        if row.delivery_type == DELIVERY_TYPE_BASAL:
            segment_hours = (row.end_time - row.start_time).total_seconds() / person_data.SECONDS_PER_HOUR
            entry["basalType"] = LOOPEVAL_BASAL_TYPE_SCHEDULED
            if segment_hours > 0:
                entry["tempRate"] = float(row.units) / segment_hours
        dose_entries.append(entry)
    write_json_file(dose_entries, os.path.join(folder, person_data.DOSES_FILE_NAME))

    # carbs.json: the absorption time is written in seconds.
    carb_entries = []
    for row in person.carb_entries.itertuples(index=False):
        carb_entries.append({
            "startDate": format_time(row.eaten_time),
            "entryDate": format_time(row.entered_time),
            "dosingVisibleDate": format_time(row.entered_time),
            "grams": float(row.grams),
            "absorptionTime": float(row.absorption_hours) * person_data.SECONDS_PER_HOUR,
        })
    write_json_file(carb_entries, os.path.join(folder, person_data.CARBS_FILE_NAME))

    # therapy.json: the four schedules, the three limits, and the insulin type.
    target_entries = []
    for row in person.settings.target_range.itertuples(index=False):
        target_entries.append({
            "startDate": format_time(row.start_time),
            "endDate": format_time(row.end_time),
            "lowerBound": float(row.lower_mgdl),
            "upperBound": float(row.upper_mgdl),
        })
    therapy = {
        "basal": single_value_schedule_entries(person.settings.basal_rate, "units_per_hour"),
        "sensitivity": single_value_schedule_entries(person.settings.insulin_sensitivity, "mgdl_per_unit"),
        "carbRatio": single_value_schedule_entries(person.settings.carb_ratio, "grams_per_unit"),
        "target": target_entries,
        "suspendThreshold": float(person.settings.suspend_threshold_mgdl),
        "maxBolus": float(person.settings.maximum_bolus_units),
        "maxBasalRate": float(person.settings.maximum_basal_rate_units_per_hour),
        "insulinType": loopeval_insulin_preset,
    }
    write_json_file(therapy, os.path.join(folder, person_data.THERAPY_FILE_NAME))
