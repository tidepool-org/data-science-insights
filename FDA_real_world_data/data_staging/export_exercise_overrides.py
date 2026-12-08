"""The Loop overrides of the exercise presets analysis (the exercise presets plan, §7.4).

One row per override of a Loop user of the three types the plan analyzes: a named
preset, a custom override (one set without a name), and a pre-meal override. The
override table of the other preset analyses, overrides_all, keeps named presets only
(its rows are `overridePreset IS NOT NULL`), so custom and pre-meal overrides, which
the exposure groups of §7.5 need, are not in it; this table is built beside it and
changes nothing there.

Read: the device records of the Loop users (cohort_constants.DEVICE_DATA_TABLE), the
rows of type deviceEvent and subtype pumpSettingsOverride; the day table
(loop_recommendations) for each user's last day with dosing data.

Done, in order:
  1. Records of the types in EXERCISE_OVERRIDE_TYPES with a start that parses. The
     types in EXERCISE_OVERRIDE_TYPES_NOT_LOOP carry no settings and no source
     application; they are counted by the session staging's data checks and are
     not rows here.
  2. One record per user, track, and start: the most recently uploaded, then an order on the
     record's own values, the tie-break of overrides_all (NMA decision D28) with the
     type and the name first, so that no tie is left to the engine.
  3. The effective end: the earliest of the start plus the recorded duration, the
     start of the user's next override of the same track, and the end of the user's
     last day with dosing data, midnight after it (an override recorded after that
     ends at its start). A record with no duration (Loop writes none for an override
     set to run until it is turned off) runs to the next
     override of its track or the end of the data. There are two tracks: preset and
     custom overrides, one of which ends the one before, and pre-meal overrides, which
     Loop keeps apart and runs at the same time as a preset.
  4. Insulin needs as a whole percent of the basal rate scale factor, with the house
     rule for a missing factor (cohort_constants.preset_insulin_needs_sql); the own
     target in mg/dL rounded to one decimal (setting_mgdl_sql); the kind of override
     (§7.4), from the type and the name. The name itself is not written.

Produced: dev.fda_510k_rwd.exercise_overrides, columns
  _userId, override_time, override_type, override_track, override_kind, stated_duration_seconds,
  effective_end, insulin_needs_percent, has_needs_factor, target_low_mgdl,
  target_high_mgdl, has_own_target, override_day
"""

import argparse
import os
import sys

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _HERE = os.path.join(
        os.environ.get(
            "FDA_RWD_ROOT",
            "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data",
        ),
        "data_staging",
    )
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from cohort_constants import (  # noqa: E402
    DEVICE_DATA_TABLE,
    EXERCISE_NAME_CLASS_CUSTOM,
    EXERCISE_NAME_CLASS_PREMEAL,
    EXERCISE_OVERRIDE_TYPES,
    EXERCISE_PREMEAL_TYPE,
    EXERCISE_TRACK_PREMEAL,
    EXERCISE_TRACK_PRESET,
    exercise_name_class_sql,
    preset_insulin_needs_sql,
    setting_mgdl_sql,
)

CATALOG = "dev.fda_510k_rwd"
OUTPUT_TABLE = f"{CATALOG}.exercise_overrides"
DAY_TABLE = f"{CATALOG}.loop_recommendations"


def build_sql(output_table=OUTPUT_TABLE, bddp_table=DEVICE_DATA_TABLE, day_table=DAY_TABLE):
    """The CREATE TABLE statement, kept apart from run() so that the tests read it."""
    override_types = ", ".join(f"'{name}'" for name in EXERCISE_OVERRIDE_TYPES)
    return f"""
    CREATE OR REPLACE TABLE {output_table} AS
    WITH
    raw_overrides AS (
      SELECT
        _userId,
        DATE_TRUNC('SECOND', TRY_CAST(time_string AS TIMESTAMP)) AS override_time,
        overrideType                                           AS override_type,
        CASE WHEN overrideType = '{EXERCISE_PREMEAL_TYPE}' THEN '{EXERCISE_TRACK_PREMEAL}'
             ELSE '{EXERCISE_TRACK_PRESET}' END                AS override_track,
        overridePreset                                         AS preset_name,
        TRY_CAST(duration AS BIGINT)                           AS stated_duration_seconds,
        TRY_CAST(basalRateScaleFactor AS DOUBLE)               AS basal_rate_scale_factor,
        TRY_CAST(carbRatioScaleFactor AS DOUBLE)               AS carb_ratio_scale_factor,
        TRY_CAST(insulinSensitivityScaleFactor AS DOUBLE)      AS insulin_sensitivity_scale_factor,
        {setting_mgdl_sql('bgTarget:low')}                     AS target_low_mgdl,
        {setting_mgdl_sql('bgTarget:high')}                    AS target_high_mgdl,
        created_timestamp
      FROM {bddp_table}
      WHERE type = 'deviceEvent'
        AND subType = 'pumpSettingsOverride'
        AND overrideType IN ({override_types})
        AND TRY_CAST(time_string AS TIMESTAMP) IS NOT NULL
    ),
    ranked AS (
      SELECT *,
             ROW_NUMBER() OVER (
               PARTITION BY _userId, override_track, override_time
               -- one record per track and start: the most recently uploaded, then the values of the record
               -- in a fixed order (the tie-break of overrides_all, NMA decision D28, with the
               -- type and the name first), so the record kept never depends on the engine
               ORDER BY created_timestamp DESC, override_type ASC, preset_name ASC NULLS LAST,
                        stated_duration_seconds ASC NULLS LAST, basal_rate_scale_factor ASC NULLS LAST,
                        carb_ratio_scale_factor ASC NULLS LAST, insulin_sensitivity_scale_factor ASC NULLS LAST,
                        target_low_mgdl ASC NULLS LAST, target_high_mgdl ASC NULLS LAST
             ) AS record_rank
      FROM raw_overrides
    ),
    kept AS (
      SELECT * FROM ranked WHERE record_rank = 1
    ),
    user_last_day AS (
      SELECT _userId, MAX(day) AS last_day
      FROM {day_table}
      GROUP BY _userId
    ),
    with_next AS (
      SELECT k.*,
             -- the next override of the same track ends this one; starts are unique per user and track after the dedup
             LEAD(k.override_time) OVER (PARTITION BY k._userId, k.override_track ORDER BY k.override_time) AS next_override_time,
             CAST(DATE_ADD(u.last_day, 1) AS TIMESTAMP)                                    AS end_of_data
      FROM kept k
      INNER JOIN user_last_day u
        ON k._userId = u._userId
    )
    SELECT
      _userId,
      override_time,
      CAST(override_time AS DATE)                                                AS override_day,
      override_type,
      override_track,
      CASE
        WHEN override_type = '{EXERCISE_PREMEAL_TYPE}' THEN '{EXERCISE_NAME_CLASS_PREMEAL}'
        WHEN preset_name IS NULL THEN '{EXERCISE_NAME_CLASS_CUSTOM}'
        ELSE {exercise_name_class_sql('preset_name')}
      END                                                                        AS override_kind,
      stated_duration_seconds,
      -- the earliest of the programmed end, the next override, and the end of the data; never before the start
      GREATEST(
        LEAST(
          CASE WHEN stated_duration_seconds IS NOT NULL
               THEN TIMESTAMPADD(SECOND, stated_duration_seconds, override_time) END,
          next_override_time,
          end_of_data
        ),
        override_time
      )                                                                          AS effective_end,
      CAST(ROUND({preset_insulin_needs_sql('basal_rate_scale_factor')} * 100) AS INT) AS insulin_needs_percent,
      COALESCE(basal_rate_scale_factor > 0, FALSE)                               AS has_needs_factor,
      target_low_mgdl,
      target_high_mgdl,
      (target_low_mgdl IS NOT NULL AND target_high_mgdl IS NOT NULL)             AS has_own_target
    FROM with_next
    """


def run(spark, output_table=OUTPUT_TABLE, bddp_table=DEVICE_DATA_TABLE, day_table=DAY_TABLE):
    spark.sql(build_sql(output_table, bddp_table, day_table))
    return spark.table(output_table)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-table", default=OUTPUT_TABLE)
    parser.add_argument("--bddp-table", default=DEVICE_DATA_TABLE)
    parser.add_argument("--day-table", default=DAY_TABLE)
    arguments, _ = parser.parse_known_args()
    run(spark, arguments.output_table, arguments.bddp_table, arguments.day_table)  # type: ignore[name-defined]  # noqa: F821
