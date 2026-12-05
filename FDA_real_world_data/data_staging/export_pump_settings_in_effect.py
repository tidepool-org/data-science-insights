"""Pump settings in effect: every Loop user's pump-settings records checked
against the guardrails once, with the days each record was in effect.

Why (MC, 2026-12-03: "Pump settings within guardrails needs to be ubiquitous
across all analyses"). Until now the guardrail check
(export_segments_within_guardrails.py) read only the pump-settings records
dated inside a transition window or a stable period, so it could be asked
only of those two populations, and it missed a record written before the
window whose settings were still the ones in use during it. A population of
days (autobolus days, the durability days, the user-days of the
no-meal-announcement analysis) needs the settings in effect on each day.

What is read: the pump-settings records of the Loop users (every user of the
day table) in the device-data extract.

What is done:
  1. Each record is checked against the guardrails by the same function the
     window check uses (export_segments_within_guardrails
     .validate_pump_settings_partition), so one set of limits and one
     conversion serve both.
  2. Each record gets the days it was in effect: from the UTC date it was
     written to the UTC date of the user's next record, both included (on
     the day a new record arrives the earlier one was still in use for part
     of the day). A user's latest record stays in effect with no end.

What is produced: `pump_settings_in_effect`, one row per record:
  _userId, settings_time, effect_start, effect_end, violation_count,
  violations (the list the checker writes).

How a population uses it: `violations_in_effect_sql` returns, for any set of
units with a first and a last day (a day, a 14-day period, a 28-day window),
the records in effect on any day of the unit and their violations summed. A
unit with no record in effect has zero violations and passes (MC,
2026-12-03), as a window with no record always did; the count of records is
returned beside it so such units can be counted.

Run (Databricks Run button = the production build):
  data_staging/export_pump_settings_in_effect.py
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

from cohort_constants import DEVICE_DATA_TABLE, day_of_time_sql  # noqa: E402
from export_segments_within_guardrails import RESULTS_SCHEMA, validate_pump_settings_partition  # noqa: E402

CATALOG = "dev.fda_510k_rwd"
PUMP_SETTINGS_IN_EFFECT_TABLE = f"{CATALOG}.pump_settings_in_effect"
# The last day of a user's latest record, which has no later record to end it.
OPEN_ENDED_EFFECT_END = "9999-12-31"


def violations_in_effect_sql(units_sql, settings_table=PUMP_SETTINGS_IN_EFFECT_TABLE):
    """SQL for the pump-settings guardrail violations in effect during each unit.

    `units_sql` is a SELECT giving one row per unit with the columns
    `_userId`, `unit_start`, and `unit_end` (dates, both included). The result
    has one row per unit, including units with no record in effect:

      settings_records_in_effect      records in effect on any day of the unit
      guardrail_violations_in_effect  their violations, summed (0 with none)
    """
    return f"""
    SELECT
      u._userId,
      u.unit_start,
      u.unit_end,
      COUNT(r.settings_time) AS settings_records_in_effect,
      COALESCE(SUM(r.violation_count), 0) AS guardrail_violations_in_effect
    FROM ({units_sql}) u
    LEFT JOIN {settings_table} r
      ON r._userId = u._userId
     AND r.effect_start <= u.unit_end
     AND r.effect_end >= u.unit_start
    GROUP BY u._userId, u.unit_start, u.unit_end
    """


def run(
    spark,
    output_table=PUMP_SETTINGS_IN_EFFECT_TABLE,
    input_table=DEVICE_DATA_TABLE,
    loop_recommendations_table=f"{CATALOG}.loop_recommendations",
    day_shift_hours=0,
):
    # The day a settings record starts and ends on; with a shift, on the days
    # of the day boundary sensitivity analysis (NMA decision D45).
    start_day = day_of_time_sql("settings_time", day_shift_hours)
    next_start_day = day_of_time_sql("LEAD(settings_time) OVER (PARTITION BY _userId ORDER BY settings_time)", day_shift_hours)
    # Stage 1: the pump-settings records of the Loop users, as the extract holds them.
    records = spark.sql(f"""
    --begin-sql
    SELECT ps.*
    FROM {input_table} ps
    INNER JOIN (SELECT DISTINCT _userId FROM {loop_recommendations_table}) u
      ON ps._userId = u._userId
    WHERE ps.type = 'pumpSettings'
      AND TRY_CAST(ps.time_string AS TIMESTAMP) IS NOT NULL
    ;
    """)

    # Stage 2: each record checked against the guardrails, by user, with the
    # window check's own function. The window columns of its output stay empty.
    checked = records.groupBy("_userId").applyInPandas(validate_pump_settings_partition, schema=RESULTS_SCHEMA)
    checked.createOrReplaceTempView("pump_settings_checked")

    # Stage 3: the days each record was in effect, and the table.
    spark.sql(f"""
    --begin-sql
    CREATE OR REPLACE TABLE {output_table} AS
    SELECT
      _userId,
      settings_time,
      {start_day} AS effect_start,
      COALESCE(
        {next_start_day},
        DATE'{OPEN_ENDED_EFFECT_END}'
      ) AS effect_end,
      COALESCE(violation_count, 0) AS violation_count,
      violations
    FROM pump_settings_checked
    WHERE settings_time IS NOT NULL
    ;
    """)
    print(f"[pump settings in effect] {output_table} written from {input_table}")


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841
    _parser = argparse.ArgumentParser()
    _parser.add_argument("--output_table", default=PUMP_SETTINGS_IN_EFFECT_TABLE)
    _args, _ = _parser.parse_known_args()
    run(spark, output_table=_args.output_table)
