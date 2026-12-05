"""Per-user-day announced-carbohydrate totals (CE).

Sum of net carb grams from BDDP `food` records, bucketed to the day. Day-level
analogue of FDA `export_carbohydrates_from_transitions.py`; both read the entries through
cohort_constants.carb_entries_sql since 2026-11-17 (the dedup and the 1 to 150 g bounds written once;
a 0 g record is not an entry, MC 2026-11-17), the same source filter
(`type='food'`, net carbs via `get_json_object(nutrition, '$.carbohydrate.net')`)
and `created_timestamp` dedup, but at user-day grain instead of segment-bounded.

BDDP re-ingests the same logical food record multiple times; rows are deduped by
keeping the latest `created_timestamp` per (_userId, carb_timestamp, carb_grams),
matching the FDA carbs exporter.

Output is one row per *valid analysis day* (anchored on the FDA loop_recommendations
universe, symmetric with export_nma_user_day_bolus_counts): deduped per-day carb totals
are LEFT JOINed onto the universe and coalesced to 0, so CE=0 days — no food records
on a valid Loop day — appear with carb_grams_total = 0 / carb_entry_count = 0 rather
than vanishing.

Day key is the UTC date from `time_string`, matching the other day-grain tables.

Inputs:
    cohort_constants.DEVICE_DATA_TABLE     (food records: the copy of every Loop user's
                                           records, or the raw table with the switch off)
    dev.fda_510k_rwd.loop_recommendations  (day universe; anchor — its `day` is the UTC date)

Outputs:
    nma_user_day_carbs
        (_userId, local_day, carb_grams_total, carb_entry_count)  — one row per valid day

Maps to PLN-1008:
    §6   Carbohydrate consumption records.
    §7.2 CE classification driver (CE=0 vs CE>0).
    §7.5 Announced-carb behavioral metric (Table 8.1c).
"""

import argparse
import os
import sys

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _HERE = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/data_staging"
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from cohort_constants import DEVICE_DATA_TABLE, carb_entries_sql, day_of_time_sql  # noqa: E402


def run(
    spark,
    input_table=DEVICE_DATA_TABLE,
    loop_recommendations_table="dev.fda_510k_rwd.loop_recommendations",
    output_table="dev.fda_510k_rwd.nma_user_day_carbs",
    day_shift_hours=0,
):
    carb_entries = carb_entries_sql(input_table)
    # The day an entry falls on; a day-shifted build (NMA decision D45) passes
    # the shift and the day table built with it.
    entry_day = day_of_time_sql("carb_timestamp", day_shift_hours)
    spark.sql(f"""
--begin-sql
CREATE OR REPLACE TABLE {output_table} AS

WITH deduped_carbs AS (
  SELECT
    _userId,
    {entry_day} AS local_day,
    carb_grams
  FROM {carb_entries}
),
carb_day_totals AS (
  SELECT
    _userId,
    local_day,
    SUM(carb_grams) AS carb_grams_total,
    COUNT(*) AS carb_entry_count
  FROM deduped_carbs
  GROUP BY
    _userId,
    local_day
)

SELECT
  lr._userId,
  lr.day AS local_day,
  COALESCE(c.carb_grams_total, 0.0) AS carb_grams_total,
  COALESCE(c.carb_entry_count, 0) AS carb_entry_count
FROM {loop_recommendations_table} lr
LEFT JOIN carb_day_totals c
  ON lr._userId = c._userId
  AND lr.day = c.local_day
;
""")


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841

    _parser = argparse.ArgumentParser()
    _parser.add_argument("--input_table", default=DEVICE_DATA_TABLE)
    _parser.add_argument("--loop_recommendations_table", default="dev.fda_510k_rwd.loop_recommendations")
    _parser.add_argument("--output_table", default="dev.fda_510k_rwd.nma_user_day_carbs")
    _args, _ = _parser.parse_known_args()

    run(spark, _args.input_table, _args.loop_recommendations_table, _args.output_table)
