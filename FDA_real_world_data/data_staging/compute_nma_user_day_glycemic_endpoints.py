"""Compute per-user-day glycemic endpoints by delegating to the FDA shared helper.

Reuses `FDA_real_world_data/data_staging/compute_glycemic_endpoints.py` **unmodified**.
That function is already generic over `group_cols`; we call it with
`group_cols=["_userId", "local_day"]`.

The FDA staging files are standalone Databricks task modules, not a package (no
__init__.py), so we put their `data_staging/` dir on sys.path and import by bare
module name — the same mechanism FDA's own run_pipeline.py uses.

Endpoints are computed over plausible readings only (`WHERE is_plausible`) for every
day of the day universe (`loop_recommendations`, a day with at least one automated dose)
that has CGM, read straight from the FDA's cleaned CGM table with the day as the date of
the reading (since 2026-11-17; the NMA's own day slice of that table is gone, and days
outside the day universe, which the cohort table never read, are no longer computed). Day
eligibility (the coverage floor) is the autobolus-day cohort table's flag, applied at the
classification step.

Inputs:
    dev.fda_510k_rwd.loop_cbg               (_userId, cbg_timestamp, cbg_mg_dl, is_plausible)
    dev.fda_510k_rwd.loop_recommendations   (_userId, day: the day universe)

Outputs:
    nma_user_day_glycemic_endpoints
        (_userId, local_day, cbg_count, tbr_very_low, tbr, tir, tar, tar_very_high,
         mean_glucose, cv, hypo_events)

Maps to PLN-1008:
    §6  Endpoints (percent time in ranges, mean glucose, CV, hypo events).
    §7.4 Per-day glycemic metrics (computed identically to PLN-1001).
"""

import argparse
import os
import sys


def _ensure_fda_staging_on_path():
    """Put this script's directory on sys.path so compute_glycemic_endpoints, a sibling
    since the move of 2026-11-06, imports under the notebook too (where __file__ is
    undefined and the script directory is not on the path)."""
    try:
        here = os.path.dirname(os.path.abspath(__file__))
    except NameError:
        here = (
            "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/"
            "FDA_real_world_data/data_staging"
        )
    if here not in sys.path:
        sys.path.insert(0, here)


def run(
    spark,
    input_table="dev.fda_510k_rwd.loop_cbg",
    output_table="dev.fda_510k_rwd.nma_user_day_glycemic_endpoints",
    loop_recommendations_table="dev.fda_510k_rwd.loop_recommendations",
    day_shift_hours=0,
):
    _ensure_fda_staging_on_path()
    from cohort_constants import day_of_time_sql  # type: ignore # noqa: E402
    from compute_glycemic_endpoints import compute_glycemic_endpoints  # type: ignore # noqa: E402
    from pyspark.sql import functions as F  # type: ignore # noqa: E402
    # Only the days of the day universe (the FDA day table): the cleaned CGM table holds every
    # reading of every Loop user, and the cohort table joins the endpoints onto the day universe,
    # so an endpoint row for any other day was computed and never read (MC, 2026-11-17).
    universe_days = (spark.table(loop_recommendations_table)
                     .select("_userId", F.col("day").alias("local_day")).distinct())
    cbg_df = (spark.table(input_table).where("is_plausible")
              # the day the reading falls on; a day-shifted build (NMA decision D45) passes the
              # shift and the day table built with it
              .withColumn("local_day", F.expr(day_of_time_sql("cbg_timestamp", day_shift_hours)))
              .join(universe_days, ["_userId", "local_day"], "left_semi"))
    endpoints = compute_glycemic_endpoints(
        spark, cbg_df, group_cols=["_userId", "local_day"]
    )
    endpoints.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(output_table)


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841

    _parser = argparse.ArgumentParser()
    _parser.add_argument("--input_table", default="dev.fda_510k_rwd.loop_cbg")
    _parser.add_argument("--output_table", default="dev.fda_510k_rwd.nma_user_day_glycemic_endpoints")
    _parser.add_argument("--loop_recommendations_table", default="dev.fda_510k_rwd.loop_recommendations")
    _args, _ = _parser.parse_known_args()

    run(spark, _args.input_table, _args.output_table, _args.loop_recommendations_table)
