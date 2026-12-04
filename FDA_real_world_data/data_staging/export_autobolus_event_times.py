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

from cohort_constants import loop_version_gate_sql  # noqa: E402


CATALOG = "dev.fda_510k_rwd"


def run(
    spark,
    output_table=f"{CATALOG}.autobolus_event_times",
    durability_table=f"{CATALOG}.autobolus_durability",
    loop_recommendations_table=f"{CATALOG}.loop_recommendations",
    apply_version_gate=True,
):
    # The weeks are built from the days the durability table reads: those that
    # pass the Loop version gate on the day (2026-12-03), or every day for the
    # sensitivity build with no Loop version criterion (apply_version_gate=False).
    version_gate = loop_version_gate_sql("version_int", "day") if apply_version_gate else "TRUE"
    spark.sql(f"""
    --begin-sql
    CREATE OR REPLACE TABLE {output_table} AS

    WITH
    params AS (
      SELECT
        0.20 AS discontinuation_threshold,
        4 AS trailing_weeks
    ),

    daily_flags AS (
      SELECT
        _userId,
        day,
        -- the day class of export_loop_recommendations.py
        is_autobolus_day AS is_autobolus
      FROM {loop_recommendations_table}
      WHERE {version_gate}
    ),

    weekly_usage AS (
      SELECT
        d._userId,
        CAST(FLOOR(DATEDIFF(df.day, d.adoption_date) / 7) AS INT)
            AS week_post_adoption,
        SUM(df.is_autobolus) * 1.0 / NULLIF(COUNT(*), 0)
            AS autobolus_pct
      FROM {durability_table} d
      JOIN daily_flags df
        ON d._userId = df._userId
        AND df.day >= d.adoption_date
      GROUP BY d._userId,
               CAST(FLOOR(DATEDIFF(df.day, d.adoption_date) / 7) AS INT)
    ),

    trailing_avg AS (
      SELECT
        _userId,
        week_post_adoption,
        autobolus_pct,
        AVG(autobolus_pct) OVER (
          PARTITION BY _userId
          ORDER BY week_post_adoption
          ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
        ) AS trailing_ab_pct,
        COUNT(*) OVER (
          PARTITION BY _userId
          ORDER BY week_post_adoption
          ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
        ) AS weeks_in_window
      FROM weekly_usage
    ),

    permanent_check AS (
      SELECT
        _userId,
        week_post_adoption,
        autobolus_pct,
        trailing_ab_pct,
        weeks_in_window,
        weeks_in_window = p.trailing_weeks AS is_window_complete,
        MAX(trailing_ab_pct) OVER (
          PARTITION BY _userId
          ORDER BY week_post_adoption
          ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
        ) AS max_trailing_from_here
      FROM trailing_avg
      CROSS JOIN params p
    ),

    -- Trailing-AB% events: the first week where the rolling 4-week AB%
    -- drops to ≤20% and never recovers.
    detected_events AS (
      SELECT
        _userId,
        MIN(week_post_adoption) AS event_week
      FROM permanent_check
      CROSS JOIN params p
      WHERE is_window_complete
        AND max_trailing_from_here <= p.discontinuation_threshold
      GROUP BY _userId
    ),

    -- Terminal-dropoff events: users whose 28-day data coverage fell below
    -- threshold and never recovered AND whose pre-dropoff AB% was low (i.e.
    -- the durability table classifies them is_discontinued = TRUE) are
    -- anchored at the week immediately after their effective_last_day.
    -- Dropoff users with high pre-dropoff AB% are NOT counted here; they
    -- naturally censor at their max observed week in the analysis layer.
    dropoff_events AS (
      SELECT
        d._userId,
        CAST(FLOOR(DATEDIFF(DATE_ADD(d.effective_last_day, 1), d.adoption_date) / 7) AS INT)
            AS event_week
      FROM {durability_table} d
      WHERE d.had_terminal_dropoff
        AND d.is_discontinued = 1
        AND d.effective_last_day IS NOT NULL
        AND d.adoption_date IS NOT NULL
    ),

    events AS (
      SELECT
        _userId,
        MIN(event_week) AS event_week
      FROM (
        SELECT _userId, event_week FROM detected_events
        UNION ALL
        SELECT _userId, event_week FROM dropoff_events
      )
      GROUP BY _userId
    )

    SELECT
      pc._userId,
      pc.week_post_adoption,
      pc.autobolus_pct,
      pc.trailing_ab_pct,
      pc.weeks_in_window,
      pc.is_window_complete,
      COALESCE(pc.week_post_adoption = e.event_week, FALSE) AS is_event_week,
      e.event_week IS NOT NULL AS has_discontinuation,
      e.event_week
    FROM permanent_check pc
    LEFT JOIN events e ON pc._userId = e._userId
    ORDER BY pc._userId, pc.week_post_adoption
    ;
    """)


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841
    run(spark)
