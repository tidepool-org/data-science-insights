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

CATALOG = "dev.fda_510k_rwd"


def run(
    spark,
    output_table=f"{CATALOG}.valid_override_cbg",
    overrides_table=f"{CATALOG}.overrides_by_segment",
    loop_cbg_table=f"{CATALOG}.loop_cbg",
):
    spark.sql(f"""
    --begin-sql
    CREATE OR REPLACE TABLE {output_table} AS

    SELECT
        c._userId,
        o.override_time,
        o.duration,
        -- the length of the outcome window: the effective duration plus the
        -- time after it, cut at the end of the period (staged with the activation)
        o.outcome_window_seconds,
        o.overridePreset,
        COALESCE(TRY_CAST(o.basalRateScaleFactor AS DOUBLE), -1) AS brsf,
        COALESCE(TRY_CAST(o.bg_target_low AS DOUBLE), -1) AS btl,
        COALESCE(TRY_CAST(o.bg_target_high AS DOUBLE), -1) AS bth,
        COALESCE(TRY_CAST(o.carbRatioScaleFactor AS DOUBLE), -1) AS crsf,
        COALESCE(TRY_CAST(o.insulinSensitivityScaleFactor AS DOUBLE), -1) AS issf,
        -- segment carries the actual segment label (tb_to_ab_seg1/2/3) so
        -- Tables 8.2b and 8.2c can distinguish initial vs second AB. Use
        -- dosing_mode (also carried) when only the TB-vs-AB collapse matters.
        o.segment,
        o.dosing_mode,
        c.cbg_mg_dl,
        c.cbg_timestamp,
        o.is_valid_name_only_seg2,
        o.is_valid_name_only_seg3,
        o.is_starting_glucose_in_range,
        o.passes_outcome_window_coverage
    FROM {overrides_table} o
    INNER JOIN {loop_cbg_table} c
        ON o._userId = c._userId
        AND c.cbg_timestamp >= o.override_time
        AND c.cbg_timestamp <= o.override_time + o.outcome_window_seconds * INTERVAL '1' SECOND
        AND CAST(c.cbg_timestamp AS DATE) <= o.period_end
        -- plausible readings only, as in every population (2026-12-03)
        AND c.is_plausible
    ;
    """)


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841
    run(spark)
