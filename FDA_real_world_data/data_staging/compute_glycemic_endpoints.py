import argparse
import os
import sys

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _HERE = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/data_staging"
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from cohort_constants import (  # noqa: E402
    AGE_GROUP_ALL,
    AGE_GROUP_LEVEL_ALL,
    AGE_GROUP_LEVEL_BAND,
    AGE_GROUP_LEVEL_PEDIATRIC,
    AGE_GROUP_PEDIATRIC,
    HYPOGLYCEMIC_EVENT_MAX_GAP_MINUTES,
    INSULIN_GROUP_LEVEL_BRAND,
    INSULIN_GROUP_LEVEL_CLASS,
    INSULIN_SUBGROUP_COLUMNS,
    PEDIATRIC_AGE_BANDS,
)


# ---------------------------------------------------------------------------
# Hypo event detection
# ---------------------------------------------------------------------------

def _compute_hypo_events(spark, cbg_df, group_cols, threshold_start=54, threshold_end=70,
                         consec=3, max_gap_minutes=HYPOGLYCEMIC_EVENT_MAX_GAP_MINUTES):
    """
    Count hypoglycemic events per group using applyInPandas.

    An event begins after `consec` consecutive readings < threshold_start (54 mg/dL).
    An event ends after `consec` consecutive readings >= threshold_end (70 mg/dL):
    at or above, as the issued reports state and the 2017 consensus on continuous
    glucose monitoring has it (NMA decision D51, 2026-12-04; until then a reading
    of exactly 70 did not count toward the end).

    max_gap_minutes: readings separated by more than this are NOT treated as
    consecutive — the run counters reset and any open event is closed, so a
    sensor dropout cannot join readings hours apart into one run. The limit
    is cohort_constants.HYPOGLYCEMIC_EVENT_MAX_GAP_MINUTES in every population
    since 2026-12-04 (NMA decision D43). Until then only mode=ab_days and the
    dose-response episodes applied it, and the transition, stable, override,
    and user-day endpoints counted adjacent rows whatever the time between them.

    Events are detected over all the readings of a group in time order, in
    every mode (NMA decision D47). The gap limit is what keeps a run from
    joining two days of mode=ab_days that are not next to each other.
    """

    # Infer schema from the actual DataFrame types
    group_fields = [cbg_df.schema[c] for c in group_cols]
    schema = StructType(
        group_fields
        + [StructField("hypo_events", IntegerType())]
    )

    def count_events(pdf):
        pdf = pdf.sort_values("cbg_timestamp")
        events = 0
        in_event = False
        streak_below = 0
        streak_above = 0

        gap_limit = pd.Timedelta(minutes=max_gap_minutes)
        prev_ts = None

        for ts, val in zip(pdf["cbg_timestamp"], pdf["cbg_mg_dl"].astype(float)):
            if prev_ts is not None and (ts - prev_ts) > gap_limit:
                # Dropout: the next reading cannot continue a run, and an open
                # event cannot be assumed to have persisted across the gap.
                in_event = False
                streak_below = 0
                streak_above = 0
            prev_ts = ts
            if not in_event:
                if val < threshold_start:
                    streak_below += 1
                    if streak_below >= consec:
                        in_event = True
                        events += 1
                        streak_above = 0
                else:
                    streak_below = 0
            else:
                if val >= threshold_end:
                    streak_above += 1
                    if streak_above >= consec:
                        in_event = False
                        streak_below = 0
                else:
                    streak_above = 0

        row = {c: pdf[c].iloc[0] for c in group_cols}
        row["hypo_events"] = events
        return pd.DataFrame([row])

    return cbg_df.groupby(*group_cols).applyInPandas(count_events, schema=schema)


# ---------------------------------------------------------------------------
# Glycemic endpoints (range metrics + hypo events)
# ---------------------------------------------------------------------------

def compute_glycemic_endpoints(spark, cbg_df, group_cols=None):
    """
    Compute glycemic endpoints (TIR, TBR, TAR, CV, mean glucose) and
    hypoglycemic event counts per group.

    Parameters
    ----------
    spark : SparkSession
    cbg_df : DataFrame
        Must contain `cbg_mg_dl`, `cbg_timestamp`, and all group_cols.
    group_cols : list of str, default ['_userId', 'segment']
        Columns to group by. The range metrics are computed over the
        readings of each group and the hypoglycemic events are detected
        within each group.
    """
    if group_cols is None:
        group_cols = ["_userId", "segment"]

    group_clause = ", ".join(group_cols)

    cbg_df.createOrReplaceTempView("_cbg_input")

    range_endpoints = spark.sql(f"""
        --begin-sql
        SELECT
            {group_clause},
            COUNT(*) AS cbg_count,
            SUM(CASE WHEN cbg_mg_dl < 54 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS tbr_very_low,
            SUM(CASE WHEN cbg_mg_dl < 70 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS tbr,
            SUM(CASE WHEN cbg_mg_dl >= 70 AND cbg_mg_dl <= 180 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS tir,
            SUM(CASE WHEN cbg_mg_dl > 180 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS tar,
            SUM(CASE WHEN cbg_mg_dl > 250 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS tar_very_high,
            AVG(cbg_mg_dl) AS mean_glucose,
            STDDEV(cbg_mg_dl) * 100.0 / AVG(cbg_mg_dl) AS cv
        FROM _cbg_input
        GROUP BY {group_clause}
    ;
    """)

    hypo_events = _compute_hypo_events(spark, cbg_df, group_cols)

    return range_endpoints.join(hypo_events, on=group_cols, how="left").withColumn(
        "hypo_events", F.coalesce(F.col("hypo_events"), F.lit(0))
    )


# ---------------------------------------------------------------------------
# Subgroups of the insulin class analysis
# ---------------------------------------------------------------------------

# The subgroup levels and the key are cohort_constants.INSULIN_GROUP_LEVEL_*,
# AGE_GROUP_LEVEL_*, and INSULIN_SUBGROUP_COLUMNS, which the loaders read too.


def insulin_subgroup_readings(spark, cbg_df):
    """The readings of the dosing days by insulin type, once for every
    subgroup they belong to.

    Reads one row per reading (export_cbg_from_dosing_days.py: the day, the
    dosing strategy, the insulin class and type, and the age band of the day).
    Each reading is written six times: under its class and under its brand,
    and for each of those under its age band, under every age, and, for a day
    in a pediatric band, under the pediatric group. Produces the rows the
    endpoints are grouped on, so that a user's value in a subgroup is computed
    once over the readings of all the user's outcome days in that subgroup and
    the hypoglycemic events are detected over those days. No subgroup is put
    together afterwards from finer ones: an event that runs from a day of one
    brand, or one age band, into the next day of another belongs to the class,
    or to the wider age group, and to neither of the finer subgroups.
    """
    cbg_df.createOrReplaceTempView("_dosing_day_insulin_readings")
    pediatric_bands = ", ".join(f"'{label}'" for label in PEDIATRIC_AGE_BANDS)
    insulin_groups = [(INSULIN_GROUP_LEVEL_CLASS, "insulin_class"), (INSULIN_GROUP_LEVEL_BRAND, "insulin_type")]
    age_groups = [
        (AGE_GROUP_LEVEL_BAND, "age_band", "TRUE"),
        (AGE_GROUP_LEVEL_PEDIATRIC, f"'{AGE_GROUP_PEDIATRIC}'", f"age_band IN ({pediatric_bands})"),
        (AGE_GROUP_LEVEL_ALL, f"'{AGE_GROUP_ALL}'", "TRUE"),
    ]
    selections = [
        f"""
        SELECT _userId, dosing_strategy,
               '{insulin_level}' AS insulin_group_level, {insulin_column} AS insulin_group,
               '{age_level}' AS age_group_level, {age_expression} AS age_group,
               day, cbg_timestamp, cbg_mg_dl
        FROM _dosing_day_insulin_readings
        WHERE {age_condition}"""
        for insulin_level, insulin_column in insulin_groups
        for age_level, age_expression, age_condition in age_groups
    ]
    return spark.sql("\n        UNION ALL".join(selections))


def count_days(spark, cbg_df, group_cols, day_column, count_column):
    """The number of distinct days behind each group's readings."""
    cbg_df.createOrReplaceTempView("_cbg_days_input")
    group_clause = ", ".join(group_cols)
    return spark.sql(f"""
        SELECT {group_clause}, COUNT(DISTINCT {day_column}) AS {count_column}
        FROM _cbg_days_input
        GROUP BY {group_clause}
    """)


# ---------------------------------------------------------------------------
# Mode configuration
# ---------------------------------------------------------------------------

CATALOG = "dev.fda_510k_rwd"

MODE_CONFIG = {
    "transition": {
        "default_input_table": f"{CATALOG}.valid_transition_cbg",
        "default_output_table": f"{CATALOG}.glycemic_endpoints_transition",
        "group_cols": ["_userId", "tb_to_ab_seg1_start", "segment_rank", "segment"],
    },
    "override": {
        "default_input_table": f"{CATALOG}.valid_override_cbg",
        "default_output_table": f"{CATALOG}.glycemic_endpoints_override",
        # Per-activation grain. (_userId, override_time) is the activation
        # identifier; the rest are passthrough — constant within an activation
        # so they don't split groups, just ride through to keep the columns
        # available downstream (aggregate_override_endpoints needs duration
        # for window_hours / hypo rate; the validity and starting-glucose
        # flags are per-activation properties the analysis filters on).
        "group_cols": [
            "_userId", "override_time", "duration", "outcome_window_seconds",
            "overridePreset",
            "brsf", "btl", "bth", "crsf", "issf",
            "segment",
            "is_valid_name_only_seg2",
            "is_valid_name_only_seg3",
            "is_starting_glucose_in_range",
        ],
    },
    "stable": {
        "default_input_table": f"{CATALOG}.stable_autobolus_cbg",
        "default_output_table": f"{CATALOG}.glycemic_endpoints_stable_autobolus",
        "group_cols": ["_userId", "segment"],
    },
    "ab_days": {
        "default_input_table": f"{CATALOG}.ab_day_cbg",
        "default_output_table": f"{CATALOG}.glycemic_endpoints_ab_days",
        # One pooled row per user over all outcome-eligible AB days (PLN
        # IR-1002 §7.4). Hypo events are detected over the user's pooled
        # readings in time order, as in every other mode (NMA decision D47,
        # 2026-12-04; until then they were detected within each day and
        # summed). The gap limit ends a run at a day that is not an outcome
        # day, and a run continues from one outcome day into the next.
        "group_cols": ["_userId"],
    },
    "dosing_days_insulin": {
        "default_input_table": f"{CATALOG}.dosing_day_insulin_cbg",
        "default_output_table": f"{CATALOG}.glycemic_endpoints_dosing_days_insulin",
        # One row per user and subgroup of the insulin class analysis
        # (PLN-RFAI-0001 section 7.5; Test Methods, "Dosing Days by Insulin
        # Type"). The readings are first written once per subgroup they belong
        # to (insulin_subgroup_readings), then pooled per user and subgroup
        # like the outcome days of mode=ab_days, with the hypoglycemic events
        # detected over the subgroup's days in time order. outcome_days is
        # the number of days behind the row, the denominator of the events
        # per day and the count the sensitivity analysis on users with a
        # minimum number of days reads.
        "group_cols": INSULIN_SUBGROUP_COLUMNS,
        "prepare_readings": insulin_subgroup_readings,
        "day_count": ("day", "outcome_days"),
    },
}


def run(spark, mode="transition", input_table=None, output_table=None):
    if mode not in MODE_CONFIG:
        raise ValueError(f"Unknown mode '{mode}'. Valid modes: {sorted(MODE_CONFIG)}")

    cfg = MODE_CONFIG[mode]
    input_table = input_table or cfg["default_input_table"]
    output_table = output_table or cfg["default_output_table"]

    cbg_df = spark.table(input_table)
    if "prepare_readings" in cfg:
        cbg_df = cfg["prepare_readings"](spark, cbg_df)
    endpoints = compute_glycemic_endpoints(
        spark,
        cbg_df,
        group_cols=cfg["group_cols"],
    )
    if "day_count" in cfg:
        day_column, count_column = cfg["day_count"]
        endpoints = endpoints.join(
            count_days(spark, cbg_df, cfg["group_cols"], day_column, count_column),
            on=cfg["group_cols"], how="left")
    endpoints.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(output_table)


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841

    _parser = argparse.ArgumentParser()
    _parser.add_argument("--mode", default="transition")
    _args, _ = _parser.parse_known_args()

    run(spark, mode=_args.mode)