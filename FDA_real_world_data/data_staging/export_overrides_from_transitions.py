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
    ACTIVATION_TAIL_HOURS, CGM_SAMPLE_SECONDS, MATCHED_PRESET_MINIMUM_ACTIVATIONS, MIN_CGM_COVERAGE, setting_mgdl_sql,
)


CATALOG = "dev.fda_510k_rwd"

# Window before override_time to search for the activation's starting CBG.
# Mirrors Analysis 8-3's CBG_LOOKBACK_MINUTES so both analyses use the same
# starting-glucose definition.
STARTING_GLUCOSE_LOOKBACK_MINUTES = 30

# Starting-glucose inclusion thresholds (mg/dL). Analysis-side code reads
# these from analysis/utils/constants.py (STARTING_GLUCOSE_LOW/HIGH); the
# staging defaults below match. Override via run() if they ever diverge.
_STARTING_GLUCOSE_LOW = 70
_STARTING_GLUCOSE_HIGH = 180


def run(
    spark,
    output_table=f"{CATALOG}.overrides_by_segment",
    bddp_table="dev.default.bddp_sample_all_2",
    transition_segments_table=f"{CATALOG}.valid_transition_segments",
    transition_cohort_table=f"{CATALOG}.transition_cohort",
    loop_cbg_table=f"{CATALOG}.loop_cbg",
    starting_glucose_low=_STARTING_GLUCOSE_LOW,
    starting_glucose_high=_STARTING_GLUCOSE_HIGH,
):
    spark.sql(f"""
    --begin-sql
    CREATE OR REPLACE TABLE {output_table} AS

    WITH

    raw_overrides AS (
      SELECT
        _userId,
        TRY_CAST(time_string AS TIMESTAMP) AS override_time,
        CAST(TRY_CAST(time_string AS TIMESTAMP) AS DATE) AS override_day,
        overridePreset,
        basalRateScaleFactor,
        {setting_mgdl_sql('bgTarget:low')} AS bg_target_low,
        {setting_mgdl_sql('bgTarget:high')} AS bg_target_high,
        carbRatioScaleFactor,
        insulinSensitivityScaleFactor,
        TRY_CAST(duration AS BIGINT) AS duration,
        created_timestamp
      FROM {bddp_table}
      WHERE overridePreset IS NOT NULL
        AND TRY_CAST(time_string AS TIMESTAMP) IS NOT NULL
    ),

    ranked_overrides AS (
      SELECT
        *,
        ROW_NUMBER() OVER (
          PARTITION BY _userId, override_time
          -- one record per activation time: the most recently created, then an order on the
          -- record's own values, so that no tie is left to chance (NMA decision D28)
          ORDER BY created_timestamp DESC, overridePreset ASC, duration ASC NULLS LAST,
                   basalRateScaleFactor ASC NULLS LAST, carbRatioScaleFactor ASC NULLS LAST,
                   insulinSensitivityScaleFactor ASC NULLS LAST, bg_target_low ASC NULLS LAST, bg_target_high ASC NULLS LAST
        ) AS rn
      FROM raw_overrides
    ),

    deduped_overrides AS (
      SELECT
        _userId,
        override_time,
        override_day,
        overridePreset,
        basalRateScaleFactor,
        bg_target_low,
        bg_target_high,
        carbRatioScaleFactor,
        insulinSensitivityScaleFactor,
        duration
      FROM ranked_overrides
      WHERE rn = 1
    ),

    -- Split the source duration into two columns:
    --   stated_duration — the duration as the user programmed it, untouched.
    --   duration        — the effective duration: starting a new override ends
    --                     the current one, so this is capped at the gap to the
    --                     user's next override (no next override → the stated
    --                     value stands). A later CTE also clips it to the end
    --                     of the segment window.
    -- NULL programmed duration (indefinite override, or unparseable) stays NULL
    -- in stated_duration only: LEAST skips NULLs, so `duration` falls back to
    -- the gap here (and to the segment-end clip downstream) and is never NULL —
    -- an indefinite override reads as "ran until the next override / window end".
    overrides AS (
      SELECT
        _userId,
        override_time,
        override_day,
        overridePreset,
        basalRateScaleFactor,
        bg_target_low,
        bg_target_high,
        carbRatioScaleFactor,
        insulinSensitivityScaleFactor,
        duration AS stated_duration,
        LEAST(
          duration,
          COALESCE(
            UNIX_TIMESTAMP(
              LEAD(override_time) OVER (
                PARTITION BY _userId ORDER BY override_time
              )
            ) - UNIX_TIMESTAMP(override_time),
            duration
          )
        ) AS duration
      FROM deduped_overrides
    ),

    overrides_with_segments AS (
      SELECT
        t._userId,
        o.override_time,
        o.overridePreset,
        o.basalRateScaleFactor,
        o.bg_target_low,
        o.bg_target_high,
        o.carbRatioScaleFactor,
        o.insulinSensitivityScaleFactor,
        o.stated_duration,

        -- Clip the override's duration to the end of its tagged segment.
        -- Combined with the gap-to-next truncation upstream, this bounds
        -- per-override duration by min(stated, gap_to_next, time_to_segment_end),
        -- so total preset time per user-segment cannot exceed 14 days × 86400s.
        LEAST(
          o.duration,
          CASE
            WHEN o.override_day BETWEEN t.tb_to_ab_seg1_start AND t.tb_to_ab_seg1_end THEN
              UNIX_TIMESTAMP(CAST(DATE_ADD(t.tb_to_ab_seg1_end, 1) AS TIMESTAMP))
                - UNIX_TIMESTAMP(o.override_time)
            WHEN o.override_day BETWEEN t.tb_to_ab_seg2_start AND t.tb_to_ab_seg2_end THEN
              UNIX_TIMESTAMP(CAST(DATE_ADD(t.tb_to_ab_seg2_end, 1) AS TIMESTAMP))
                - UNIX_TIMESTAMP(o.override_time)
            WHEN o.override_day BETWEEN t.tb_to_ab_seg3_start AND t.tb_to_ab_seg3_end THEN
              UNIX_TIMESTAMP(CAST(DATE_ADD(t.tb_to_ab_seg3_end, 1) AS TIMESTAMP))
                - UNIX_TIMESTAMP(o.override_time)
          END
        ) AS duration,

        CASE
          WHEN o.override_day BETWEEN t.tb_to_ab_seg1_start AND t.tb_to_ab_seg1_end THEN 'tb_to_ab_seg1'
          WHEN o.override_day BETWEEN t.tb_to_ab_seg2_start AND t.tb_to_ab_seg2_end THEN 'tb_to_ab_seg2'
          WHEN o.override_day BETWEEN t.tb_to_ab_seg3_start AND t.tb_to_ab_seg3_end THEN 'tb_to_ab_seg3'
        END AS segment,

        -- dosing_mode collapses seg2 and seg3 into a single 'autobolus' label
        -- because both phases are post-transition. Analysis 8-2 uses `segment`
        -- (not `dosing_mode`) when it needs to distinguish the initial vs
        -- second AB period (Tables 8.2b vs 8.2c).
        CASE
          WHEN o.override_day BETWEEN t.tb_to_ab_seg1_start AND t.tb_to_ab_seg1_end THEN 'temp_basal'
          WHEN o.override_day BETWEEN t.tb_to_ab_seg2_start AND t.tb_to_ab_seg2_end THEN 'autobolus'
          WHEN o.override_day BETWEEN t.tb_to_ab_seg3_start AND t.tb_to_ab_seg3_end THEN 'autobolus'
        END AS dosing_mode,

        t.tb_to_ab_seg1_start,
        t.tb_to_ab_seg1_end,
        t.tb_to_ab_seg2_start,
        t.tb_to_ab_seg2_end,
        t.tb_to_ab_seg3_start,
        t.tb_to_ab_seg3_end

      -- The window of each user is the one the comparison of the dosing
      -- strategies analyzes (transition_cohort.in_transition_cohort: the
      -- user's best-ranked window that passes every criterion), so a user's
      -- preset results and comparison results come from the same days
      -- (2026-12-04, NMA decision D40). Until then it was the rank-1 window,
      -- whatever it passed. The window search holds the third period's dates.
      FROM {transition_segments_table} t
      INNER JOIN {transition_cohort_table} w
        ON t._userId = w._userId
       AND t.tb_to_ab_seg1_start = w.tb_to_ab_seg1_start
       AND w.in_transition_cohort
      INNER JOIN overrides o ON t._userId = o._userId
      WHERE o.override_day BETWEEN t.tb_to_ab_seg1_start AND t.tb_to_ab_seg3_end
    ),

    overrides_clean AS (
      SELECT
        *,
        COALESCE(overridePreset, '__none__') AS preset_key,
        COALESCE(TRY_CAST(basalRateScaleFactor AS DOUBLE), -1) AS brsf,
        COALESCE(TRY_CAST(bg_target_low AS DOUBLE), -1) AS btl,
        COALESCE(TRY_CAST(bg_target_high AS DOUBLE), -1) AS bth,
        COALESCE(TRY_CAST(carbRatioScaleFactor AS DOUBLE), -1) AS crsf,
        COALESCE(TRY_CAST(insulinSensitivityScaleFactor AS DOUBLE), -1) AS issf,
        -- The last day of the activation's period, and the length of its
        -- outcome window in seconds: the effective duration plus
        -- {ACTIVATION_TAIL_HOURS} hours, cut at the end of the period (MC,
        -- 2026-12-04: "the time should be cut at the end of the period";
        -- NMA decision D44). Until then the time after an activation could
        -- run past the period by up to {ACTIVATION_TAIL_HOURS} hours. The
        -- glucose selection, the coverage, and the hours of the event rate
        -- all use this one length.
        CASE segment WHEN 'tb_to_ab_seg1' THEN tb_to_ab_seg1_end
                     WHEN 'tb_to_ab_seg2' THEN tb_to_ab_seg2_end
                     ELSE tb_to_ab_seg3_end END AS period_end,
        LEAST(
          duration + {ACTIVATION_TAIL_HOURS} * 3600,
          UNIX_TIMESTAMP(CAST(DATE_ADD(
            CASE segment WHEN 'tb_to_ab_seg1' THEN tb_to_ab_seg1_end
                         WHEN 'tb_to_ab_seg2' THEN tb_to_ab_seg2_end
                         ELSE tb_to_ab_seg3_end END, 1) AS TIMESTAMP))
            - UNIX_TIMESTAMP(override_time)
        ) AS outcome_window_seconds
      FROM overrides_with_segments
      WHERE segment IS NOT NULL
    ),

    -- The plausible readings in each activation's outcome window, the same
    -- window export_cbg_from_overrides.py reads the outcomes from: the
    -- activation to {ACTIVATION_TAIL_HOURS} hours after its end. The cleaned glucose table
    -- holds one reading per five-minute interval. An activation with no
    -- reading has no row here and counts as zero.
    outcome_window_cbg AS (
      SELECT
        o._userId,
        o.override_time,
        COUNT(*) AS outcome_window_readings
      FROM overrides_clean o
      INNER JOIN {loop_cbg_table} c
        ON c._userId = o._userId
       AND c.cbg_timestamp >= o.override_time
       AND c.cbg_timestamp <= o.override_time + o.outcome_window_seconds * INTERVAL '1' SECOND
       AND CAST(c.cbg_timestamp AS DATE) <= o.period_end
       AND c.is_plausible
      GROUP BY o._userId, o.override_time
    ),

    -- Each activation with the coverage of its outcome window: the readings
    -- it holds against the readings its length would hold at one per five
    -- minutes. The presets are matched on the covered activations below.
    overrides_covered AS (
      SELECT
        o.*,
        COALESCE(ow.outcome_window_readings, 0) AS outcome_window_readings,
        FLOOR(o.outcome_window_seconds / {CGM_SAMPLE_SECONDS}) AS outcome_window_expected_readings,
        COALESCE(ow.outcome_window_readings, 0)
          >= {MIN_CGM_COVERAGE} * FLOOR(o.outcome_window_seconds / {CGM_SAMPLE_SECONDS})
          AS passes_outcome_window_coverage
      FROM overrides_clean o
      LEFT JOIN outcome_window_cbg ow
        ON ow._userId = o._userId
        AND ow.override_time = o.override_time
    ),

    config_counts AS (
      SELECT
        _userId, preset_key, segment,
           brsf, btl, bth, crsf, issf,
        COUNT(*) AS n
      FROM overrides_clean
      GROUP BY _userId, preset_key, segment
       , brsf, btl, bth, crsf, issf
    ),

    -- A preset's activations by name in each period: all of them, and those
    -- whose outcome window is covered. A preset is matched across two
    -- periods on the covered ones (coverage before matching, 2026-12-04).
    config_counts_name_only AS (
      SELECT
        _userId, preset_key, segment,
        COUNT(*) AS n,
        SUM(CASE WHEN passes_outcome_window_coverage THEN 1 ELSE 0 END) AS n_covered
      FROM overrides_covered
      GROUP BY _userId, preset_key, segment
    ),

    config_validity_name_only AS (
      SELECT
        _userId, preset_key,
        MAX(CASE WHEN segment = 'tb_to_ab_seg1' THEN n ELSE 0 END) AS n_seg1_name,
        MAX(CASE WHEN segment = 'tb_to_ab_seg2' THEN n ELSE 0 END) AS n_seg2_name,
        MAX(CASE WHEN segment = 'tb_to_ab_seg3' THEN n ELSE 0 END) AS n_seg3_name,
        MAX(CASE WHEN segment = 'tb_to_ab_seg1' THEN n_covered ELSE 0 END) AS n_seg1_name_covered,
        MAX(CASE WHEN segment = 'tb_to_ab_seg2' THEN n_covered ELSE 0 END) AS n_seg2_name_covered,
        MAX(CASE WHEN segment = 'tb_to_ab_seg3' THEN n_covered ELSE 0 END) AS n_seg3_name_covered
      FROM config_counts_name_only
      GROUP BY _userId, preset_key
    ),

    config_validity AS (
      SELECT
        _userId, preset_key,
        brsf, btl, bth, crsf, issf,
        MAX(CASE WHEN segment = 'tb_to_ab_seg1' THEN n ELSE 0 END) AS n_seg1,
        MAX(CASE WHEN segment = 'tb_to_ab_seg2' THEN n ELSE 0 END) AS n_seg2,
        MAX(CASE WHEN segment = 'tb_to_ab_seg3' THEN n ELSE 0 END) AS n_seg3
      FROM config_counts
      GROUP BY _userId, preset_key
        , brsf, btl, bth, crsf, issf
    ),

    -- Starting glucose: the plausible CBG reading closest to (but at or
    -- before) the override activation, within a fixed lookback window
    -- (plausible readings only since 2026-12-03). Activations with no such
    -- reading in the window get starting_glucose = NULL and fail the
    -- in-range check (treated as failed inclusion).
    starting_cbg_ranked AS (
      SELECT
        o._userId,
        o.override_time,
        c.cbg_mg_dl,
        ROW_NUMBER() OVER (
          PARTITION BY o._userId, o.override_time
          ORDER BY c.cbg_timestamp DESC
        ) AS rn
      FROM overrides_clean o
      INNER JOIN {loop_cbg_table} c
        ON c._userId = o._userId
       AND c.cbg_timestamp BETWEEN
             o.override_time - INTERVAL '{STARTING_GLUCOSE_LOOKBACK_MINUTES}' MINUTE
             AND o.override_time
       AND c.is_plausible
    ),

    starting_cbg AS (
      SELECT _userId, override_time, cbg_mg_dl AS starting_glucose
      FROM starting_cbg_ranked
      WHERE rn = 1
    )

    SELECT
      o._userId,
      o.override_time,
      o.segment,
      o.dosing_mode,
      o.overridePreset,
      o.basalRateScaleFactor,
      o.bg_target_low,
      o.bg_target_high,
      o.carbRatioScaleFactor,
      o.insulinSensitivityScaleFactor,
      o.duration,
      o.stated_duration,
      o.tb_to_ab_seg1_start,
      o.tb_to_ab_seg1_end,
      o.tb_to_ab_seg2_start,
      o.tb_to_ab_seg2_end,
      o.tb_to_ab_seg3_start,
      o.tb_to_ab_seg3_end,
      vn.n_seg1_name,
      vn.n_seg2_name,
      vn.n_seg3_name,
      vn.n_seg1_name_covered,
      vn.n_seg2_name_covered,
      vn.n_seg3_name_covered,
      -- A preset is matched by name on its covered activations in each period.
      -- Each AB segment has its own pairing with TB. is_valid_name_only_seg2
      -- gates Analysis 8-2 Table 8.2b (TB vs initial AB); _seg3 gates Table 8.2c
      -- (TB vs second AB). A user can satisfy one and not the other.
      vn.n_seg1_name_covered >= {MATCHED_PRESET_MINIMUM_ACTIVATIONS}
        AND vn.n_seg2_name_covered >= {MATCHED_PRESET_MINIMUM_ACTIVATIONS} AS is_valid_name_only_seg2,
      vn.n_seg1_name_covered >= {MATCHED_PRESET_MINIMUM_ACTIVATIONS}
        AND vn.n_seg3_name_covered >= {MATCHED_PRESET_MINIMUM_ACTIVATIONS} AS is_valid_name_only_seg3,
      v.n_seg1,
      v.n_seg2,
      v.n_seg3,
      v.n_seg1 >= {MATCHED_PRESET_MINIMUM_ACTIVATIONS} AND v.n_seg2 >= {MATCHED_PRESET_MINIMUM_ACTIVATIONS} AS is_valid_full_seg2,
      v.n_seg1 >= {MATCHED_PRESET_MINIMUM_ACTIVATIONS} AND v.n_seg3 >= {MATCHED_PRESET_MINIMUM_ACTIVATIONS} AS is_valid_full_seg3,
      sc.starting_glucose,
      CASE
        WHEN sc.starting_glucose BETWEEN {starting_glucose_low} AND {starting_glucose_high}
          THEN TRUE
        ELSE FALSE
      END AS is_starting_glucose_in_range,
      o.period_end,
      o.outcome_window_seconds,
      o.outcome_window_readings,
      o.outcome_window_expected_readings,
      o.passes_outcome_window_coverage
    FROM overrides_covered o
    JOIN config_validity_name_only vn
      ON o._userId = vn._userId
      AND o.preset_key = vn.preset_key
    JOIN config_validity v
      ON o._userId = v._userId
      AND o.preset_key = v.preset_key
      AND o.brsf = v.brsf
      AND o.btl = v.btl
      AND o.bth = v.bth
      AND o.crsf = v.crsf
      AND o.issf = v.issf
    LEFT JOIN starting_cbg sc
      ON sc._userId = o._userId
      AND sc.override_time = o.override_time
    ORDER BY o._userId, o.override_time
    ;
    """)


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841

    _parser = argparse.ArgumentParser()
    _parser.add_argument("--bddp_table", default="dev.default.bddp_sample_all_2")
    _args, _ = _parser.parse_known_args()

    run(spark, bddp_table=_args.bddp_table)
