"""Shared loaders for the FDA real-world-data analyses.

Since 2026-11-05 (execution plan 2026-10-27, Step 3) every loader reads a
staged cohort table (data_staging/export_transition_cohort.py,
export_transition_activation_cohort.py, export_stable_cohort.py, and the
cohort columns of export_autobolus_durability.py), re-derives the table's
predicate columns from its criterion columns, asserts they agree, and only
then selects the rows the predicate admits and the diagnosis groups asked
for. No loader applies a gate of its own, so an analysis cohort and its flow
table (utils/cohort_flow.py) are counted from the same columns.

Every loader is split in two: a pure `prepare_<population>` that takes the
table as a pandas frame (coerce the numbers, assert, select the rows and the
groups) and is testable without Spark, and `load_<population>`, which reads
the table and hands it to the pure half. The PLN-1008 no-meal-announcement
population (the NMA analyses) is the last section of this module: its
cohort table is one row per user-day, and its analyses run locally off a
CSV snapshot of it as well as on Databricks (since 2026-11-16, when the
NMA's own loader was dissolved here; merge plan step 3).

The thresholds live in data_staging/cohort_constants.py and are re-exported
here for the analyses that print them.
"""

import os
import sys

import numpy as np
import pandas as pd

_HERE = os.path.dirname(os.path.abspath(__file__))
_STAGING_DIR = os.path.normpath(os.path.join(_HERE, "..", "..", "data_staging"))


def analysis_dir():
    """The FDA_real_world_data/analysis/ directory, derived from this module's
    own location so it holds on Databricks too, where a file run from the Run
    button has no __file__ of its own."""
    return os.path.dirname(_HERE)

if _STAGING_DIR not in sys.path:
    sys.path.insert(0, _STAGING_DIR)

from cohort_constants import (  # noqa: E402,F401  (re-exported for the analyses)
    CARB_ENTRY_MAX_GRAMS,
    CARB_ENTRY_MIN_GRAMS,
    DAY_BOUNDARY_SHIFT_HOURS,
    DIAGNOSIS_GROUPS,
    LADA_DIAGNOSIS_GROUPS,
    MATCHED_PRESET_MINIMUM_ACTIVATIONS,
    MAX_LOOP_VERSION_INT,
    MAX_SEG2_END_DATE,
    MIN_AGE_YEARS,
    MIN_CBG_COUNT,
    MIN_CGM_COVERAGE,
    MIN_USER_ELIGIBLE_DAYS,
    PRESET_NEEDS_WITH_NO_FACTOR,
    PRIMARY_DIAGNOSIS_GROUPS,
    SAMPLES_PER_DAY,
    SEGMENT_DAYS,
    TYPE1_DX,
    day_shift_suffix,
    diagnosis_group,
)

# Segment labels for the transition analysis tables
SEG1 = "tb_to_ab_seg1"  # temp basal period
SEG2 = "tb_to_ab_seg2"  # autobolus period

# A window is identified by its user and the first period's start date; an
# activation by its user and time.
SEGMENT_KEY = ["_userId", "tb_to_ab_seg1_start"]
ACTIVATION_KEY = ["_userId", "override_time"]

CATALOG = "dev.fda_510k_rwd"

# A table of the analysis bundle is told from a Spark frame by its type, never by probing an
# attribute: a Spark Connect frame answers any attribute name with a column, and a column
# refuses to be read as true or false (the Databricks run of 2026-11-19 stopped on exactly that).
from utils.local_tables import BundleTable, LocalTables  # noqa: E402
from utils.spark_frames import to_pandas  # noqa: E402

# The cohort tables, by population, with the suffix placeholder for the
# window builds.
TRANSITION_COHORT_TABLE = "transition_cohort{suffix}"
# The two coverage rules of a transition window (data_staging/
# export_transition_cohort.py). "period" is the rule of every analysis: 70% of
# the readings of each 14-day period. "daily" adds that every day of the
# window holds the day floor. The cohort table carries the predicates of both;
# a loader asked for "daily" reads the `_daily` predicate, so the same
# analysis can be run under each rule and its outputs compared (MC,
# 2026-12-03).
PERIOD_COVERAGE = "period"
DAILY_COVERAGE = "daily"
COVERAGE_RULE_PREDICATE_SUFFIX = {PERIOD_COVERAGE: "", DAILY_COVERAGE: "_daily"}
# The three pump-settings rules of a transition window (data_staging/
# export_transition_cohort.py). "within_guardrails" is the rule of every
# analysis: no settings record in effect during the window has a guardrail
# violation, and a window with no settings record in effect passes.
# "no_criterion" does not read the settings, so it admits the windows with a
# violation. "record_required" adds that a settings record is in effect, so it
# leaves out the windows whose settings were never read. The cohort table
# carries the predicates of all three, each with its own best window per user
# (MC, 2026-12-10).
SETTINGS_WITHIN_GUARDRAILS = "within_guardrails"
NO_SETTINGS_CRITERION = "no_criterion"
SETTINGS_RECORD_REQUIRED = "record_required"
SETTINGS_RULE_PREDICATE_SUFFIX = {
    SETTINGS_WITHIN_GUARDRAILS: "",
    NO_SETTINGS_CRITERION: "_no_settings_criterion",
    SETTINGS_RECORD_REQUIRED: "_settings_record_required",
}
# What a window's settings in effect show, for the count every run of the
# comparison reports beside its results.
SETTINGS_STATUS_NO_RECORD = "No settings record in effect"
SETTINGS_STATUS_WITHIN_GUARDRAILS = "Settings in effect within the guardrails"
SETTINGS_STATUS_VIOLATION = "Settings in effect with a guardrail violation"
SETTINGS_STATUSES = [SETTINGS_STATUS_NO_RECORD, SETTINGS_STATUS_WITHIN_GUARDRAILS, SETTINGS_STATUS_VIOLATION]
ACTIVATION_COHORT_TABLE = "transition_activation_cohort{suffix}"
STABLE_COHORT_TABLE = "stable_cohort"
DURABILITY_COHORT_TABLE = "autobolus_durability{suffix}"

# Columns that never coerce to numeric.
_TEXT_COLUMNS = {
    "_userId", "segment", "gender", "diagnosis_group", "overridePreset", "dosing_mode",
    "override_time", "jaeb_pt_id", "tb_to_ab_max_loop_version", "adoption_date",
    "first_day", "last_day", "effective_last_day", "segment_start", "segment_end",
    "first_ab_day",
}


def _coerce_numeric(frame, keep=()):
    """Object columns that hold numbers (Spark decimals, numeric strings) to
    numeric; a column is left alone when any of its values would be lost,
    so labels, dates, timestamps, and identifiers keep their values.

    Spark dates and labels reach pandas as object columns; coercing them
    blindly turned every window's start date and every guardrail group into
    NaN (caught by the Databricks suite on 2026-11-06).
    """
    for column in frame.select_dtypes(include=["object"]).columns:
        if column in _TEXT_COLUMNS or column in keep or column.startswith(("is_", "has_", "in_", "passes_", "no_")):
            continue
        converted = pd.to_numeric(frame[column], errors="coerce")
        lost = converted.isna() & frame[column].notna()
        if lost.any():
            continue
        frame[column] = converted
    return frame


def _select_groups(frame, diagnosis_groups, label):
    """The rows of the diagnosis groups asked for; None keeps every group."""
    assert "diagnosis_group" in frame.columns, f"{label}: no diagnosis_group column"
    if diagnosis_groups is None:
        print(f"  {label}: every diagnosis group kept, {frame['_userId'].nunique()} users")
        return frame
    unknown = sorted(set(diagnosis_groups) - set(DIAGNOSIS_GROUPS))
    assert not unknown, f"unknown diagnosis group(s) {unknown}; known: {DIAGNOSIS_GROUPS}"
    kept = frame[frame["diagnosis_group"].isin(diagnosis_groups)].copy()
    print(f"  {label}: diagnosis groups {tuple(diagnosis_groups)} kept {kept['_userId'].nunique()} users")
    return kept


def as_bool(series):
    """A boolean Series from a staged flag column: True where the value is
    True (or 1), False for False, 0, None, and NaN. Spark booleans reach
    pandas as object columns when they hold NULLs."""
    return series.eq(True)


def _flags(frame, *columns):
    """Boolean Series of the named columns, a missing value read as False."""
    return [as_bool(frame[c]) for c in columns]


def _assert_equal_flags(frame, name, expected, label):
    staged = as_bool(frame[name])
    mismatches = int((staged != expected).sum())
    assert mismatches == 0, (
        f"{label}: the staged {name} disagrees with its criterion columns on {mismatches} row(s); "
        f"re-stage the cohort table before analysing"
    )


def _admit(frame, assert_predicates, predicate, diagnosis_groups, label, unit):
    """The pure half of every loader: coerce the numbers, assert the table's
    staged predicates against its criteria, keep the rows `predicate` admits
    (None keeps every row), and select the diagnosis groups asked for. Takes
    a pandas frame, so a loader's logic runs on a hand-built table without
    Spark."""
    frame = _coerce_numeric(frame)
    assert_predicates(frame, label=label)
    if predicate is not None:
        frame = frame[as_bool(frame[predicate])].copy()
        users = frame["_userId"].nunique()
        tail = "" if unit == "user(s)" else f" for {users} user(s)"
        print(f"  {label}: {predicate} admits {len(frame)} {unit}{tail}")
    return _select_groups(frame, diagnosis_groups, label)


# ---------------------------------------------------------------------------
# Predicate re-derivations: the loader's half of Gate C
# ---------------------------------------------------------------------------

def transition_predicates(frame):
    """Re-derive the transition cohort table's predicates from its criteria."""
    version, age, ep1, ep2, cov1, cov2, day1, day2, clean, has_record, carb1, carb2 = _flags(
        frame, "passes_loop_version_gate", "passes_age_gate", "has_endpoints_seg1",
        "has_endpoints_seg2", "passes_cgm_coverage_seg1", "passes_cgm_coverage_seg2",
        "passes_daily_cgm_coverage_seg1", "passes_daily_cgm_coverage_seg2",
        "no_guardrail_violation_in_effect", "has_settings_record_in_effect",
        "has_carb_data_seg1", "has_carb_data_seg2",
    )
    rank = pd.to_numeric(frame["segment_rank"], errors="coerce")
    passes_without_settings = version & age & ep1 & ep2 & cov1 & cov2
    passes_window = passes_without_settings & clean
    passes_window_daily = passes_window & day1 & day2
    passes_window_record_required = passes_window & has_record

    def best_among(passing):
        # The best window per user among those passing: the lowest rank, the
        # earliest start on a tie (the staging orders the same way).
        order = frame.assign(_rank=rank).loc[passing]
        order = order.sort_values(["_userId", "_rank", "tb_to_ab_seg1_start"])
        best_index = order.groupby("_userId", sort=False).head(1).index
        return pd.Series(frame.index.isin(best_index), index=frame.index)

    is_best = best_among(passes_window)
    is_best_daily = best_among(passes_window_daily)
    is_best_without_settings = best_among(passes_without_settings)
    is_best_record_required = best_among(passes_window_record_required)
    return pd.DataFrame({
        "passes_window_criteria": passes_window,
        "is_best_window": is_best,
        "in_transition_cohort": passes_window & is_best,
        "in_carb_cohort": passes_window & is_best & carb1 & carb2,
        "passes_window_criteria_daily": passes_window_daily,
        "is_best_window_daily": is_best_daily,
        "in_transition_cohort_daily": passes_window_daily & is_best_daily,
        "in_carb_cohort_daily": passes_window_daily & is_best_daily & carb1 & carb2,
        "passes_window_criteria_no_settings_criterion": passes_without_settings,
        "is_best_window_no_settings_criterion": is_best_without_settings,
        "in_transition_cohort_no_settings_criterion": passes_without_settings & is_best_without_settings,
        "passes_window_criteria_settings_record_required": passes_window_record_required,
        "is_best_window_settings_record_required": is_best_record_required,
        "in_transition_cohort_settings_record_required": passes_window_record_required & is_best_record_required,
    })


def settings_status(frame):
    """What each window's pump settings in effect show: no record, records with no guardrail
    violation, or a record with one. Reads the cohort table's evidence columns."""
    records = pd.to_numeric(frame["settings_records_in_effect"], errors="coerce").fillna(0)
    violations = pd.to_numeric(frame["guardrail_violations_in_effect"], errors="coerce").fillna(0)
    status = pd.Series(SETTINGS_STATUS_WITHIN_GUARDRAILS, index=frame.index)
    status[records == 0] = SETTINGS_STATUS_NO_RECORD
    status[violations > 0] = SETTINGS_STATUS_VIOLATION
    return status


def assert_transition_predicates(frame, label="transition cohort"):
    expected = transition_predicates(frame)
    for name in expected.columns:
        _assert_equal_flags(frame, name, expected[name], label)
    print(f"  {label}: predicates reproduced on {len(frame)} window(s)")


def activation_predicates(frame):
    window, p1, p2, p3, glucose, covered, v2, v3 = _flags(
        frame, "window_in_transition_cohort", "is_in_period_seg1", "is_in_period_seg2",
        "is_in_period_seg3", "is_starting_glucose_in_range", "passes_outcome_window_coverage",
        "is_valid_name_only_seg2", "is_valid_name_only_seg3",
    )
    return pd.DataFrame({
        "in_activation_cohort": window,
        "in_duration_cohort": window & (p1 | p2),
        "in_paired_outcome_cohort_seg2": window & (p1 | p2) & glucose & covered & v2,
        "in_paired_outcome_cohort_seg3": window & (p1 | p3) & glucose & covered & v3,
    })


def assert_activation_predicates(frame, label="activation cohort"):
    expected = activation_predicates(frame)
    for name in expected.columns:
        _assert_equal_flags(frame, name, expected[name], label)
    print(f"  {label}: predicates reproduced on {len(frame)} activation(s)")


def stable_predicates(frame):
    version, endpoints, coverage, age, settings, jaeb = _flags(
        frame, "passes_loop_version_gate", "has_endpoints", "passes_cgm_coverage", "passes_age_gate",
        "no_guardrail_violation_in_effect", "is_jaeb_linked",
    )
    return pd.DataFrame({
        "in_stable_cohort": version & endpoints & coverage & age & settings,
        "in_jaeb_cohort": version & endpoints & coverage & age & settings & jaeb,
    })


def assert_stable_predicates(frame, label="stable cohort"):
    expected = stable_predicates(frame)
    for name in expected.columns:
        _assert_equal_flags(frame, name, expected[name], label)
    print(f"  {label}: predicates reproduced on {len(frame)} segment(s)")


def durability_predicates(frame):
    adopted, followup, final, age, jaeb = _flags(
        frame, "is_adopted", "has_min_followup", "has_final_coverage", "is_age_eligible",
        "is_jaeb_linked",
    )
    return pd.DataFrame({
        "in_durability_cohort": adopted & followup & final & age,
        "in_jaeb_cohort": adopted & followup & final & age & jaeb,
    })


def assert_durability_predicates(frame, label="durability cohort"):
    expected = durability_predicates(frame)
    for name in expected.columns:
        _assert_equal_flags(frame, name, expected[name], label)
    print(f"  {label}: predicates reproduced on {len(frame)} user(s)")


# ---------------------------------------------------------------------------
# The transition population (6-3a, 8-1, 8-5, 8-8; the segment cohort of
# 8-2, 8-3, 8-4, IR-1, IR-6, IR-6B)
# ---------------------------------------------------------------------------

def load_transition_cohort(spark, suffix="", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                           predicate="in_transition_cohort"):
    """The windows a predicate admits, as pandas, every column of the cohort
    table. `predicate` is one of the table's predicate columns
    (in_transition_cohort, in_carb_cohort, or None for
    every window). The whole table is read first so the best-window rule can
    be re-derived across each user's windows."""
    table = f"{CATALOG}.{TRANSITION_COHORT_TABLE.format(suffix=suffix)}"
    return prepare_transition_cohort(to_pandas(spark.table(table)), predicate, diagnosis_groups, label=table)


def prepare_transition_cohort(frame, predicate="in_transition_cohort", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                              label="transition cohort"):
    """The pure half of load_transition_cohort, on the cohort table as a frame."""
    return _admit(frame, assert_transition_predicates, predicate, diagnosis_groups, label, "window(s)")


def load_transition_endpoints(spark, suffix="", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                              coverage_rule=PERIOD_COVERAGE, settings_rule=SETTINGS_WITHIN_GUARDRAILS):
    """Glycemic endpoints of the transition cohort, one row per user, the two
    periods side by side (`_seg1` and `_seg2` suffixes), with the window's
    rank, demographics, and diagnosis group from the cohort table.

    The cohort is `transition_cohort{suffix}.in_transition_cohort`, the
    diagnosis groups asked for (the primary cohort by default, None for every
    group). `coverage_rule` DAILY_COVERAGE reads `in_transition_cohort_daily`
    in its place: the windows whose every day holds the day floor, each user's
    best among those. `settings_rule` NO_SETTINGS_CRITERION or
    SETTINGS_RECORD_REQUIRED reads the cohort of that pump-settings rule in its
    place. One rule is changed at a time: the cohort table carries no cohort
    of the per-day rule under another settings rule.
    """
    assert coverage_rule == PERIOD_COVERAGE or settings_rule == SETTINGS_WITHIN_GUARDRAILS, (
        f"coverage_rule {coverage_rule!r} with settings_rule {settings_rule!r}: "
        f"the cohort table carries one changed rule at a time"
    )
    predicate = ("in_transition_cohort" + COVERAGE_RULE_PREDICATE_SUFFIX[coverage_rule]
                 + SETTINGS_RULE_PREDICATE_SUFFIX[settings_rule])
    cohort = load_transition_cohort(spark, suffix=suffix, diagnosis_groups=diagnosis_groups,
                                    predicate=predicate)
    endpoints_table = f"{CATALOG}.glycemic_endpoints_transition{suffix}"
    endpoints = to_pandas(spark.table(endpoints_table))
    endpoints = _coerce_numeric(endpoints)
    keys = cohort[SEGMENT_KEY].drop_duplicates()
    endpoints = endpoints.merge(keys, on=SEGMENT_KEY, how="inner")

    seg1 = endpoints[endpoints["segment"] == SEG1].set_index(SEGMENT_KEY).add_suffix("_seg1")
    seg2 = endpoints[endpoints["segment"] == SEG2].set_index(SEGMENT_KEY).add_suffix("_seg2")
    wide = seg1.join(seg2, how="inner").reset_index()
    wide = wide.drop(columns=["segment_seg1", "segment_seg2"], errors="ignore")
    assert len(wide) == len(keys), (
        f"{endpoints_table}: {len(keys)} cohort window(s) but {len(wide)} with both periods' "
        f"endpoints; the cohort table and the endpoints table are out of step"
    )

    window_columns = SEGMENT_KEY + [
        "tb_to_ab_seg2_end", "segment_rank", "tb_to_ab_segment_score",
        "tb_to_ab_max_loop_version", "tb_to_ab_max_loop_version_int",
        "tb_to_ab_age_years", "tb_to_ab_years_lwd", "gender",
        "diagnosis_group", "is_primary_diagnosis",
        "has_carb_data_seg1", "has_carb_data_seg2", "in_carb_cohort",
        "days_covered_seg1", "days_covered_seg2",
        "in_transition_cohort", "in_transition_cohort_daily",
        "settings_records_in_effect", "guardrail_violations_in_effect", "has_settings_record_in_effect",
        "in_transition_cohort_no_settings_criterion", "in_transition_cohort_settings_record_required",
    ]
    wide = wide.merge(cohort[window_columns], on=SEGMENT_KEY, how="inner")
    assert wide["_userId"].is_unique, "the transition cohort is not one window per user"
    print(f"  Transition cohort: {len(wide)} user(s) with both periods' endpoints")
    return wide


def load_allowed_transition_segments(spark, suffix="", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS):
    """The windows of the preset analyses, which since 2026-12-04 are the windows of the
    comparison (`in_transition_cohort`: a user's best-ranked window that passes every criterion), as
    a Spark DataFrame of (`_userId`, `tb_to_ab_seg1_start`) for the analyses
    that join activations in Spark (IR-6, IR-6B)."""
    cohort = load_transition_cohort(spark, suffix=suffix, diagnosis_groups=diagnosis_groups,
                                    predicate="in_transition_cohort")
    # An explicit schema: an empty selection (no window in the groups asked
    # for) has no rows to infer one from.
    return spark.createDataFrame(cohort[SEGMENT_KEY], schema="_userId STRING, tb_to_ab_seg1_start DATE")


# ---------------------------------------------------------------------------
# The preset-activation population (8-2, 8-3, 8-4, IR-1)
# ---------------------------------------------------------------------------

def load_activation_cohort(spark, suffix="", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                           predicate="in_activation_cohort"):
    """The activations a predicate admits, with every column of
    overrides_by_segment joined back on the activation key.

    `predicate` is one of in_activation_cohort (IR-1), in_duration_cohort
    (8-4), in_paired_outcome_cohort_seg2 (8-2 Table 8.2b, 8-3), or
    in_paired_outcome_cohort_seg3 (8-2 Table 8.2c); None keeps every
    activation of a rank-1 window.
    """
    table = f"{CATALOG}.{ACTIVATION_COHORT_TABLE.format(suffix=suffix)}"
    flags = prepare_activation_cohort(to_pandas(spark.table(table)), predicate, diagnosis_groups, label=table)

    overrides = to_pandas(spark.table(f"{CATALOG}.overrides_by_segment{suffix}"))
    overrides = overrides.drop(columns=[c for c in overrides.columns
                                        if c in flags.columns and c not in ACTIVATION_KEY])
    merged = flags.merge(overrides, on=ACTIVATION_KEY, how="inner")
    assert len(merged) == len(flags), (
        f"{table}: {len(flags)} activation(s) but {len(merged)} found in overrides_by_segment{suffix}"
    )
    return _coerce_numeric(merged)


def prepare_activation_cohort(frame, predicate="in_activation_cohort", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                              label="activation cohort"):
    """The pure half of load_activation_cohort, on the cohort table as a frame."""
    return _admit(frame, assert_activation_predicates, predicate, diagnosis_groups, label, "activation(s)")


def prepare_override_activations(frame, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS, label="activation cohort"):
    """The pure half of load_override_endpoints: the activations of the preset
    cohort's windows with a starting glucose in range and glucose coverage of
    the outcome window, any period."""
    frame = _coerce_numeric(frame)
    assert_activation_predicates(frame, label=label)
    window, glucose, covered = _flags(frame, "window_in_transition_cohort", "is_starting_glucose_in_range",
                                      "passes_outcome_window_coverage")
    frame = frame[window & glucose & covered].copy()
    print(f"  {label}: window in the transition cohort, starting glucose in range, and outcome window covered admits "
          f"{len(frame)} activation(s) for {frame['_userId'].nunique()} user(s)")
    return _select_groups(frame, diagnosis_groups, label)


def load_override_endpoints(spark, suffix="", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS):
    """Per-activation glycemic endpoints for analysis 8-2: the activations of
    the transition cohort's windows with a starting glucose in range, any period,
    joined to glycemic_endpoints_override on the activation key. The
    name-only validity and the period pairing are applied by
    `aggregate_override_endpoints`, since the second and third periods have
    their own validity flags.

    Returns one row per activation with `window_hours` (the preset duration
    plus a 2-hour tail).
    """
    table = f"{CATALOG}.{ACTIVATION_COHORT_TABLE.format(suffix=suffix)}"
    every_activation = to_pandas(spark.table(table))
    flags = prepare_override_activations(every_activation.copy(), diagnosis_groups, label=table)

    endpoints = to_pandas(spark.table(f"{CATALOG}.glycemic_endpoints_override{suffix}"))
    # The stricter match is counted before the starting-glucose selection, as the staged
    # match by name is: over the covered activations of the cohort's windows.
    strict_match = name_and_parameter_match(every_activation, endpoints)
    endpoints = endpoints.drop(columns=[c for c in endpoints.columns
                                        if c in flags.columns and c not in ACTIVATION_KEY])
    merged = flags.merge(endpoints, on=ACTIVATION_KEY, how="inner")
    merged = merged.merge(strict_match, on=ACTIVATION_KEY, how="left")
    for column in NAME_AND_PARAMETER_MATCH_COLUMNS.values():
        merged[column] = merged[column].eq(True)
    merged = _coerce_numeric(merged)
    print(f"  {len(merged)} activation(s) carry glycemic endpoints")

    # Per-activation exposure window in hours: the effective duration plus the
    # time after it, cut at the end of the period, whatever glucose data it
    # holds. Staged with the activation (export_overrides_from_transitions.py,
    # outcome_window_seconds) since 2026-12-04; until then the duration plus
    # two hours, written out here.
    merged["window_hours"] = pd.to_numeric(merged["outcome_window_seconds"], errors="coerce") / 3600.0
    return merged


_ENDPOINT_AVG_COLS = (
    "tbr_very_low", "tbr", "tir", "tar", "tar_very_high",
    "mean_glucose", "cv",
)
_GRAIN_COLS = {
    "name":   ["overridePreset"],
    "config": ["overridePreset", "brsf", "btl", "bth", "crsf", "issf"],
}

# The two ways a preset is matched across the temp-basal period and an autobolus period.
MATCH_BY_NAME = "name"
MATCH_BY_NAME_AND_PARAMETERS = "name_and_parameters"
NAME_MATCH_COLUMNS = {"tb_to_ab_seg2": "is_valid_name_only_seg2", "tb_to_ab_seg3": "is_valid_name_only_seg3"}
NAME_AND_PARAMETER_MATCH_COLUMNS = {"tb_to_ab_seg2": "is_valid_name_and_parameters_seg2",
                                    "tb_to_ab_seg3": "is_valid_name_and_parameters_seg3"}


def name_and_parameter_match(activations, endpoints):
    """The stricter match of a preset across two periods (Test Methods Section 11.9; NMA
    decision D55): a preset is its name with its glucose target range and its three scale
    factors, and it is matched across the temp-basal period and an autobolus period when
    each holds at least MATCHED_PRESET_MINIMUM_ACTIVATIONS of the user's activations of it
    with a covered outcome window. The staged match by name counts the same activations
    (export_overrides_from_transitions.py, n_seg*_name_covered).

    `activations` is the activation cohort table as a frame, every activation;
    `endpoints` the per-activation endpoints, which carry the parameters. Returns one
    row per activation of the cohort's windows that has endpoints, with the two flags
    of NAME_AND_PARAMETER_MATCH_COLUMNS.
    """
    window, covered = _flags(activations, "window_in_transition_cohort", "passes_outcome_window_coverage")
    preset = ["_userId"] + _GRAIN_COLS["config"]
    parameters = endpoints[ACTIVATION_KEY + _GRAIN_COLS["config"]].copy()
    # One numeric type for each parameter, so that a parameter no activation sets (a column
    # of missing values) groups as a value of its own, like any other.
    for column in _GRAIN_COLS["config"][1:]:
        parameters[column] = pd.to_numeric(parameters[column], errors="coerce").astype(float)
    in_window = (activations.loc[window, ACTIVATION_KEY + ["segment"]].assign(is_covered=covered[window])
                 .merge(parameters, on=ACTIVATION_KEY, how="inner"))
    # Covered activations of the preset in each period, written on every activation of the preset.
    covered_in = {}
    for segment in ("tb_to_ab_seg1",) + tuple(NAME_AND_PARAMETER_MATCH_COLUMNS):
        counted = (in_window["is_covered"] & (in_window["segment"] == segment)).astype(int)
        covered_in[segment] = counted.groupby([in_window[column] for column in preset], dropna=False).transform("sum")
    for segment, column in NAME_AND_PARAMETER_MATCH_COLUMNS.items():
        in_window[column] = ((covered_in["tb_to_ab_seg1"] >= MATCHED_PRESET_MINIMUM_ACTIVATIONS)
                             & (covered_in[segment] >= MATCHED_PRESET_MINIMUM_ACTIVATIONS))
    return in_window[ACTIVATION_KEY + list(NAME_AND_PARAMETER_MATCH_COLUMNS.values())]


def aggregate_override_endpoints(
    activations: pd.DataFrame,
    ab_segment: str,
    grain: str,
    match: str = MATCH_BY_NAME,
) -> pd.DataFrame:
    """
    Average per-activation endpoints up to the requested grain and return
    a wide DataFrame pairing temp_basal with the requested AB segment.

    `match` selects the activations: those of a preset matched by name (the
    staged is_valid_name_only_* flags, the primary comparison), or by name
    and parameters (name_and_parameter_match, the sensitivity of Test Methods
    Section 11.9, which is reported at the "config" grain).

    Parameters
    ----------
    activations : pd.DataFrame
        Per-activation rows from `load_override_endpoints`.
    ab_segment : {"tb_to_ab_seg2", "tb_to_ab_seg3"}
        Which AB segment to pair with TB. Selects the matching
        `is_valid_name_only_*` validity column.
    grain : {"name", "config"}
        "name"   → (user, overridePreset)
        "config" → (user, overridePreset, brsf, btl, bth, crsf, issf)

    Aggregation rules (per the analysis plan):
    - Range and shape endpoints (TIR / TBR / TAR / mean / CV): unweighted
      mean across activations within the group.
    - Hypo events: total events ÷ total exposure hours → events/hour.
    - activation_count: number of activations contributing to the group.

    The returned DataFrame has one row per (user, grain_key) with `_seg1`
    (TB) and `_seg2` (the requested AB segment) suffixed columns; `_seg2`
    is used in the suffix regardless of which AB segment was requested so
    downstream code (paired stats, plotting) doesn't need to know.
    """
    if grain not in _GRAIN_COLS:
        raise ValueError(f"grain must be 'name' or 'config', got {grain!r}")
    if ab_segment not in ("tb_to_ab_seg2", "tb_to_ab_seg3"):
        raise ValueError(f"ab_segment must be 'tb_to_ab_seg2' or 'tb_to_ab_seg3', got {ab_segment!r}")

    if match not in (MATCH_BY_NAME, MATCH_BY_NAME_AND_PARAMETERS):
        raise ValueError(f"match must be {MATCH_BY_NAME!r} or {MATCH_BY_NAME_AND_PARAMETERS!r}, got {match!r}")
    if match == MATCH_BY_NAME_AND_PARAMETERS and grain != "config":
        raise ValueError("a preset matched on its name and parameters is reported at the 'config' grain")
    valid_col = (NAME_MATCH_COLUMNS if match == MATCH_BY_NAME else NAME_AND_PARAMETER_MATCH_COLUMNS)[ab_segment]
    df = activations[activations[valid_col] == True].copy()  # noqa: E712
    df = df[df["segment"].isin(["tb_to_ab_seg1", ab_segment])].copy()

    grain_cols = _GRAIN_COLS[grain]
    group_cols = ["_userId"] + grain_cols + ["segment"]

    agg_spec = {col: "mean" for col in _ENDPOINT_AVG_COLS}
    agg_spec["hypo_events"] = "sum"
    agg_spec["window_hours"] = "sum"

    aggregated = df.groupby(group_cols, as_index=False).agg(agg_spec)
    sizes = (
        df.groupby(group_cols, as_index=False)
        .size()
        .rename(columns={"size": "activation_count"})
    )
    aggregated = aggregated.merge(sizes, on=group_cols, how="left")
    # Hypo rate per hour of preset exposure (window = duration + 2h tail).
    aggregated["hypo_rate"] = (
        aggregated["hypo_events"] / aggregated["window_hours"]
    ).where(aggregated["window_hours"] > 0)

    # Pivot to wide on segment.
    index_cols = ["_userId"] + grain_cols
    seg1 = (aggregated[aggregated["segment"] == "tb_to_ab_seg1"]
            .set_index(index_cols).drop(columns=["segment"]).add_suffix("_seg1"))
    seg2 = (aggregated[aggregated["segment"] == ab_segment]
            .set_index(index_cols).drop(columns=["segment"]).add_suffix("_seg2"))
    wide = seg1.join(seg2, how="inner").reset_index()
    return wide


# ---------------------------------------------------------------------------
# The stable-autobolus population (8-6) and the durability population (8-7)
# ---------------------------------------------------------------------------

def load_stable_cohort(spark, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS, predicate="in_stable_cohort"):
    """The stable segments a predicate admits (in_stable_cohort, or
    in_jaeb_cohort for the socioeconomic hand-off), one row per user, with
    the segment's glycemic endpoints joined on."""
    table = f"{CATALOG}.{STABLE_COHORT_TABLE}"
    frame = prepare_stable_cohort(to_pandas(spark.table(table)), predicate, diagnosis_groups, label=table)

    endpoints = to_pandas(spark.table(f"{CATALOG}.glycemic_endpoints_stable_autobolus"))
    endpoints = _coerce_numeric(endpoints).drop(columns=["segment", "cbg_count"], errors="ignore")
    merged = frame.merge(endpoints, on="_userId", how="left")
    assert merged["_userId"].is_unique, "the stable cohort is not one segment per user"
    return merged


def prepare_stable_cohort(frame, predicate="in_stable_cohort", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                          label="stable cohort"):
    """The pure half of load_stable_cohort, before the endpoints join."""
    return _admit(frame, assert_stable_predicates, predicate, diagnosis_groups, label, "user(s)")


def prepare_durability_cohort(frame, predicate="in_durability_cohort", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                              label="durability cohort"):
    """The pure half of load_durability_cohort."""
    return _admit(frame, assert_durability_predicates, predicate, diagnosis_groups, label, "user(s)")


def load_durability_cohort(spark, table_suffix="", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                           predicate="in_durability_cohort"):
    """The users a predicate admits from autobolus_durability{table_suffix}
    (in_durability_cohort for Table 8.7a and the curves, in_jaeb_cohort for
    the hand-off), with every column of the table."""
    table = f"{CATALOG}.{DURABILITY_COHORT_TABLE.format(suffix=table_suffix)}"
    return prepare_durability_cohort(to_pandas(spark.table(table)), predicate, diagnosis_groups, label=table)


# ---------------------------------------------------------------------------
# The interactive-review populations (2026-11-05): the autobolus-day
# population of IR-1002, the extreme-preset population of IR-6, and the
# dose-response episodes of IR-6B
# ---------------------------------------------------------------------------

AB_DAY_COHORT_TABLE = "ab_day_cohort"
GUARDRAIL_GROUPS_TABLE = "user_guardrail_groups"
GUARDRAIL_FLAGS_TABLE = "override_guardrail_flags"
EXTREME_PRESET_COHORT_TABLE = "extreme_preset_cohort"
EXTREME_PRESET_ACTIVATIONS_TABLE = "extreme_preset_activations"
DOSE_RESPONSE_CANDIDATES_TABLE = "dose_response_candidates"
DOSE_RESPONSE_EPISODES_TABLE = "dose_response_episodes"

# The columns of the day table a flow or a count needs; the table is one
# row per user-day, so the loaders read these unless asked for more.
AB_DAY_FLAG_COLUMNS = [
    "_userId", "day", "diagnosis_group", "is_primary_diagnosis", "is_ab_day",
    "is_version_eligible", "is_age_eligible", "is_settings_within_guardrails", "cbg_day_count", "is_coverage_ok",
    "is_eligible_ab_day", "is_outcome_day", "first_eligible_ab_day",
]


def ab_day_predicates(frame):
    ab, version, age, settings, coverage = _flags(frame, "is_ab_day", "is_version_eligible", "is_age_eligible",
                                                  "is_settings_within_guardrails", "is_coverage_ok")
    eligible = ab & version & age & settings
    return pd.DataFrame({"is_eligible_ab_day": eligible, "is_outcome_day": eligible & coverage})


def assert_ab_day_predicates(frame, label="autobolus-day cohort"):
    expected = ab_day_predicates(frame)
    for name in expected.columns:
        _assert_equal_flags(frame, name, expected[name], label)
    print(f"  {label}: predicates reproduced on {len(frame)} user-day(s)")


def load_ab_day_cohort(spark, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS, predicate="is_outcome_day",
                       columns=AB_DAY_FLAG_COLUMNS):
    """The user-days a predicate admits from ab_day_cohort (is_outcome_day
    for the IR-2 outcome days, is_eligible_ab_day for the IR-3 rate basis,
    None for every day), the flag columns by default."""
    table = f"{CATALOG}.{AB_DAY_COHORT_TABLE}"
    frame = spark.table(table)
    if columns is not None:
        frame = frame.select(*columns)
    return prepare_ab_day_cohort(to_pandas(frame), predicate, diagnosis_groups, label=table)


def prepare_ab_day_cohort(frame, predicate="is_outcome_day", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                          label="autobolus-day cohort"):
    """The pure half of load_ab_day_cohort."""
    return _admit(frame, assert_ab_day_predicates, predicate, diagnosis_groups, label, "user-day(s)")


GUARDRAIL_GROUP_LABELS = ("never_preset", "compliant", "p_only", "m_only", "both")


def guardrail_group_predicates(frame):
    """The five-group label re-derived from the counts and flags it summarises."""
    ever_p, ever_m = _flags(frame, "ever_p", "ever_m")
    qualifying = pd.to_numeric(frame["n_qualifying_activations"], errors="coerce").fillna(0)
    label = pd.Series("both", index=frame.index)
    label[ever_p & ~ever_m] = "p_only"
    label[~ever_p & ever_m] = "m_only"
    label[~ever_p & ~ever_m] = "compliant"
    label[qualifying == 0] = "never_preset"
    return pd.DataFrame({"guardrail_group": label})


def assert_guardrail_group_predicates(frame, label="guardrail groups"):
    expected = guardrail_group_predicates(frame)["guardrail_group"]
    mismatches = int((frame["guardrail_group"].astype(str) != expected).sum())
    assert mismatches == 0, f"{label}: guardrail_group disagrees with its flags on {mismatches} user(s)"
    unknown = sorted(set(frame["guardrail_group"].astype(str)) - set(GUARDRAIL_GROUP_LABELS))
    assert not unknown, f"{label}: unknown guardrail group(s) {unknown}"
    print(f"  {label}: guardrail groups reproduced on {len(frame)} user(s)")


def load_guardrail_group_cohort(spark, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS, predicate="in_outcome_cohort"):
    """The users a predicate admits from user_guardrail_groups: every user
    with an eligible autobolus day (None), or those with an outcome day
    (in_outcome_cohort, the IR-2 population), with their group."""
    table = f"{CATALOG}.{GUARDRAIL_GROUPS_TABLE}"
    return prepare_guardrail_group_cohort(to_pandas(spark.table(table)), predicate, diagnosis_groups, label=table)


def prepare_guardrail_group_cohort(frame, predicate="in_outcome_cohort", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                                   label="guardrail groups"):
    """The pure half of load_guardrail_group_cohort."""
    return _admit(frame, assert_guardrail_group_predicates, predicate, diagnosis_groups, label, "user(s)")


def guardrail_flag_predicates(frame):
    version, after, all_days = _flags(frame, "is_version_eligible", "is_after_first_ab", "is_all_days_ab")
    return pd.DataFrame({
        "is_qualifying": version & after,
        "in_characterization_cohort": version & after & all_days,
    })


def assert_guardrail_flag_predicates(frame, label="guardrail flags"):
    expected = guardrail_flag_predicates(frame)
    for name in expected.columns:
        _assert_equal_flags(frame, name, expected[name], label)
    print(f"  {label}: predicates reproduced on {len(frame)} activation(s)")


def load_guardrail_flags(spark, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS, predicate="is_qualifying"):
    """The activations a predicate admits from override_guardrail_flags
    (is_qualifying for IR-2's checks, in_characterization_cohort for IR-3,
    None for every activation), with the P and M verdicts."""
    table = f"{CATALOG}.{GUARDRAIL_FLAGS_TABLE}"
    return prepare_guardrail_flags(to_pandas(spark.table(table)), predicate, diagnosis_groups, label=table)


def prepare_guardrail_flags(frame, predicate="is_qualifying", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                            label="guardrail flags"):
    """The pure half of load_guardrail_flags."""
    return _admit(frame, assert_guardrail_flag_predicates, predicate, diagnosis_groups, label, "activation(s)")


def extreme_preset_predicates(frame):
    """The IR-6 user-segment predicate: an extreme-preset member with CGM
    that reaches the coverage floor in the segment."""
    member, cgm, coverage = _flags(frame, "any_extreme", "has_cgm", "passes_cgm_coverage")
    return pd.DataFrame({"in_extreme_cohort": member & cgm & coverage})


def assert_extreme_preset_predicates(frame, label="extreme-preset cohort"):
    expected = extreme_preset_predicates(frame)
    for name in expected.columns:
        _assert_equal_flags(frame, name, expected[name], label)
    print(f"  {label}: predicates reproduced on {len(frame)} user-segment(s)")


def load_extreme_preset_cohort(spark, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS, predicate="in_extreme_cohort"):
    """The user-segments a predicate admits from extreme_preset_cohort (IR-6):
    the category memberships, the per-segment active flags and exposure, and
    the whole-segment endpoints."""
    table = f"{CATALOG}.{EXTREME_PRESET_COHORT_TABLE}"
    return prepare_extreme_preset_cohort(to_pandas(spark.table(table)), predicate, diagnosis_groups, label=table)


def prepare_extreme_preset_cohort(frame, predicate="in_extreme_cohort", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                                  label="extreme-preset cohort"):
    """The pure half of load_extreme_preset_cohort."""
    return _admit(frame, assert_extreme_preset_predicates, predicate, diagnosis_groups, label, "user-segment(s)")


def load_extreme_preset_activations(spark, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS):
    """Every preset activation of the transition cohort's windows with
    its extreme-category flags (IR-6's Table IR-6b and exposure)."""
    table = f"{CATALOG}.{EXTREME_PRESET_ACTIVATIONS_TABLE}"
    frame = _coerce_numeric(to_pandas(spark.table(table)))
    return _select_groups(frame, diagnosis_groups, table)


def dose_response_candidate_predicates(frame):
    c1, c2, tb, ab, within = _flags(frame, "in_c1", "in_c2", "is_phase_tb", "is_phase_ab", "is_within_guardrails")
    return pd.DataFrame({
        "in_candidate_pool": (c1 & within) | c2,
        "in_series_C1a": c1 & within & tb,
        "in_series_C1b": c1 & within & ab,
        "in_series_C2": c2,
    })


def assert_dose_response_candidate_predicates(frame, label="dose-response candidates"):
    expected = dose_response_candidate_predicates(frame)
    for name in expected.columns:
        _assert_equal_flags(frame, name, expected[name], label)
    print(f"  {label}: predicates reproduced on {len(frame)} activation(s)")


def dose_response_episode_predicates(frame):
    single, isolated, duration, start, coverage = _flags(
        frame, "pass_single_day", "pass_isolation", "pass_duration", "pass_start_bg", "pass_coverage",
    )
    survivor = single & isolated & duration
    return pd.DataFrame({"is_survivor": survivor, "is_retained": survivor & start & coverage})


def assert_dose_response_episode_predicates(frame, label="dose-response episodes"):
    expected = dose_response_episode_predicates(frame)
    for name in expected.columns:
        _assert_equal_flags(frame, name, expected[name], label)
    print(f"  {label}: predicates reproduced on {len(frame)} episode(s)")


# The timestamp columns of the episode tables travel as strings, as the
# analysis built them before 2026-11-05 (Spark's CAST(timestamp AS STRING)
# writes fractional seconds only when present).
_DOSE_RESPONSE_TIMESTAMP_COLUMNS = ("t0", "window_start", "window_end")


def _dose_response_frame(spark, table):
    rows = spark.table(table)
    # The analysis bundle's export has already written these columns through Spark's CAST
    # (production_runs/export_analysis_bundle.py), so a bundle table is read as it is.
    if not isinstance(rows, BundleTable):
        for column in _DOSE_RESPONSE_TIMESTAMP_COLUMNS + ("override_day",):
            if column in rows.columns:
                rows = rows.withColumn(column, rows[column].cast("string"))
    return _coerce_numeric(to_pandas(rows))


def load_dose_response_candidates(spark, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS, predicate="in_candidate_pool"):
    """Every preset activation with its grain memberships and filters 3 to 5
    (dose_response_candidates, IR-6B); the candidate pool by default."""
    table = f"{CATALOG}.{DOSE_RESPONSE_CANDIDATES_TABLE}"
    return prepare_dose_response_candidates(_dose_response_frame(spark, table), predicate, diagnosis_groups, label=table)


def prepare_dose_response_candidates(frame, predicate="in_candidate_pool", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                                     label="dose-response candidates"):
    """The pure half of load_dose_response_candidates."""
    return _admit(frame, assert_dose_response_candidate_predicates, predicate, diagnosis_groups, label, "activation(s)")


def _as_time(column):
    """A time column as comparable timestamps, whether it arrived as timestamps or as the
    strings Spark's CAST writes (fractional seconds only when present)."""
    return pd.to_datetime(column, format="mixed", utc=True).dt.tz_localize(None)


def load_dose_response_staged_checks(spark):
    """The counts the dose-response analysis ties its own frames to, each from the staged
    tables as they stand, every diagnosis group:

      staged_base            activations the guardrail flags call qualifying on a user whose days are all autobolus days
      activation_base        candidates the candidate table places in the C2 base
      c2_day_violations      pool candidates of C2 whose own day is not an eligible autobolus day
      window_activations_outside_guardrails   activations of the transition windows left out of the
                             transition-window series for being outside the guardrail or the mitigation
      qualifying_marginals   qualifying candidates at or beyond each IR-6 extreme (four counts)

    Computed in pandas from whole tables, so the same code runs on a Spark session and on
    the analysis bundle (they were four SQL statements until 2026-11-19)."""
    flags = _coerce_numeric(to_pandas(spark.table(f"{CATALOG}.{GUARDRAIL_FLAGS_TABLE}")))
    candidates = _dose_response_frame(spark, f"{CATALOG}.{DOSE_RESPONSE_CANDIDATES_TABLE}")
    days = to_pandas(spark.table(f"{CATALOG}.{AB_DAY_COHORT_TABLE}").select("_userId", "day", "is_eligible_ab_day"))

    # one row per user and day, so a duplicated cohort row cannot fan the violation count out
    days = days.assign(day=days["day"].astype(str), eligible=as_bool(days["is_eligible_ab_day"]))
    eligible_days = days.groupby(["_userId", "day"], as_index=False)["eligible"].max()
    in_c2_pool = candidates[as_bool(candidates["in_candidate_pool"]) & as_bool(candidates["in_c2"])]
    with_day = in_c2_pool.assign(day=in_c2_pool["override_day"].astype(str)).merge(eligible_days, on=["_userId", "day"], how="left")

    qualifying = flags.loc[as_bool(flags["is_qualifying"]), ["_userId", "override_time"]]
    qualifying = qualifying.assign(_time=_as_time(qualifying["override_time"]))
    matched = candidates.assign(_time=_as_time(candidates["t0"])).merge(qualifying, on=["_userId", "_time"], how="inner")
    return {
        "staged_base": int((as_bool(flags["is_qualifying"]) & as_bool(flags["is_all_days_ab"])).sum()),
        "activation_base": int(as_bool(candidates["in_c2_base"]).sum()),
        "c2_day_violations": int((~with_day["eligible"].fillna(False).astype(bool)).sum()),
        "window_activations_outside_guardrails": int(
            (as_bool(candidates["in_c1"]) & ~as_bool(candidates["is_within_guardrails"])).sum()),
        "qualifying_marginals": {
            "needs_low": int((matched["needs_fraction"] <= 0.15).sum()),
            "needs_high": int((matched["needs_fraction"] >= 2.00).sum()),
            "target_low_band": int((matched["target_high"] <= 100.0).sum()),
            "target_high_band": int((matched["target_low"] >= 180.0).sum()),
        },
    }


def load_staged_starting_glucose(spark):
    """The starting glucose the preset staging recorded for each C1 episode: one row per
    episode of dose_response_episodes in C1 that the primary build's overrides_by_segment also
    holds, with the episode's own `t0` string and the staged value as `staged_anchor`."""
    episodes = _dose_response_frame(spark, f"{CATALOG}.{DOSE_RESPONSE_EPISODES_TABLE}")
    in_c1 = episodes.loc[as_bool(episodes["in_c1"]), ["_userId", "t0"]]
    in_c1 = in_c1.assign(_time=_as_time(in_c1["t0"]))
    staged = to_pandas(spark.table(f"{CATALOG}.overrides_by_segment").select("_userId", "override_time", "starting_glucose"))
    staged = staged.assign(_time=_as_time(staged["override_time"]),
                           staged_anchor=pd.to_numeric(staged["starting_glucose"], errors="coerce"))
    return staged.merge(in_c1, on=["_userId", "_time"], how="inner")[["_userId", "t0", "staged_anchor"]]


# The columns Figure 8.2b reads of the CGM readings inside preset activations.
OVERRIDE_CBG_TRACE_COLUMNS = ["_userId", "segment", "override_time", "duration", "cbg_timestamp", "cbg_mg_dl"]


def load_override_cbg_traces(spark, users, preset, suffix=""):
    """The CGM readings inside the activations of one preset for a few users (Figure 8.2b):
    rows of valid_override_cbg{suffix} with a valid name-only second-period activation and a
    starting glucose in range. On a Spark session the table is cut to those users and that
    preset on the cluster before it reaches pandas; the analysis bundle already holds only
    the rows that pass the two flags."""
    users = list(users)
    rows = spark.table(f"{CATALOG}.valid_override_cbg{suffix}")
    if not isinstance(rows, BundleTable):
        rows = rows.filter(rows["_userId"].isin(users)).filter(rows["overridePreset"] == preset)
    frame = to_pandas(rows.select(*OVERRIDE_CBG_TRACE_COLUMNS, "overridePreset", "is_valid_name_only_seg2",
                        "is_starting_glucose_in_range", "passes_outcome_window_coverage"))
    keep = (frame["_userId"].isin(users) & (frame["overridePreset"] == preset)
            & as_bool(frame["is_valid_name_only_seg2"]) & as_bool(frame["is_starting_glucose_in_range"])
            & as_bool(frame["passes_outcome_window_coverage"]))
    return frame.loc[keep, OVERRIDE_CBG_TRACE_COLUMNS].reset_index(drop=True)


def load_dose_response_episodes(spark, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS, predicate="is_survivor"):
    """The episodes a predicate admits from dose_response_episodes (IR-6B):
    the filter-5 survivors by default, with their window CGM counts, the
    starting glucose, the hypo events, and filters 6 and 7 as columns."""
    table = f"{CATALOG}.{DOSE_RESPONSE_EPISODES_TABLE}"
    return prepare_dose_response_episodes(_dose_response_frame(spark, table), predicate, diagnosis_groups, label=table)


def prepare_dose_response_episodes(frame, predicate="is_survivor", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                                   label="dose-response episodes"):
    """The pure half of load_dose_response_episodes."""
    return _admit(frame, assert_dose_response_episode_predicates, predicate, diagnosis_groups, label, "episode(s)")


# ---------------------------------------------------------------------------
# The insulin class analysis (PLN-RFAI-0001 §7 and Appendix C; Test Methods,
# "Confirmed Insulin Class"): the dosing days by insulin type, with their
# per-user endpoints by subgroup, and the transition windows by insulin type
# ---------------------------------------------------------------------------

import cohort_constants  # noqa: E402  (the insulin vocabulary and the twins insulin_class and age_band)
from cohort_constants import (  # noqa: E402,F401  (re-exported for the analyses and the flows)
    AGE_BAND_BELOW_MINIMUM,
    AGE_BAND_UNKNOWN,
    AGE_BANDS,
    AGE_GROUP_ALL,
    AGE_GROUP_LEVEL_ALL,
    AGE_GROUP_LEVEL_BAND,
    AGE_GROUP_LEVEL_PEDIATRIC,
    AGE_GROUP_PEDIATRIC,
    BRAND_SEPARATOR,
    DOSING_STRATEGY_AUTOBOLUS,
    DOSING_STRATEGY_TEMP_BASAL,
    INSULIN_BRANDS,
    INSULIN_CLASS_NOT_ON_LABEL,
    INSULIN_CLASS_OF_BRAND,
    INSULIN_CLASS_RAPID_ACTING,
    INSULIN_CLASS_ULTRA_RAPID_ACTING,
    INSULIN_GROUP_LEVEL_BRAND,
    INSULIN_GROUP_LEVEL_CLASS,
    INSULIN_SUBGROUP_COLUMNS,
    PEDIATRIC_AGE_BANDS,
    WINDOW_BRANDS_BOTH_RAPID_ACTING,
    WINDOW_INSULIN_BOTH_RAPID_ACTING,
    WINDOW_INSULIN_MULTIPLE,
    WINDOW_INSULIN_NOT_CONFIRMED,
)

# The cohort tables (data_staging/export_dosing_day_insulin_cohort.py and
# export_transition_insulin_cohort.py) and the endpoints table
# (data_staging/compute_glycemic_endpoints.py, mode dosing_days_insulin).
DOSING_DAY_INSULIN_COHORT_TABLE = "dosing_day_insulin_cohort"
DOSING_DAY_INSULIN_ENDPOINTS_TABLE = "glycemic_endpoints_dosing_days_insulin"
TRANSITION_INSULIN_COHORT_TABLE = "transition_insulin_cohort{suffix}"

# The columns of the dosing-day table the predicates, the flow, and the
# closure check of the endpoints read. The table is one row per Loop user-day,
# so the loader reads these unless asked for more.
DOSING_DAY_INSULIN_COLUMNS = [
    "_userId", "day", "diagnosis_group", "is_primary_diagnosis",
    "is_ab_day", "is_temp_basal_day", "dosing_strategy", "is_dosing_day",
    "is_version_eligible", "is_age_eligible", "is_settings_within_guardrails", "is_eligible_dosing_day",
    "is_coverage_ok", "has_branded_dose", "brand_count", "insulin_type", "insulin_class", "is_single_brand_day",
    "inhaled_doses", "has_inhaled_dose", "loop_version_int", "is_loop_3_day",
    "age_years", "age_band", "in_dosing_day_insulin_cohort",
]

# The derived columns of the two cohort tables that hold a label and not a
# yes-or-no flag; they are compared value for value, a NULL equal to a NULL.
DOSING_DAY_INSULIN_LABEL_COLUMNS = ("dosing_strategy", "insulin_class", "age_band")
TRANSITION_INSULIN_LABEL_COLUMNS = ("window_insulin_type", "insulin_class", "age_band")

# The cohort table's column an insulin group of each level is read from.
INSULIN_GROUP_COLUMN_OF_LEVEL = {INSULIN_GROUP_LEVEL_CLASS: "insulin_class", INSULIN_GROUP_LEVEL_BRAND: "insulin_type"}
AGE_GROUP_LEVELS = (AGE_GROUP_LEVEL_BAND, AGE_GROUP_LEVEL_PEDIATRIC, AGE_GROUP_LEVEL_ALL)
# How many disagreeing subgroup rows a refusal of the endpoints table names.
CLOSURE_ROWS_NAMED = 5
# What stands for a missing subgroup label while the two tables are matched.
_MISSING_SUBGROUP_LABEL = "(missing)"


def _labels(values, index):
    """A Series of labels (text, or None for no label) on `index`."""
    return pd.Series(list(values), index=index, dtype=object)


def _assert_equal_labels(frame, name, expected, label):
    """The label twin of _assert_equal_flags: the staged column equals the
    re-derived one on every row, a missing value equal to a missing value."""
    staged = frame[name]
    both_missing = staged.isna() & expected.isna()
    one_missing = staged.isna() != expected.isna()
    differs = ~both_missing & (one_missing | (staged.astype(str) != expected.astype(str)))
    mismatches = int(differs.sum())
    assert mismatches == 0, (
        f"{label}: the staged {name} disagrees with its criterion columns on {mismatches} row(s); "
        f"re-stage the cohort table before analysing"
    )


def _assert_derived_columns(frame, expected, label_columns, label):
    for name in expected.columns:
        if name in label_columns:
            _assert_equal_labels(frame, name, expected[name], label)
        else:
            _assert_equal_flags(frame, name, expected[name], label)


def _age_bands(age_years, index):
    """cohort_constants.age_band of each age, a missing age read as unknown."""
    ages = pd.to_numeric(age_years, errors="coerce")
    return _labels((cohort_constants.age_band(age) for age in ages), index)


def _insulin_classes(brands, index):
    """cohort_constants.insulin_class of each brand; None for no brand."""
    return _labels((cohort_constants.insulin_class(brand) for brand in brands), index)


def dosing_day_insulin_predicates(frame):
    """Re-derive every derived column of the dosing-day cohort table from its
    criterion columns: the dosing strategy, the dosing day, the eligible
    dosing day, the two brand flags from the brand count, the inhaled-dose
    flag from the day's inhaled doses, the Loop 3 flag from the day's version
    (no version record is not Loop 3), the insulin class and the age band by
    the staging's twins, and the population column, from which a day with an
    inhaled dose is left out (MC, 2026-12-07)."""
    autobolus, temp_basal, version, age, settings, coverage = _flags(
        frame, "is_ab_day", "is_temp_basal_day", "is_version_eligible", "is_age_eligible",
        "is_settings_within_guardrails", "is_coverage_ok",
    )
    brand_count = pd.to_numeric(frame["brand_count"], errors="coerce").fillna(0)
    # An autobolus day is named first, as the staging's CASE names it; a day
    # flagged with both strategies is refused by the assert.
    strategy = _labels([None] * len(frame), frame.index)
    strategy[temp_basal] = DOSING_STRATEGY_TEMP_BASAL
    strategy[autobolus] = DOSING_STRATEGY_AUTOBOLUS
    dosing = autobolus | temp_basal
    eligible = dosing & version & age & settings
    single_brand = brand_count == 1
    inhaled = pd.to_numeric(frame["inhaled_doses"], errors="coerce").fillna(0) > 0
    loop_3 = pd.to_numeric(frame["loop_version_int"], errors="coerce") >= cohort_constants.LOOP_3_MIN_VERSION_INT
    return pd.DataFrame({
        "dosing_strategy": strategy,
        "is_dosing_day": dosing,
        "is_eligible_dosing_day": eligible,
        "has_branded_dose": brand_count > 0,
        "is_single_brand_day": single_brand,
        "has_inhaled_dose": inhaled,
        "is_loop_3_day": loop_3,
        "insulin_class": _insulin_classes(frame["insulin_type"], frame.index),
        "age_band": _age_bands(frame["age_years"], frame.index),
        "in_dosing_day_insulin_cohort": eligible & coverage & single_brand & ~inhaled,
    })


def assert_dosing_day_insulin_predicates(frame, label="dosing days by insulin type"):
    autobolus, temp_basal = _flags(frame, "is_ab_day", "is_temp_basal_day")
    both = int((autobolus & temp_basal).sum())
    assert both == 0, (
        f"{label}: {both} row(s) are flagged both an autobolus day and a temporary-basal day; "
        f"a day has one dosing strategy or none; re-stage the cohort table before analysing"
    )
    _assert_derived_columns(frame, dosing_day_insulin_predicates(frame), DOSING_DAY_INSULIN_LABEL_COLUMNS, label)
    print(f"  {label}: predicates reproduced on {len(frame)} user-day(s)")


def load_dosing_day_insulin_cohort(spark, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                                   predicate="in_dosing_day_insulin_cohort", columns=DOSING_DAY_INSULIN_COLUMNS):
    """The user-days a predicate admits from dosing_day_insulin_cohort
    (in_dosing_day_insulin_cohort for the outcome days of the insulin class
    analysis, None for every day, which the flow counts), the columns of
    DOSING_DAY_INSULIN_COLUMNS by default."""
    table = f"{CATALOG}.{DOSING_DAY_INSULIN_COHORT_TABLE}"
    frame = spark.table(table)
    if columns is not None:
        frame = frame.select(*columns)
    return prepare_dosing_day_insulin_cohort(to_pandas(frame), predicate, diagnosis_groups, label=table)


def prepare_dosing_day_insulin_cohort(frame, predicate="in_dosing_day_insulin_cohort",
                                      diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                                      label="dosing days by insulin type"):
    """The pure half of load_dosing_day_insulin_cohort."""
    return _admit(frame, assert_dosing_day_insulin_predicates, predicate, diagnosis_groups, label, "user-day(s)")


def _subgroup_days(outcome_days):
    """The number of outcome days each user has in each subgroup, counted
    from the cohort table's rows: one row per user and subgroup with a day,
    keyed as the endpoints table is, the count in `cohort_days`. A day counts
    under its class and under its brand, and for each of those under its age
    band, under every age, and, for a day in a pediatric band, under the
    pediatric group (compute_glycemic_endpoints.insulin_subgroup_readings)."""
    is_pediatric = outcome_days["age_band"].isin(PEDIATRIC_AGE_BANDS)
    counts = []
    for insulin_level, insulin_column in INSULIN_GROUP_COLUMN_OF_LEVEL.items():
        for age_level in AGE_GROUP_LEVELS:
            days = outcome_days[is_pediatric] if age_level == AGE_GROUP_LEVEL_PEDIATRIC else outcome_days
            age_group = {AGE_GROUP_LEVEL_BAND: days["age_band"],
                         AGE_GROUP_LEVEL_PEDIATRIC: AGE_GROUP_PEDIATRIC,
                         AGE_GROUP_LEVEL_ALL: AGE_GROUP_ALL}[age_level]
            subgroup = pd.DataFrame({
                "_userId": days["_userId"], "dosing_strategy": days["dosing_strategy"],
                "insulin_group_level": insulin_level, "insulin_group": days[insulin_column],
                "age_group_level": age_level, "age_group": age_group,
            })
            counts.append(_subgroup_key_as_text(subgroup).groupby(INSULIN_SUBGROUP_COLUMNS).size()
                          .rename("cohort_days").reset_index())
    return pd.concat(counts, ignore_index=True)


def _subgroup_key_as_text(frame):
    """The subgroup key columns as text with a missing label spelled out, so
    the two tables match on them whatever types they arrived with."""
    frame = frame.copy()
    for column in INSULIN_SUBGROUP_COLUMNS:
        frame[column] = frame[column].astype(object).where(frame[column].notna(), _MISSING_SUBGROUP_LABEL).astype(str)
    return frame


def prepare_dosing_day_insulin_endpoints(endpoints, outcome_days, label="endpoints of the dosing days by insulin type"):
    """The pure half of load_dosing_day_insulin_endpoints.

    `endpoints` is glycemic_endpoints_dosing_days_insulin as a frame: one row
    per user and subgroup. `outcome_days` is the admitted rows of the cohort
    table (prepare_dosing_day_insulin_cohort with the population predicate):
    one row per outcome day of the diagnosis groups selected.

    Keeps the endpoint rows of the users in `outcome_days`, attaches each
    user's `diagnosis_group`, and checks that the two tables close: the
    `outcome_days` of every endpoint row is the number of that user's days in
    the row's subgroup, and every user and subgroup with a day has an endpoint
    row. A disagreement raises and names the first subgroups, never a user.
    """
    assert as_bool(outcome_days["in_dosing_day_insulin_cohort"]).all(), (
        f"{label}: the outcome days handed over hold a day outside the population; "
        f"pass the rows in_dosing_day_insulin_cohort admits"
    )
    assert not outcome_days.duplicated(["_userId", "day"]).any(), f"{label}: a user-day is on more than one row of the outcome days"
    groups = outcome_days[["_userId", "diagnosis_group"]].drop_duplicates()
    assert groups["_userId"].is_unique, f"{label}: a user of the outcome days has more than one diagnosis group"

    # Read: the endpoints table. Do: keep the rows of the users with an
    # outcome day in the diagnosis groups selected, and attach the group.
    endpoints = _coerce_numeric(endpoints.copy(), keep=INSULIN_SUBGROUP_COLUMNS)
    kept = endpoints.merge(groups, on="_userId", how="inner")
    assert not _subgroup_key_as_text(kept).duplicated(INSULIN_SUBGROUP_COLUMNS).any(), (
        f"{label}: a user and subgroup is on more than one row of the endpoints table"
    )

    # Do: match every endpoint row to the days counted from the cohort table,
    # both ways. A row of one table with none in the other counts zero days there.
    endpoint_days = _subgroup_key_as_text(kept)[INSULIN_SUBGROUP_COLUMNS].assign(
        endpoint_days=pd.to_numeric(kept["outcome_days"], errors="coerce").to_numpy())
    matched = endpoint_days.merge(_subgroup_days(outcome_days), on=INSULIN_SUBGROUP_COLUMNS, how="outer")
    matched[["endpoint_days", "cohort_days"]] = matched[["endpoint_days", "cohort_days"]].fillna(0)
    disagreeing = matched[matched["endpoint_days"] != matched["cohort_days"]]
    if len(disagreeing):
        subgroup_columns = [column for column in INSULIN_SUBGROUP_COLUMNS if column != "_userId"]
        named = disagreeing.sort_values(subgroup_columns + ["endpoint_days", "cohort_days"]).head(CLOSURE_ROWS_NAMED)
        described = "; ".join(
            f"{row.dosing_strategy}, {row.insulin_group_level} {row.insulin_group}, "
            f"{row.age_group_level} {row.age_group}: {int(row.endpoint_days)} day(s) in the endpoints table "
            f"and {int(row.cohort_days)} in the cohort table"
            for row in named.itertuples()
        )
        raise AssertionError(
            f"{label}: the outcome days of {len(disagreeing)} user and subgroup row(s) disagree between the "
            f"endpoints table and the cohort table; the first {len(named)}: {described}; "
            f"re-stage the two tables from the same build before analysing"
        )
    print(f"  {label}: {len(kept)} user and subgroup row(s) for {kept['_userId'].nunique()} user(s), "
          f"outcome days closed against the cohort table")
    return kept


def load_dosing_day_insulin_endpoints(spark, outcome_days):
    """The per-user glycemic endpoints of the dosing days by insulin type,
    one row per user and subgroup, for the users of `outcome_days` (the rows
    load_dosing_day_insulin_cohort admits), with each user's diagnosis group
    and the day counts checked against those days."""
    table = f"{CATALOG}.{DOSING_DAY_INSULIN_ENDPOINTS_TABLE}"
    return prepare_dosing_day_insulin_endpoints(to_pandas(spark.table(table)), outcome_days, label=table)


def transition_insulin_predicates(frame):
    """Re-derive every derived column of the transition insulin cohort table
    from its evidence: the four criteria of the rule, the confirmed insulin
    type, the window's insulin type (its one brand when confirmed on one, the
    label of the two rapid-acting brands when confirmed on both, the multiple
    word for any other set of more than one brand, the not-confirmed word otherwise),
    the insulin class and the age band by the staging's twins, and the
    population column."""
    (in_transition,) = _flags(frame, "in_transition_cohort")
    days_seg1 = pd.to_numeric(frame["single_brand_days_seg1"], errors="coerce").fillna(0)
    days_seg2 = pd.to_numeric(frame["single_brand_days_seg2"], errors="coerce").fillna(0)
    brand_count = pd.to_numeric(frame["window_brand_count"], errors="coerce").fillna(0)
    has_seg1 = days_seg1 > 0
    has_seg2 = days_seg2 > 0
    one_brand = brand_count == 1
    # The two rapid-acting brands and no other: confirmed in the class, under the label of neither brand.
    both_rapid_acting = (frame["window_brands"].astype(object) == WINDOW_BRANDS_BOTH_RAPID_ACTING).fillna(False).astype(bool)
    confirmed = (one_brand | both_rapid_acting) & has_seg1 & has_seg2
    # Any other set of more than one brand is named before the periods are looked at, as the staging names it.
    window_type = _labels([WINDOW_INSULIN_NOT_CONFIRMED] * len(frame), frame.index)
    window_type[confirmed & one_brand] = frame.loc[confirmed & one_brand, "window_brands"].astype(object)
    window_type[confirmed & both_rapid_acting] = WINDOW_INSULIN_BOTH_RAPID_ACTING
    window_type[(brand_count > 1) & ~both_rapid_acting] = WINDOW_INSULIN_MULTIPLE
    return pd.DataFrame({
        "has_single_brand_day_seg1": has_seg1,
        "has_single_brand_day_seg2": has_seg2,
        "has_one_brand": one_brand,
        "has_both_rapid_acting_brands_only": both_rapid_acting,
        "has_confirmed_insulin_type": confirmed,
        "window_insulin_type": window_type,
        "insulin_class": _insulin_classes(window_type.where(confirmed, None), frame.index),
        "age_band": _age_bands(frame["tb_to_ab_age_years"], frame.index),
        "in_transition_insulin_cohort": in_transition & confirmed,
    })


def assert_transition_insulin_predicates(frame, label="transition windows by insulin type"):
    _assert_derived_columns(frame, transition_insulin_predicates(frame), TRANSITION_INSULIN_LABEL_COLUMNS, label)
    print(f"  {label}: predicates reproduced on {len(frame)} window(s)")


def load_transition_insulin_cohort(spark, suffix="", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                                   predicate="in_transition_insulin_cohort"):
    """The windows a predicate admits from transition_insulin_cohort{suffix}
    (in_transition_insulin_cohort for the windows of the transition
    population with a confirmed insulin type, None for every window, which
    the flow counts), every column of the table."""
    table = f"{CATALOG}.{TRANSITION_INSULIN_COHORT_TABLE.format(suffix=suffix)}"
    return prepare_transition_insulin_cohort(to_pandas(spark.table(table)), predicate, diagnosis_groups, label=table)


def prepare_transition_insulin_cohort(frame, predicate="in_transition_insulin_cohort",
                                      diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                                      label="transition windows by insulin type"):
    """The pure half of load_transition_insulin_cohort."""
    return _admit(frame, assert_transition_insulin_predicates, predicate, diagnosis_groups, label, "window(s)")


# ---------------------------------------------------------------------------
# The PLN-1008 no-meal-announcement population (the NMA analyses 7-1, 8-1 to
# 8-4, and 8-supp): one row per user-day of nma_user_day_analysis_ready, the
# cohort table and the terminal table of the NMA staging chain (decision
# D23, 2026-11-05). The analyses run on Databricks through load_nma_day_level
# or locally off the CSV snapshot at nma_snapshot_csv(); either way the
# frame goes through prepare_nma_day_level, then select_nma_cohort for the
# §7.6 age split and the diagnosis groups, then restrict_nma_comparator for
# the §8.1 comparator rule. The thresholds are cohort_constants.py's.
# ---------------------------------------------------------------------------

NMA_ANALYSIS_READY_TABLE = "nma_user_day_analysis_ready"

# The cohort table's criterion columns, and the predicates the loader re-derives from them.
NMA_CRITERION_COLUMNS = ("passes_loop_version_gate", "day_eligible", "user_eligible", "passes_age_gate")
NMA_PREDICATE_COLUMNS = ("in_analysis_cohort", "in_strategy_contrast")

# (column, display label) — PLN-1008 §6 endpoints in the endpoints table.
NMA_ENDPOINTS = [
    ("tir", "Time 70-180 mg/dL (%)"),
    ("tbr", "Time <70 mg/dL (%)"),
    ("tbr_very_low", "Time <54 mg/dL (%)"),
    ("hypo_events", "Hypo events / day"),
    ("tar", "Time >180 mg/dL (%)"),
    ("tar_very_high", "Time >250 mg/dL (%)"),
    ("mean_glucose", "Mean glucose (mg/dL)"),
    ("cv", "CV (%)"),
]

# The three nested NMA-like classifications: (arm flag column, label).
CLASSIFICATIONS = [
    ("in_ce0_be0", "CE=0/BE=0"),
    ("in_ce0_be_le1", "CE=0/BE<=1"),
    ("in_ce0_be_inf", "CE=0/BE<=inf"),
]
COMPARATOR_FLAG = "in_ce_gt0"
COMPARATOR_LABEL = "CE>0"

# Arms shown in figures (3 nested NMA arms + comparator).
FIGURE_ARMS = CLASSIFICATIONS + [(COMPARATOR_FLAG, COMPARATOR_LABEL)]

# High meal-announcement ("high engagement") arm: >=3 carb entries AND >=3 manual bolus entries —
# the heavy-announcement end of the spectrum, shown as a 5th category beside the 3 NMA arms + CE>0
# (Table 8.1a column + figures 8.1a/8.1b) and in parallel supplement contrast tables. Staged as
# `in_ce_ge3_be_ge3` in export_nma_user_day_classification.py (carried through analysis-ready).
HIGH_MA_FLAG = "in_ce_ge3_be_ge3"
HIGH_MA_LABEL = "CE>=3/BE>=3"
# The 5-category arm set for the supplement / violins (3 NMA + CE>0 + high meal-announcement).
SUPPLEMENT_ARMS = FIGURE_ARMS + [(HIGH_MA_FLAG, HIGH_MA_LABEL)]

# §7.3 delivery strategies: (column value, short label), in DISPLAY order (TB before AB, per MJC) —
# this drives the §8.2 figure cell/line/x-axis order and the table row order. The LMM reference is
# AB (autobolus_on), the first level alphabetically (treatment coding) whatever this list's order, so coefficients
# are unaffected by the ordering. Any other / null strategy is "ambiguous" and excluded (the staging
# CASE currently emits only these two values). Shared by §8.2 + §8.3 (cross-tab) — single source.
DELIVERY_STRATEGIES = [("temp_basal_only", "TB"), ("autobolus_on", "AB")]
DELIVERY_STRATEGY_COLUMN = "delivery_strategy"

# Rolling temporal-match window for the §8.1 windowed-comparator sensitivity: a CE=0 (NMA) day is
# paired only against CE>0 comparator days within ± NMA_WINDOW_HALF calendar days of it (same user), to
# control within-user temporal drift (Loop-version era, seasonality). See windowed_matched_means.
NMA_WINDOW_DAYS = 90
NMA_WINDOW_HALF = 45


def nma_snapshot_csv(analysis_ready_table=NMA_ANALYSIS_READY_TABLE):
    """The snapshot data_staging/export_nma_user_day_analysis_ready.py writes, under
    FDA_real_world_data/outputs/nma/: <table-name>.csv.gz since 2026-11-17 (gzipped, which
    pandas reads as it reads a plain CSV), or the plain <table-name>.csv of an earlier
    vintage when only that is on disk. With neither, the gzipped path, where the next
    download goes. Takes the bare or the catalog-qualified table name."""
    stem = os.path.normpath(os.path.join(analysis_dir(), "..", "outputs", "nma", analysis_ready_table.split(".")[-1]))
    for path in (stem + ".csv.gz", stem + ".csv"):
        if os.path.exists(path):
            return path
    return stem + ".csv.gz"


def nma_day_predicates(frame):
    """Re-derive the NMA cohort table's predicates from its criterion columns."""
    version, day, user, age = _flags(frame, *NMA_CRITERION_COLUMNS)
    in_cohort = version & day & user & age
    return pd.DataFrame({
        "in_analysis_cohort": in_cohort,
        "in_strategy_contrast": in_cohort & frame[DELIVERY_STRATEGY_COLUMN].notna(),
    })


def assert_nma_day_predicates(frame, label=NMA_ANALYSIS_READY_TABLE):
    """Refuse a cohort table whose staged predicates disagree with its criteria (the
    loader's half of execution plan Gate C), or that predates the migration."""
    missing = [c for c in NMA_CRITERION_COLUMNS + NMA_PREDICATE_COLUMNS + ("diagnosis_group",)
               if c not in frame.columns]
    assert not missing, (
        f"{label}: no column(s) {missing}; the table predates the 2026-11-05 cohort-table "
        f"migration (D23). Re-run data_staging/export_nma_user_day_analysis_ready.py."
    )
    expected = nma_day_predicates(frame)
    for name in NMA_PREDICATE_COLUMNS:
        _assert_equal_flags(frame, name, expected[name], label)


def prepare_nma_day_level(frame, label=NMA_ANALYSIS_READY_TABLE):
    """The pure half of load_nma_day_level: coerce the numbers, assert the cohort table's
    predicates, and keep the rows of the analysis cohort (`in_analysis_cohort`: the version
    gate, CGM coverage, the user's eligible-day count, the age gate; §7.1 and §6). Every
    diagnosis group is kept; select_nma_cohort selects."""
    return _admit(frame, assert_nma_day_predicates, "in_analysis_cohort", None, label, "user-day(s)")


# The prepared frame of each table version already pulled in this process. The five analyses
# run three cohorts each and every cohort run asks for the same rows, so without it one
# driver run pulled the whole cohort table from Spark fifteen times (2026-11-17).
_NMA_DAY_LEVEL_PULLS = {}


def _delta_version(spark, table):
    """The table's latest Delta version, or None when it cannot be read (a test double, a
    table that is not Delta). A restaged table has a new version, so it is pulled again."""
    try:
        return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]["version"]
    except Exception:  # noqa: BLE001  (no history means no reuse, never a failed load)
        return None


def forget_nma_day_level():
    """Drop every kept pull (the tests, and a caller that wants a fresh read)."""
    _NMA_DAY_LEVEL_PULLS.clear()


def load_nma_day_level(spark, analysis_ready_table=f"{CATALOG}.{NMA_ANALYSIS_READY_TABLE}"):
    """The analysis cohort's rows, with arm flags + endpoints. One pull per table version per
    process: a second call for the same version returns the same frame, which callers must not
    change in place (select_nma_cohort, the step every analysis takes next, returns a copy)."""
    version = _delta_version(spark, analysis_ready_table)
    key = (analysis_ready_table, version)
    if version is not None and key in _NMA_DAY_LEVEL_PULLS:
        print(f"  {analysis_ready_table}: reusing the pull of version {version} made earlier in this run")
        return _NMA_DAY_LEVEL_PULLS[key]
    frame = prepare_nma_day_level(to_pandas(spark.table(analysis_ready_table)), label=analysis_ready_table)
    if version is not None:
        _NMA_DAY_LEVEL_PULLS.clear()          # one table version at a time: an older pull is of no use
        _NMA_DAY_LEVEL_PULLS[key] = frame
    return frame


# The age groups of the meal announcement analyses, in the order every table and figure shows
# them (MC, 2026-12-08: "everywhere age comes up, show All, peds, adult, none"). The key is the
# cohort name in code and the name of the cohort's output folder; the label is what a document
# prints. "age_unknown" holds the users whose date of birth is unknown or implausible, who were
# until then counted only inside "all".
NMA_AGE_COHORT_LABELS = {
    "all": "All ages",
    "pediatric": "Pediatric",
    "adult": "Adult",
    "age_unknown": "Age unknown",
}
NMA_AGE_COHORTS = tuple(NMA_AGE_COHORT_LABELS)


def select_nma_cohort(frame, cohort="all", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS):
    """§7.6 age cohort and the diagnosis-group selection. NULL `is_pediatric` (DOB unknown or
    implausible) is excluded from both adult and pediatric, is the whole of `age_unknown`, and
    is retained in `all`, so the three age groups partition `all`. The §6 age floor is a column
    of the cohort table (`passes_age_gate`) and already applied by prepare_nma_day_level.

    `diagnosis_groups` selects the groups kept (cohort_constants.DIAGNOSIS_GROUPS): the
    primary cohort by default (type 1, the LADA-labelled JAEB members included), None for
    every group (the by-group appendix). The group is a column, never a filter at staging."""
    out = frame
    if cohort == "adult":
        out = out[out["is_pediatric"] == False]  # noqa: E712
    elif cohort == "pediatric":
        out = out[out["is_pediatric"] == True]  # noqa: E712
    elif cohort == "age_unknown":
        out = out[out["is_pediatric"].isna()]
    elif cohort != "all":
        raise ValueError(f"unknown cohort: {cohort!r}")
    return _select_groups(out, diagnosis_groups, f"NMA cohort {cohort!r}").copy()


def restrict_nma_comparator(frame):
    """§8.1 Table 8.1a: the comparison arms — CE>0 and the CE>=3/BE>=3 high meal-announcement
    supplement arm — are restricted to users who contributed >=1 CE=0 day in at least one of the
    three NMA classifications. The arms are nested under in_ce0_be_inf (CE=0), so that reduces to
    ">=1 in_ce0_be_inf day". Zero in_ce_gt0 (and in_ce_ge3_be_ge3) for users with no CE=0 day so
    every table/figure compares the same CE=0-contributing cohort."""
    ce0_users = set(frame.loc[frame["in_ce0_be_inf"] == True, "_userId"])  # noqa: E712
    out = frame.copy()
    non_ce0 = ~out["_userId"].isin(ce0_users)
    out.loc[non_ce0, "in_ce_gt0"] = False
    if HIGH_MA_FLAG in out.columns:
        out.loc[non_ce0, HIGH_MA_FLAG] = False
    return out


def windowed_matched_means(pdf, nma_flag, cmp_flag, endpoints, half=NMA_WINDOW_HALF):
    """Per-NMA-day ±`half`-day matched comparator inputs (the §8.1 windowed-comparator sensitivity).

    For the §8.1 NMA-vs-CE>0 contrast, anchor on each NMA (`nma_flag`) day; its comparator value is
    the MEAN of `cmp_flag` comparator days (CE>0 = COMPARATOR_FLAG) within ±half CALENDAR days of
    THAT day (same user). Only NMA days with >=1 in-window comparator are kept; a comparator day
    near several NMA days contributes to each of their local means. Matching contemporaneous days
    removes within-user temporal drift (Loop-version era, seasonality) from the contrast.

    Returns (per_user, coverage):
      per_user — one row per user with >=1 matched NMA day; columns `{ep}__nma` (mean over the
                 user's matched NMA days of the NMA-day value) and `{ep}__cmp` (mean over those
                 days of the local comparator mean) for each ep in `endpoints`. The per-user
                 windowed contrast for `ep` is `{ep}__nma - {ep}__cmp` (equal-user weight, D5).
      coverage — dict(total_nma_days, matched_nma_days, n_users_matched).

    Requires `nma_flag` + `cmp_flag` boolean columns and `local_day` (YYYY-MM-DD). Implementation:
    per user, encode days as calendar-day ordinals and use cumulative-sum + searchsorted so each
    NMA day's in-window comparator mean is O(log n)."""
    ep_cols = [e[0] if isinstance(e, (tuple, list)) else e for e in endpoints]
    ordv_all = (pd.to_datetime(pdf["local_day"]) - pd.Timestamp("2000-01-01")).dt.days
    rows = []
    total_nma = matched_nma = 0
    for _, sub in pdf.groupby("_userId"):
        nm = (sub[nma_flag] == True).to_numpy()   # noqa: E712
        # Comparator pool excludes the treatment arm's own days: no-op for disjoint CE=0-vs-CE>0 matching;
        # for the overlapping CE>=3/BE>=3 windowed contrast it stops HMA days being their own comparator.
        cm = ((sub[cmp_flag] == True) & (sub[nma_flag] == False)).to_numpy()    # noqa: E712
        n_nma = int(nm.sum())
        if n_nma == 0:
            continue
        total_nma += n_nma
        if cm.sum() == 0:
            continue
        ordv = ordv_all.loc[sub.index].to_numpy()
        n_pos = np.where(nm)[0]
        c_pos = np.where(cm)[0]
        n_ord = ordv[n_pos]
        c_ord = ordv[c_pos]
        order = np.argsort(c_ord)
        c_ord_s = c_ord[order]
        lo = np.searchsorted(c_ord_s, n_ord - half, side="left")
        hi = np.searchsorted(c_ord_s, n_ord + half, side="right")   # inclusive ±half (91-day window)
        cnt = hi - lo
        keep = cnt > 0
        matched_nma += int(keep.sum())
        if not keep.any():
            continue
        rec = {"_userId": sub["_userId"].iloc[0]}
        for ep in ep_cols:
            cv = sub[ep].to_numpy()[c_pos][order].astype(float)
            prefix = np.concatenate([[0.0], np.cumsum(cv)])         # prefix sums over sorted comparator days
            local = (prefix[hi] - prefix[lo]) / np.where(cnt > 0, cnt, 1)   # local comparator mean per NMA day
            nv = sub[ep].to_numpy()[n_pos].astype(float)
            rec[f"{ep}__nma"] = np.nanmean(nv[keep])
            rec[f"{ep}__cmp"] = np.nanmean(local[keep])
        rows.append(rec)
    per_user = pd.DataFrame(rows)
    if per_user.empty:
        # No user had a matched NMA day (e.g. an arm with no qualifying days — like the HMA arm in a
        # cohort/fixture with no CE>=3/BE>=3 days). Return an EMPTY frame that still carries the
        # {ep}__nma / {ep}__cmp columns, so callers get empty Series rather than a KeyError on a
        # column-less frame (the guarded callers check len()>0; the figure builders index by column).
        per_user = pd.DataFrame(columns=(["_userId"]
                                         + [f"{ep}__nma" for ep in ep_cols]
                                         + [f"{ep}__cmp" for ep in ep_cols]))
    coverage = {"total_nma_days": total_nma, "matched_nma_days": matched_nma,
                "n_users_matched": len(per_user)}
    return per_user, coverage


# ---------------------------------------------------------------------------
# The exercise sessions (the exercise presets plan, draft 1, 2026-12-07, §7.1 to
# §7.7): one row per exercise session of a Loop user in exercise_sessions, the
# endpoints of its two windows in glycemic_endpoints_exercise_sessions, and the
# tables the flow and the data checks read (data_staging/export_exercise_sessions.py
# and export_exercise_endpoints.py). Every constant and label comes from cohort_constants;
# nothing is imported from the staging modules.
# ---------------------------------------------------------------------------

from cohort_constants import (  # noqa: E402,F401  (re-exported for the exercise analyses)
    EXERCISE_ACTIVITY_ORDER,
    EXERCISE_AFTER_WINDOW_MINUTES,
    EXERCISE_GLUCOSE_LOOKBACK_MINUTES,
    EXERCISE_EARLY_START_MINUTES,
    EXERCISE_MAXIMUM_MINUTES,
    EXERCISE_MINIMUM_MINUTES,
    EXERCISE_OVERRIDE_TYPES,
    EXERCISE_OVERRIDE_TYPES_NOT_LOOP,
    LOOP_3_MIN_VERSION_INT,
    EXERCISE_GROUP_AT_START,
    EXERCISE_GROUP_ENDED_BEFORE,
    EXERCISE_GROUP_NONE,
    EXERCISE_GROUP_PREMEAL_ONLY,
    EXERCISE_GROUP_STARTED_DURING,
    EXERCISE_GROUPS,
    EXERCISE_NAME_CLASS_CUSTOM,
    EXERCISE_NAME_CLASS_EXERCISE,
    EXERCISE_NAME_CLASS_OTHER,
    EXERCISE_NEEDS_BAND_THIRD_UPPER_PERCENT,
    EXERCISE_NEEDS_UNCHANGED_PERCENT,
    EXERCISE_PAIR_MINIMUM_SESSIONS,
    EXERCISE_REFERENCE_NEEDS_HIGH_PERCENT,
    EXERCISE_REFERENCE_NEEDS_LOW_PERCENT,
    EXERCISE_TARGET_BAND_FIRST_MGDL,
    EXERCISE_TARGET_BAND_SECOND_MGDL,
    EXERCISE_TARGET_BAND_THIRD_MGDL,
    # the labels the staging writes: the duration bands of §7.2, the two windows of §7.6, and the
    # Loop version classes of exercise_override_recording (data check 8.4a)
    EXERCISE_DURATION_BAND_LONG,
    EXERCISE_DURATION_BAND_MIDDLE,
    EXERCISE_DURATION_BAND_SHORT,
    EXERCISE_VERSION_BEFORE_LOOP_3,
    EXERCISE_VERSION_LOOP_3,
    EXERCISE_VERSION_NO_DAY,
    EXERCISE_VERSION_NONE,
    EXERCISE_VERSION_NOT_LOOP_TYPE,
    EXERCISE_WINDOW_AFTER,
    EXERCISE_WINDOW_SESSION,
)

EXERCISE_DURATION_BANDS = (EXERCISE_DURATION_BAND_SHORT, EXERCISE_DURATION_BAND_MIDDLE, EXERCISE_DURATION_BAND_LONG)
# The version classes of a Loop override type's records, in the order data check 8.4a prints them;
# the override types not analyzed carry EXERCISE_VERSION_NOT_LOOP_TYPE instead.
EXERCISE_VERSION_CLASSES = (EXERCISE_VERSION_BEFORE_LOOP_3, EXERCISE_VERSION_LOOP_3, EXERCISE_VERSION_NONE,
                            EXERCISE_VERSION_NO_DAY)
EXERCISE_SESSIONS_TABLE = "exercise_sessions"
EXERCISE_ENDPOINTS_TABLE = "glycemic_endpoints_exercise_sessions"
EXERCISE_RECORD_COUNTS_TABLE = "exercise_record_counts"
EXERCISE_OVERRIDE_RECORDING_TABLE = "exercise_override_recording"
EXERCISE_GLUCOSE_TRACE_TABLE = "exercise_glucose_trace"

# A session is identified by its user and its start (the staging keeps one session per user
# and start); a window of a session by that and the window's name.
EXERCISE_SESSION_KEY = ["_userId", "session_start"]
EXERCISE_WINDOW_COLUMN = "window_name"
EXERCISE_WINDOWS = (EXERCISE_WINDOW_SESSION, EXERCISE_WINDOW_AFTER)

# §7.3: the four criteria of the population, each a yes-or-no column of the sessions table.
EXERCISE_CRITERION_COLUMNS = ("is_eligible_dosing_day", "is_override_recording_day", "passes_duration", "is_isolated")
# The derived columns the loader re-derives from their evidence: the population (§7.3), whether
# the after window is analyzed (§7.6), and the exposure group (§7.5, a label).
EXERCISE_SESSION_LABEL_COLUMNS = ("exposure_group",)


def exercise_session_predicates(frame):
    """Re-derive the sessions table's derived columns from their evidence:

      in_exercise_population    every criterion of §7.3 (EXERCISE_CRITERION_COLUMNS)
      is_after_window_analyzed  no other session and no override starts in the after window (§7.6)
      exposure_group            the first rule of §7.5 the session meets, in the plan's order: a
                                preset or custom override in effect at the start (its kind is
                                recorded), one started during, one that ended in the lookback,
                                a pre-meal override in the lookback or the session, and no
                                override of the three types there; no group when none applies
    """
    eligible, recording, duration, isolated = _flags(frame, *EXERCISE_CRITERION_COLUMNS)
    no_session_after, override_after, premeal, any_override = _flags(
        frame, "has_no_session_after", "has_override_start_after", "has_premeal_override", "has_any_override")
    group = _labels([None] * len(frame), frame.index)
    # The rules are applied from the last to the first, so the first rule that holds is the one kept.
    group[~any_override] = EXERCISE_GROUP_NONE
    group[premeal] = EXERCISE_GROUP_PREMEAL_ONLY
    group[frame["before_kind"].notna()] = EXERCISE_GROUP_ENDED_BEFORE
    group[frame["during_kind"].notna()] = EXERCISE_GROUP_STARTED_DURING
    group[frame["at_start_kind"].notna()] = EXERCISE_GROUP_AT_START
    return pd.DataFrame({
        "in_exercise_population": eligible & recording & duration & isolated,
        "is_after_window_analyzed": no_session_after & ~override_after,
        "exposure_group": group,
    })


def assert_exercise_session_predicates(frame, label="exercise sessions"):
    """Refuse a sessions table whose derived columns disagree with their evidence, or a session
    of the population with no exposure group."""
    _assert_derived_columns(frame, exercise_session_predicates(frame), EXERCISE_SESSION_LABEL_COLUMNS, label)
    in_population = as_bool(frame["in_exercise_population"])
    ungrouped = int((in_population & ~frame["exposure_group"].isin(EXERCISE_GROUPS)).sum())
    assert ungrouped == 0, f"{label}: {ungrouped} session(s) of the population have no exposure group of §7.5"
    # A pre-meal override in effect in the session window (§7.9) is one in effect in the lookback or
    # the session (§7.5), so the first flag never holds without the second.
    in_session, near = _flags(frame, "has_premeal_in_session", "has_premeal_override")
    stray = int((in_session & ~near).sum())
    assert stray == 0, f"{label}: {stray} session(s) have a pre-meal override in the session window but none near it"
    print(f"  {label}: predicates and exposure groups reproduced on {len(frame)} session(s)")


def load_exercise_sessions(spark, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS, predicate="in_exercise_population"):
    """The sessions a predicate admits from exercise_sessions (in_exercise_population for the
    analyses, None for every session, which the flow counts), every column of the table."""
    table = f"{CATALOG}.{EXERCISE_SESSIONS_TABLE}"
    return prepare_exercise_sessions(to_pandas(spark.table(table)), predicate, diagnosis_groups, label=table)


def prepare_exercise_sessions(frame, predicate="in_exercise_population", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS,
                              label="exercise sessions"):
    """The pure half of load_exercise_sessions: re-derive the population and the other derived
    columns from their evidence and refuse a disagreeing table, keep the rows `predicate` admits
    (None keeps every session), and select the diagnosis groups asked for (None keeps every
    group)."""
    return _admit(frame, assert_exercise_session_predicates, predicate, diagnosis_groups, label, "session(s)")


def prepare_exercise_endpoints(endpoints, sessions, analyzed_only=True, label="exercise session endpoints"):
    """The pure half of load_exercise_endpoints.

    `endpoints` is glycemic_endpoints_exercise_sessions as a frame: one row per session of the
    population and window. `sessions` is the admitted rows of the sessions table
    (prepare_exercise_sessions with the population predicate), any diagnosis groups.

    Keeps the endpoint rows of those sessions and checks that the two tables close: every
    session has exactly one row for each window of EXERCISE_WINDOWS. Attaches every column of
    the session to each of its windows, and adds `is_analyzed_window`: the window is covered
    (§7.6) and, for the after window, the session's after window is analyzed. With
    `analyzed_only` (the analyses) only those windows are returned; without it every window is,
    for the flow and the data checks. A disagreement raises and names no user.
    """
    assert as_bool(sessions["in_exercise_population"]).all(), (
        f"{label}: the sessions handed over hold a session outside the population; "
        f"pass the rows in_exercise_population admits"
    )
    assert not sessions.duplicated(EXERCISE_SESSION_KEY).any(), f"{label}: a session is on more than one row"

    # Read: the endpoints table. Do: keep the rows of the sessions handed over and check that
    # each has one row per window. Produce: the windows with their session's columns.
    endpoints = _coerce_numeric(endpoints.copy(), keep=(EXERCISE_WINDOW_COLUMN,))
    unknown = sorted(set(endpoints[EXERCISE_WINDOW_COLUMN].astype(str)) - set(EXERCISE_WINDOWS))
    assert not unknown, f"{label}: unknown window name(s) {unknown}; known: {EXERCISE_WINDOWS}"
    keys = sessions[EXERCISE_SESSION_KEY]
    kept = endpoints.merge(keys, on=EXERCISE_SESSION_KEY, how="inner")
    assert not kept.duplicated(EXERCISE_SESSION_KEY + [EXERCISE_WINDOW_COLUMN]).any(), (
        f"{label}: a session and window is on more than one row of the endpoints table"
    )
    windows_per_session = kept.groupby(EXERCISE_SESSION_KEY).size()
    sessions_without_both = len(keys) - int((windows_per_session == len(EXERCISE_WINDOWS)).sum())
    assert sessions_without_both == 0, (
        f"{label}: {sessions_without_both} session(s) of the population lack a row for each of the windows "
        f"{EXERCISE_WINDOWS} in the endpoints table; re-stage the two tables from the same build before analysing"
    )
    session_columns = [c for c in sessions.columns if c not in kept.columns or c in EXERCISE_SESSION_KEY]
    windows = kept.merge(sessions[session_columns], on=EXERCISE_SESSION_KEY, how="inner")

    covered, after_analyzed = _flags(windows, "is_covered", "is_after_window_analyzed")
    is_session_window = windows[EXERCISE_WINDOW_COLUMN] == EXERCISE_WINDOW_SESSION
    windows["is_analyzed_window"] = covered & (is_session_window | after_analyzed)
    print(f"  {label}: {len(windows)} window(s) of {len(keys)} session(s) closed against the sessions table, "
          f"{int(windows['is_analyzed_window'].sum())} covered and analyzed")
    if analyzed_only:
        windows = windows[windows["is_analyzed_window"]].copy()
    return windows.reset_index(drop=True)


def load_exercise_endpoints(spark, sessions, analyzed_only=True):
    """The endpoints of the windows of `sessions` (the rows load_exercise_sessions admits), one
    row per session and window, with the session's columns: the covered and analyzed windows
    by default, every window with `analyzed_only=False`."""
    table = f"{CATALOG}.{EXERCISE_ENDPOINTS_TABLE}"
    return prepare_exercise_endpoints(to_pandas(spark.table(table)), sessions, analyzed_only, label=table)


def prepare_exercise_glucose_trace(frame, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS, label="exercise glucose trace"):
    """The pure half of load_exercise_glucose_trace: the trace's rows of the diagnosis groups
    asked for. The trace holds no criterion of its own; the staging built it from the sessions
    of the population with a covered session window."""
    frame = _coerce_numeric(frame.copy(), keep=("exposure_group",))
    unknown = sorted(set(frame["exposure_group"].dropna().astype(str)) - set(EXERCISE_GROUPS))
    assert not unknown, f"{label}: unknown exposure group(s) {unknown}"
    return _select_groups(frame, diagnosis_groups, label)


def load_exercise_glucose_trace(spark, diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS):
    """exercise_glucose_trace: each user's mean reading in each step of time from a session's
    start, by exposure group (Figure 8.2c)."""
    table = f"{CATALOG}.{EXERCISE_GLUCOSE_TRACE_TABLE}"
    return prepare_exercise_glucose_trace(to_pandas(spark.table(table)), diagnosis_groups, label=table)


def load_exercise_record_counts(spark):
    """exercise_record_counts: one row per Loop user with a workout record, the record counts at
    each step of §7.1 and §7.2 (the flow of Table 8.1a and data check 8.4a), every diagnosis group."""
    return _coerce_numeric(to_pandas(spark.table(f"{CATALOG}.{EXERCISE_RECORD_COUNTS_TABLE}")))


def load_exercise_override_recording(spark):
    """exercise_override_recording: the override records of the three types by the Loop version
    of their day, and the records of the types that are not Loop's (data check 8.4a), by
    diagnosis group. Aggregate counts, no user column."""
    return _coerce_numeric(to_pandas(spark.table(f"{CATALOG}.{EXERCISE_OVERRIDE_RECORDING_TABLE}")),
                           keep=("record_type", "version_class"))
