"""One-click production staging on the chosen rules: run 3 of the execution plan.

Replaces the production tables in place with the dose classifier and the day
rules settled at Gate A (docs/execution_plan_2026-10-27.md, Step 3: "MC runs:
production staging on the chosen rules, after the snapshot"). The vintage of
record was snapshotted 2026-10-29 (production_runs/snapshot_vintage.py), so
every table replaced here keeps its `_vintage_2026_10_29` copy.

Steps, in dependency order; each is a production staging run() with its
production defaults, so the tables are the ones fda_analysis_pipeline.yml
builds, in the same order:

  loop_user_records  the copy of every Loop user's records out of the raw
              device-data table (loop_user_records), which every later step
              reads in place of the raw table, and one partner identifier per
              user (jaeb_user_link); each is rebuilt only when its source
              tables or its query changed (data_staging/
              export_loop_user_records.py; FORCE_EXTRACT there rebuilds
              regardless). With cohort_constants.READ_LOOP_USER_RECORDS off
              the copy is skipped, the step says so, and every script reads
              the raw table; the link table is still built, since the cohort
              tables read it with either source.
  base        loop_dose_classification -> loop_recommendations -> loop_cbg
              -> user_diagnosis_type (the lookup now covers the classifier's
              users, execution plan Step 2 item 5)
  transition  the window subtree for the primary build (run_all_boxes, tables
              only: valid_transition_segments ... carbs); the two window
              variants only with --boxes all or by name (MC, 2026-11-05: the
              default is the one box)
  stable      stable_autobolus_segments -> stable_autobolus_cbg
              -> glycemic_endpoints_stable_autobolus -> valid_stable_guardrails
  durability  autobolus_durability and autobolus_event_times for the primary
              and the two coverage variants (run_all_coverages, tables only)
  ab_days     the IR-1002 chain: overrides_all, correction_range_history,
              ab_day_cohort, override_guardrail_flags and user_guardrail_groups,
              ab_day_cbg, glycemic_endpoints_ab_days
  cohorts     the cohort tables of execution plan Step 3 (2026-11-05):
              stable_cohort; transition_cohort and
              transition_activation_cohort for each window build in --boxes
              (run_all_boxes builds them with the subtree, so this step
              rebuilds them only when the subtree was built elsewhere); the
              durability table carries its own cohort columns; then the
              interactive-review populations on the primary build and the
              IR-1002 chain, extreme_preset_activations and
              extreme_preset_cohort (IR-6) and dose_response_candidates and
              dose_response_episodes (IR-6B)
  nma_day_boundary  the day boundary sensitivity of the PLN-1008 chain (NMA
              decision D45): for each shift of cohort_constants.
              DAY_BOUNDARY_SHIFT_HOURS, the day table, the settings in effect,
              the day cohort table, and the PLN-1008 chain rebuilt with the day
              beginning that many hours after midnight UTC, each table named
              with the shift's suffix (`_dayshift3h`), and a snapshot of each
              shifted cohort table beside the primary's. The dose table and the
              cleaned glucose table are the primary's.
  issued      the issued vintage's cohort tables beside the corrected ones
              (transition_cohort_issued{suffix}): the same cohort script on
              the `_vintage_2026_10_29` copies under the version gate the
              loader applied at that time, so the flow tables show both
              vintages. The primary's issued vintage is the `_box080` subtree
              behind RPT-1001 Rev 02; the sensitivity builds' are their own
              2026-08-05 copies.
  insulin     the insulin class analysis (PLN-RFAI-0001): insulin_type_by_day,
              dosing_day_insulin_cohort, dosing_day_insulin_cbg,
              glycemic_endpoints_dosing_days_insulin, transition_insulin_cohort
  exercise    the exercise presets analysis (the exercise presets plan, 2026-12-07):
              exercise_overrides (every Loop override with its effective end,
              on the day table), exercise_sessions with exercise_record_counts and
              exercise_override_recording (the workout sessions on top of
              dosing_day_insulin_cohort, so after the insulin step), then
              glycemic_endpoints_exercise_sessions and exercise_glucose_trace

No analysis runs here: production_runs/run_production_analyses.py runs them.

A table is built again only when something it depends on changed (production_runs/
run_reuse.py): each call of a staging file's run() is one build, kept when its code, the
constants it reads, and the tables it reads are as they were at the build on record, and
when the tables it wrote are still as that build left them. Each line says which, and the
run closes with the builds that ran and why. run_reuse.FORCE_REBUILD builds every table
whatever the record says (the run of record); run_reuse.REUSE_UNCHANGED False runs
without the record. The loop_user_records step decides for itself, as before.

Every run records which device-data source it read (run_progress.py) and
closes with each table's build time beside the latest earlier build of the
same table that read the raw table, the totals, the loop_user_records step's
own time, and the number of runs that pay the copy's build back.

Run (Databricks Run button = every step, the primary builds only):
  production_runs/run_production_staging.py
  production_runs/run_production_staging.py --steps loop_user_records,base,transition   # the §8-1 plots first
  production_runs/run_production_staging.py --steps transition --boxes all   # the primary and both window variants
  production_runs/run_production_staging.py --boxes prod,_box070 --coverages all
  production_runs/run_production_staging.py --steps issued --boxes all   # the issued-vintage cohort tables
"""

import argparse
import datetime as dt
import os
import sys
import types

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _HERE = os.path.join(
        os.environ.get(
            "FDA_RWD_ROOT",
            "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data",
        ),
        "production_runs",
    )
_FDA_ROOT = os.path.dirname(_HERE)
sys.path.insert(0, os.path.join(_FDA_ROOT, "data_staging"))
sys.path.insert(0, os.path.join(_FDA_ROOT, "exploratory"))
sys.path.insert(0, _HERE)

import cohort_constants  # noqa: E402
import compute_glycemic_endpoints  # noqa: E402
import export_ab_day_cohort  # noqa: E402
import export_cbg_from_ab_days  # noqa: E402
import export_cbg_from_dosing_days  # noqa: E402
import export_cbg_from_loop  # noqa: E402
import export_cbg_from_stable  # noqa: E402
import export_correction_range_history  # noqa: E402
import export_loop_dose_classification  # noqa: E402
import export_loop_recommendations  # noqa: E402
import export_loop_user_records  # noqa: E402
import export_nma_user_day_age  # noqa: E402
import export_nma_user_day_analysis_ready  # noqa: E402
import export_nma_user_day_bolus_classification  # noqa: E402
import export_nma_user_day_bolus_counts  # noqa: E402
import export_nma_user_day_carbs  # noqa: E402
import export_nma_user_day_classification  # noqa: E402
import export_nma_user_day_tdd  # noqa: E402
import compute_nma_user_day_glycemic_endpoints  # noqa: E402
import export_override_guardrail_flags  # noqa: E402
import export_pump_settings_in_effect  # noqa: E402
import export_overrides_all  # noqa: E402
import export_dose_response_episodes  # noqa: E402
import export_dosing_day_insulin_cohort  # noqa: E402
import export_exercise_endpoints  # noqa: E402
import export_exercise_overrides  # noqa: E402
import export_exercise_sessions  # noqa: E402
import export_insulin_type_by_day  # noqa: E402
import export_extreme_preset_cohort  # noqa: E402
import export_segments_within_guardrails  # noqa: E402
import export_stable_autobolus_segments  # noqa: E402
import export_stable_cohort  # noqa: E402
import export_transition_activation_cohort  # noqa: E402
import export_transition_cohort  # noqa: E402
import export_transition_insulin_cohort  # noqa: E402
import export_user_diagnosis_type  # noqa: E402
import run_all_boxes  # noqa: E402
import run_forecast  # noqa: E402
import run_progress  # noqa: E402
import run_reuse  # noqa: E402
import run_all_coverages  # noqa: E402
from cohort_constants import DAY_BOUNDARY_SHIFT_HOURS, day_shift_suffix  # noqa: E402

# CLI spelling for the production (empty-suffix) build in --boxes / --coverages.
PROD_TOKEN = run_all_boxes.PROD_TOKEN

CATALOG = export_transition_cohort.CATALOG

# The issued vintage behind each window build (production_runs/
# snapshot_vintage.py, label 2026_10_29; docs/vintage_inventory_2026-10-27.md):
# the primary's is the `_box080` subtree RPT-1001 Rev 02 was rendered from,
# the sensitivity builds' their own 2026-08-05 supplement tables. The copies
# sit beside their sources as <name><source suffix>_vintage_<label>.
VINTAGE_LABEL = "2026_10_29"
ISSUED_SOURCE_SUFFIX = {"": "_box080", "_box070": "_box070", "_box090": "_box090"}
# The issued vintage's loader gated a Loop version of 0 as a known version
# (the loader before 2026-10-30); the cohort script reproduces that gate.
ISSUED_ZERO_VERSION_IS_MISSING = False
# The window tables the issued cohort table reads, by their production names.
ISSUED_WINDOW_TABLES = ("valid_transition_segments", "glycemic_endpoints_transition",
                        "valid_transition_guardrails", "valid_transition_carbs")


def issued_table_names(suffix):
    """The vintage copies a build's issued cohort table reads, and the
    lookup copy, as {role: table}."""
    source = ISSUED_SOURCE_SUFFIX[suffix]
    names = {role: f"{CATALOG}.{name}{source}_vintage_{VINTAGE_LABEL}"
             for role, name in zip(("segments_table", "endpoints_table", "guardrails_table", "carbs_table"),
                                   ISSUED_WINDOW_TABLES)}
    names["diagnosis_table"] = f"{CATALOG}.user_diagnosis_type_vintage_{VINTAGE_LABEL}"
    names["output_table"] = f"{CATALOG}.transition_cohort_issued{suffix}"
    return names


# The run's timing (run_progress.py): set by run() for the length of a run, so each table a
# step announces carries the run's status and prints its duration when it is built.
_PROGRESS = None
# The start of the label a staging run records its times under (run_progress.py).
RUN_LABEL_PREFIX = "production_staging:"


# The run's use of the record of earlier builds (run_reuse.py): set by run() for the length of a run.
_REUSE = None


def _end_table_step():
    """Close the open table's timing. When every build decided since it opened was kept, its
    few seconds are recorded as kept and not as the table's build time."""
    if _PROGRESS is None:
        return
    if _REUSE is not None:
        run_forecast.note(_PROGRESS, _REUSE)      # the builds this table held, for the next run's estimate
    if _REUSE is not None and _REUSE.all_kept_since_mark():
        _PROGRESS.mark_open_step_kept()
    _PROGRESS.end_step()


def _say(step, what):
    line = f"[production staging | {step}] {what}"
    if _PROGRESS is None:
        print(line)
        return
    _end_table_step()
    if _REUSE is not None:
        _REUSE.mark()
    _PROGRESS.step(f"{step} | {what}", line=line)


def staging_builds():
    """The run() of every staging file loaded: each call of one is a build for the record of
    earlier builds (run_reuse.py), whether this driver or a variant driver makes the call.
    export_loop_user_records.py is left out: it decides for itself whether its tables are rebuilt."""
    staging_folder = os.path.join(_FDA_ROOT, "data_staging")
    builds = []
    for module in list(sys.modules.values()):
        file = getattr(module, "__file__", None)
        if (file and os.path.dirname(os.path.abspath(file)) == staging_folder and module is not export_loop_user_records
                and isinstance(getattr(module, "run", None), types.FunctionType)):
            builds.append(module.run)
    return builds


# The step that builds the copy of the Loop users' records, and what its tables are announced
# as: the closing comparison keeps every table of this step out of its totals.
EXTRACT_STEP = "loop_user_records"
# Whether the copy was built in the run at hand (False when kept or skipped): set by the step,
# read by the closing comparison, which computes a payback only for a run that built it.
_EXTRACT_BUILT = False


def device_data_source():
    """The device-data source the staging scripts read, as run_progress records it."""
    return (run_progress.SOURCE_LOOP_USER_RECORDS if cohort_constants.READ_LOOP_USER_RECORDS
            else run_progress.SOURCE_RAW)


def build_loop_user_records(spark):
    """The copy of every Loop user's records and the link table of partner identifiers, each
    rebuilt only when its sources or its query changed (export_loop_user_records.py)."""
    global _EXTRACT_BUILT
    force = export_loop_user_records.FORCE_EXTRACT
    if cohort_constants.READ_LOOP_USER_RECORDS:
        _say(EXTRACT_STEP, "loop_user_records: every record of every Loop user, from the raw device-data table")
        _EXTRACT_BUILT = export_loop_user_records.build_loop_user_records(spark, force=force)["built"]
    else:
        print(f"[production staging | {EXTRACT_STEP}] loop_user_records is skipped: "
              "cohort_constants.READ_LOOP_USER_RECORDS is False, so every staging script reads the raw device-data table")
    _say(EXTRACT_STEP, "jaeb_user_link: one partner identifier per user, from the raw device-data table")
    export_loop_user_records.build_jaeb_user_link(spark, force=force)


def build_base(spark):
    _say("base", "loop_dose_classification: every dose, one column per rule")
    export_loop_dose_classification.run(spark)
    _say("base", "loop_recommendations: the day projection")
    export_loop_recommendations.run(spark)
    _say("base", "loop_cbg")
    export_cbg_from_loop.run(spark)
    _say("base", "user_diagnosis_type over the classifier's users")
    export_user_diagnosis_type.run(spark)
    # Every population's guardrail criterion reads this table (2026-12-03),
    # so it is built before any of them.
    _say("base", "pump_settings_in_effect: every Loop user's settings records, checked once")
    export_pump_settings_in_effect.run(spark)


def build_transition(spark, boxes=None):
    _say("transition", "window subtree, tables only (run_all_boxes)")
    run_all_boxes.run(spark, run_analysis=False, only=boxes)


def build_stable(spark):
    _say("stable", "stable_autobolus_segments")
    export_stable_autobolus_segments.run(spark)
    _say("stable", "stable_autobolus_cbg")
    export_cbg_from_stable.run(spark)
    _say("stable", "glycemic_endpoints_stable_autobolus")
    compute_glycemic_endpoints.run(spark, mode="stable")
    _say("stable", "valid_stable_guardrails")
    export_segments_within_guardrails.run(spark, mode="stable")


def build_durability(spark, coverages=None):
    _say("durability", "durability and event times, tables only (run_all_coverages)")
    run_all_coverages.run(spark, run_analysis=False, only=coverages)


def build_ab_days(spark):
    _say("ab_days", "overrides_all")
    export_overrides_all.run(spark)
    _say("ab_days", "correction_range_history")
    export_correction_range_history.run(spark)
    _say("ab_days", "ab_day_cohort")
    export_ab_day_cohort.run(spark)
    _say("ab_days", "override_guardrail_flags and user_guardrail_groups")
    export_override_guardrail_flags.run(spark)
    _say("ab_days", "ab_day_cbg")
    export_cbg_from_ab_days.run(spark)
    _say("ab_days", "glycemic_endpoints_ab_days")
    compute_glycemic_endpoints.run(spark, mode="ab_days")


def build_cohorts(spark, boxes=None):
    """The cohort tables (execution plan Step 3): the stable cohort, and the
    transition and activation cohorts of each window build."""
    _say("cohorts", "stable_cohort")
    export_stable_cohort.run(spark)
    for suffix in (boxes if boxes is not None else [s for s, _ in run_all_boxes.BOX_CONFIGS]):
        _say("cohorts", f"transition_cohort{suffix} and transition_activation_cohort{suffix}")
        export_transition_cohort.run(spark, suffix=suffix)
        export_transition_activation_cohort.run(spark, suffix=suffix)
    # The interactive-review populations (2026-11-05), on the primary build
    # and the IR-1002 chain: IR-6's extreme-preset tables and IR-6B's
    # dose-response episodes.
    _say("cohorts", "extreme_preset_activations and extreme_preset_cohort")
    export_extreme_preset_cohort.run(spark)
    _say("cohorts", "dose_response_candidates and dose_response_episodes")
    export_dose_response_episodes.run(spark)


def build_insulin(spark):
    """The tables of the insulin class analysis (PLN-RFAI-0001): the insulin
    type of each day from the dose table, the dosing days by insulin type on
    top of the autobolus-day cohort table, their glucose readings and
    endpoints by subgroup, and the transition windows by insulin type on top
    of the primary build's transition cohort table. Runs after the ab_days
    and cohorts steps, whose tables it reads."""
    _say("insulin", "insulin_type_by_day")
    export_insulin_type_by_day.run(spark)
    _say("insulin", "dosing_day_insulin_cohort")
    export_dosing_day_insulin_cohort.run(spark)
    _say("insulin", "dosing_day_insulin_cbg")
    export_cbg_from_dosing_days.run(spark)
    _say("insulin", "glycemic_endpoints_dosing_days_insulin")
    compute_glycemic_endpoints.run(spark, mode="dosing_days_insulin")
    _say("insulin", "transition_insulin_cohort")
    export_transition_insulin_cohort.run(spark)


def build_exercise(spark):
    """The tables of the exercise presets analysis: every Loop override with
    its effective end, the workout sessions with the override in effect around
    each and the counts of the records behind them, then each session's
    endpoints and the glucose trace around its start. The sessions read
    dosing_day_insulin_cohort, so this step runs after the insulin step."""
    _say("exercise", "exercise_overrides")
    export_exercise_overrides.run(spark)
    _say("exercise", "exercise_sessions, exercise_record_counts, and exercise_override_recording")
    export_exercise_sessions.run(spark)
    _say("exercise", "glycemic_endpoints_exercise_sessions and exercise_glucose_trace")
    export_exercise_endpoints.run(spark)


def nma_table_names(day_shift_hours=0):
    """The tables of the PLN-1008 chain for one day shift: the production
    names for no shift, the same names with the shift's suffix otherwise. The
    dose table and the cleaned glucose table hold records, not days, and are
    the production ones in every build."""
    suffix = day_shift_suffix(day_shift_hours)
    shifted = ("loop_recommendations", "pump_settings_in_effect", "ab_day_cohort",
               "nma_user_day_glycemic_endpoints", "nma_user_day_bolus_classification",
               "nma_user_day_bolus_counts", "nma_user_day_carbs", "nma_user_day_tdd",
               "nma_user_day_age", "nma_user_day_classification", "nma_user_day_analysis_ready")
    return {name: f"{CATALOG}.{name}{suffix}" for name in shifted}


def build_nma(spark, day_shift_hours=0, step="nma"):
    """The PLN-1008 chain (the NMA, one report of the submission since 2026-11-03)
    on the base tables, in fda_analysis_pipeline.yml's Phase 6 order: the user-day
    endpoints off the cleaned CGM table, the bolus counts by the FDA verdict, carbohydrates,
    total daily dose, age, the day classification (its coverage flag from the autobolus-day
    cohort table, so the ab_days step comes first), then the analysis-ready table,
    which is the NMA cohort table and writes the CSV snapshot the local analyses read.

    With `day_shift_hours` the same chain is built on the tables of that shift
    (nma_table_names), every script assigning its records to the shifted day."""
    t = nma_table_names(day_shift_hours)
    suffix = day_shift_suffix(day_shift_hours)

    def arguments(**of_a_shifted_build):
        """A script's arguments: its production defaults for the primary build, the shifted
        tables (and the shift, where the script assigns records to days) otherwise."""
        return of_a_shifted_build if day_shift_hours else {}

    _say(step, f"nma_user_day_glycemic_endpoints{suffix}")
    compute_nma_user_day_glycemic_endpoints.run(spark, **arguments(
        output_table=t["nma_user_day_glycemic_endpoints"],
        loop_recommendations_table=t["loop_recommendations"], day_shift_hours=day_shift_hours))
    _say(step, f"nma_user_day_bolus_classification{suffix} (the FDA verdict per user-day)")
    export_nma_user_day_bolus_classification.run(spark, **arguments(
        anchor_table=t["loop_recommendations"],
        output_table=t["nma_user_day_bolus_classification"], day_shift_hours=day_shift_hours))
    _say(step, f"nma_user_day_bolus_counts{suffix}")
    export_nma_user_day_bolus_counts.run(spark, **arguments(
        bolus_classification_table=t["nma_user_day_bolus_classification"],
        output_table=t["nma_user_day_bolus_counts"]))
    _say(step, f"nma_user_day_carbs{suffix}")
    export_nma_user_day_carbs.run(spark, **arguments(
        loop_recommendations_table=t["loop_recommendations"],
        output_table=t["nma_user_day_carbs"], day_shift_hours=day_shift_hours))
    _say(step, f"nma_user_day_tdd{suffix}")
    export_nma_user_day_tdd.run(spark, **arguments(
        output_table=t["nma_user_day_tdd"], day_shift_hours=day_shift_hours))
    _say(step, f"nma_user_day_age{suffix}")
    export_nma_user_day_age.run(spark, **arguments(
        loop_recommendations_table=t["loop_recommendations"], output_table=t["nma_user_day_age"]))
    _say(step, f"nma_user_day_classification{suffix}")
    export_nma_user_day_classification.run(spark, **arguments(
        loop_recommendations_table=t["loop_recommendations"], ab_day_cohort_table=t["ab_day_cohort"],
        bolus_counts_table=t["nma_user_day_bolus_counts"], carbs_table=t["nma_user_day_carbs"],
        output_table=t["nma_user_day_classification"]))
    _say(step, f"nma_user_day_analysis_ready{suffix} (the cohort table) and its CSV snapshot")
    export_nma_user_day_analysis_ready.run(spark, **arguments(
        loop_recommendations_table=t["loop_recommendations"],
        classification_table=t["nma_user_day_classification"],
        bolus_classification_table=t["nma_user_day_bolus_classification"],
        endpoints_table=t["nma_user_day_glycemic_endpoints"], tdd_table=t["nma_user_day_tdd"],
        age_table=t["nma_user_day_age"], output_table=t["nma_user_day_analysis_ready"]))


def build_nma_day_boundary(spark):
    """The day boundary sensitivity of the PLN-1008 analysis (NMA decision D45;
    MC, 2026-12-04): for each shift, the day table, the settings in effect on
    each day, and the day cohort table rebuilt with the day beginning that
    many hours after midnight UTC, then the PLN-1008 chain on them. The
    production tables are not touched: every table written carries the shift's
    suffix. Needs the base step's dose table and cleaned glucose table."""
    step = "nma_day_boundary"
    for hours in DAY_BOUNDARY_SHIFT_HOURS:
        t = nma_table_names(hours)
        suffix = day_shift_suffix(hours)
        _say(step, f"loop_recommendations{suffix}: the day table with the day beginning {hours} hours after midnight UTC")
        export_loop_recommendations.run(spark, output_table=t["loop_recommendations"], day_shift_hours=hours)
        _say(step, f"pump_settings_in_effect{suffix}")
        export_pump_settings_in_effect.run(
            spark, output_table=t["pump_settings_in_effect"],
            loop_recommendations_table=t["loop_recommendations"], day_shift_hours=hours)
        _say(step, f"ab_day_cohort{suffix}: coverage, settings, Loop version, and age on each shifted day")
        export_ab_day_cohort.run(
            spark, output_table=t["ab_day_cohort"], loop_recommendations_table=t["loop_recommendations"],
            settings_table=t["pump_settings_in_effect"], day_shift_hours=hours)
        build_nma(spark, day_shift_hours=hours, step=step)


def build_issued_cohorts(spark, boxes=None):
    """The issued vintage's cohort table beside each window build's, from the
    snapshot copies under the version gate of that time."""
    for suffix in (boxes if boxes is not None else [s for s, _ in run_all_boxes.BOX_CONFIGS]):
        names = issued_table_names(suffix)
        _say("issued", f"{names['output_table']} from the {ISSUED_SOURCE_SUFFIX[suffix] or 'unsuffixed'} copies of {VINTAGE_LABEL}")
        export_transition_cohort.run(spark, zero_version_is_missing=ISSUED_ZERO_VERSION_IS_MISSING, **names)


# Every step in dependency order: the copy of the Loop users' records that
# every other step reads (2026-12-04), then base, then the five independent
# subtrees (the NMA chain among them since 2026-11-06), then the cohort
# tables that close the PLN-1001 ones, then the issued vintage's.
STEPS = [
    (EXTRACT_STEP, build_loop_user_records),
    ("base", build_base),
    ("transition", build_transition),
    ("stable", build_stable),
    ("durability", build_durability),
    ("ab_days", build_ab_days),
    ("nma", build_nma),
    ("nma_day_boundary", build_nma_day_boundary),
    ("cohorts", build_cohorts),
    ("issued", build_issued_cohorts),
    # last, so that a failure in the newest steps leaves every other table built; the
    # exercise sessions read the insulin step's day table
    ("insulin", build_insulin),
    ("exercise", build_exercise),
]


# The window builds a run makes unless told otherwise: the primary only (MC,
# 2026-11-05: "default for run production should just do the one box"); the
# variants are built on request, for the supplement flow tables.
DEFAULT_BOXES = [""]
# What the Run button runs: it passes no arguments, so this selection stands in for
# --steps (None means every step). Set for the run at hand and recorded in the history
# with the run; the CLI's --steps overrides it. 2026-11-18: execution plan Step 4, every
# step, so every population is staged on the rules settled on 2026-11-17.
RUN_BUTTON_STEPS = None
# Steps a run leaves out unless they are named in `steps`. MC held back the insulin class
# analysis on 2026-12-05 and included it again on 2026-12-07; none is held back now.
HELD_BACK_STEPS = []
# CLI spelling for every build of a family.
ALL_TOKEN = "all"
# The window builds the Run button makes, standing in for --boxes (None means DEFAULT_BOXES,
# the primary only; ALL_TOKEN every build). 2026-11-18: every build, since the corrected
# vintage's reference run carries the two variants' flow tables (execution plan Step 4.1).
RUN_BUTTON_BOXES = ALL_TOKEN


def run(spark, steps=None, boxes=None, coverages=None, reuse=None):
    """Run every step, or the `steps` subset, in dependency order.

    `reuse` is the run's use of the record of earlier builds; None makes one on the
    production record table, following run_reuse's two switches (the tests pass their own).

    `boxes` selects the window builds (DEFAULT_BOXES, the primary, when
    None; a list of suffixes, "" the primary; ALL_TOKEN for every one) and
    `coverages` the coverage builds (every one when None or ALL_TOKEN), as
    run_all_boxes and run_all_coverages take them. An unknown step raises
    rather than silently running nothing.
    """
    if boxes is None:
        boxes = list(DEFAULT_BOXES)
    elif boxes == ALL_TOKEN:
        boxes = None
    if coverages == ALL_TOKEN:
        coverages = None
    known = [name for name, _ in STEPS]
    if steps is not None:
        unknown = sorted(set(steps) - set(known))
        if unknown:
            raise ValueError(f"unknown step(s) {unknown}; known: {known}")
    selected = [(name, build) for name, build in STEPS
                if ((name not in HELD_BACK_STEPS) if steps is None else (name in steps))]
    held_back = [name for name, _ in STEPS if steps is None and name in HELD_BACK_STEPS]
    if held_back:
        print(f"[production staging] held back, not run: {', '.join(held_back)} (HELD_BACK_STEPS)")
    global _PROGRESS, _EXTRACT_BUILT, _REUSE
    _EXTRACT_BUILT = False
    if reuse is None:
        started_utc = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        reuse = run_reuse.for_run(spark, _FDA_ROOT, CATALOG, f"production staging {started_utc}")
    _REUSE = reuse
    # A selection never run before has no earlier run to estimate the time left from, so the
    # estimate is then drawn from each table's latest build in any earlier staging run. A table
    # is announced as "<step> | <table>", so the selected steps' tables are those so prefixed.
    earlier_builds = run_progress.latest_step_seconds(run_progress.read_history(), RUN_LABEL_PREFIX)
    estimates = {table: seconds for table, seconds in earlier_builds.items()
                 if table.split(" | ")[0] in {name for name, _ in selected}}
    _PROGRESS = run_progress.RunProgress(RUN_LABEL_PREFIX + ",".join(name for name, _ in selected), estimates=estimates,
                                         device_data_source=device_data_source())
    if estimates:
        print(f"[production staging] the latest build of each of these steps' tables took "
              f"{run_progress.format_duration(sum(estimates.values()))} in all")
    else:
        print("[production staging] no earlier staging run is recorded, so the lines below give the time "
              "elapsed and no estimate of the time left")
    # The same times, added over what this run will build and what it will keep (run_forecast.py).
    run_forecast.announce(reuse, _PROGRESS, functions=staging_builds(), prefix="[production staging] ",
                          belongs=lambda table: table.split(" | ")[0] in {name for name, _ in selected})
    with reuse.calling_through(staging_builds()):
        for i, (name, build) in enumerate(selected, 1):
            _end_table_step()         # the last step of the group before prints its time under its own heading
            print("=" * 72)
            print(f"[production staging {i}/{len(selected)}] {name}")
            print("=" * 72)
            if name in ("transition", "cohorts", "issued"):
                build(spark, boxes=boxes)
            elif name == "durability":
                build(spark, coverages=coverages)
            else:
                build(spark)
        _end_table_step()
    print("=" * 72)
    print(f"[production staging] complete: {', '.join(name for name, _ in selected)}")
    print("=" * 72)
    reuse.print_summary()
    timing = _PROGRESS.finish()
    _PROGRESS = None
    _REUSE = None
    # The saving from the copy, measured against the recorded runs that read the raw table.
    print("=" * 72)
    run_progress.print_source_comparison(run_progress.compare_with_raw_source_builds(
        run_progress.read_history(), timing["steps"], timing["run_started_utc"], RUN_LABEL_PREFIX,
        device_data_source=device_data_source(), extract_step_prefix=f"{EXTRACT_STEP} | ",
        extract_built=_EXTRACT_BUILT))


def _suffixes(text):
    """A CLI list of builds: None when absent, ALL_TOKEN for 'all', else the suffixes ('' for prod)."""
    if text is None:
        return None
    if text == ALL_TOKEN:
        return ALL_TOKEN
    return ["" if token == PROD_TOKEN else token for token in text.split(",") if token != ""]


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841
    _parser = argparse.ArgumentParser()
    _parser.add_argument("--steps", default=None,
                         help="comma-separated subset of steps, e.g. 'base,transition'; default every step")
    _parser.add_argument("--boxes", default=None,
                         help=f"window builds for the transition step, e.g. '{PROD_TOKEN},_box070' or '{ALL_TOKEN}'; "
                              "default the primary only")
    _parser.add_argument("--coverages", default=None,
                         help=f"coverage builds for the durability step, e.g. '{PROD_TOKEN}' or '{ALL_TOKEN}'; default all three")
    _args, _ = _parser.parse_known_args()
    run(
        spark,
        steps=RUN_BUTTON_STEPS if _args.steps is None else [s for s in _args.steps.split(",") if s],
        boxes=RUN_BUTTON_BOXES if _args.boxes is None else _suffixes(_args.boxes),
        coverages=_suffixes(_args.coverages),
    )
