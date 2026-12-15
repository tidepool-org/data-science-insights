"""One click: every PLN-1001 analysis on the staged tables (execution plan Step 4, run 3).

Runs, in this order, each analysis owning and wiping its output folder:

  per window build (the primary by default; --boxes for the variants)
    6-3a   Table 6.3a and the cohort flows of every population
    8-1, 8-2, 8-3, 8-4, 8-5, 8-8, IR-1   the transition analyses
  once, on the primary window build
    11-7   the comparison of the dosing strategies (8-1) with the day coverage
           requirement on every day of the window (Test Methods Section 11.7);
           written to outputs/analysis_8_1_daily_coverage beside 8-1's folder
    8-1-no-settings-criterion, 8-1-settings-record-required
           the same comparison under the two pump-settings sensitivity rules
           (MC, 2026-12-10): the windows admitted whatever their pump settings,
           guardrail violations included, and only the windows with a settings
           record in effect; written to outputs/analysis_8_1_no_settings_criterion
           and outputs/analysis_8_1_settings_record_required
    8-1-pump-settings-comparison
           the primary comparison and those two repetitions in one set of figures
           (MC, 2026-12-10); written to outputs/analysis_8_1_pump_settings_comparison
    8-1-daily-glucose-coverage-comparison
           the primary comparison and the 11-7 repetition in the same set of figures
           (the report's Appendix A.7); written to
           outputs/analysis_8_1_daily_glucose_coverage_comparison
  once, on every window build together
    8-1-segment-quality-filter-comparison
           the comparison on the 0.70, 0.80 (primary), and 0.90 window builds in the
           same set of figures (the report's Appendix A.1); it reads the three builds'
           tables itself, whatever --boxes selects, and is left out and recorded while
           a window build is not staged; written to
           outputs/analysis_8_1_across_segment_quality_filters_comparison
  per durability coverage build (--coverages; every one by default)
    8-7    adoption durability
  once
    8-6    the stable-autobolus export for the JAEB hand-off
  once, after the PLN-1001 analyses (2026-11-05)
    ir-2, ir-3   IR-1002 on the autobolus-day population
    ir-6, ir-6b  the extreme-preset outcomes and the dose response
  once, last (2026-11-17), on the production nma_user_day_analysis_ready table
    nma-7-1      the PLN-1008 cohort flow
    nma-8-1 to nma-8-4, nma-8-supp   the PLN-1008 analyses, each its four age groups
    nma-11-6                         the day boundary sensitivity of the PLN-1008 paired comparison
  once, after those (2026-12-05), on the production tables
    rfai-insulin   the outcomes by confirmed insulin class (PLN-RFAI-0001); left
                   out and recorded while the staging's insulin step has not run
  once, last (2026-12-08), on the production tables
    exercise-8-1, exercise-8-2, exercise-8-3   the exercise presets analysis: preset
                   use around workout sessions, outcomes with and without a preset,
                   and the reference setting; left out and recorded while the
                   staging's exercise step has not run

and writes outputs/run_manifest.json: the run time, the Spark version, the
hash of the code tree it ran from (production_runs/tree_manifest.py; the
local check is production_runs/verify_run_manifest.py), and the builds and
analyses run, each with the seconds it took (run_progress.py prints the run's
status at each analysis and the table of durations at the end). Every analysis reads the cohort tables through
analysis/utils/data_loading.py, which asserts their predicates, and 6-3a
asserts Table 6.3a's final stage against the loader's cohort (Gate C).

Run (Databricks Run button):
  production_runs/run_production_analyses.py                       # the primary build, every coverage
  production_runs/run_production_analyses.py --boxes all           # the primary and both window variants
  production_runs/run_production_analyses.py --boxes prod --coverages prod
  production_runs/run_production_analyses.py --analyses 6-3a,8-1   # a subset
  production_runs/run_production_analyses.py --analyses nma-7-1,nma-8-1,nma-8-2,nma-8-3,nma-8-4,nma-8-supp
"""

import argparse
import datetime as dt
import importlib.util
import json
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
        "production_runs",
    )
_FDA_ROOT = os.path.dirname(_HERE)
_ANALYSIS_DIR = os.path.join(_FDA_ROOT, "analysis")
for path in (_HERE, _ANALYSIS_DIR):
    if path not in sys.path:
        sys.path.insert(0, path)

import run_forecast  # noqa: E402
import run_progress  # noqa: E402
import run_reuse  # noqa: E402
import tree_manifest  # noqa: E402

# The analysis files by short name, in run order. A transition analysis
# runs once per window build with `suffix`; 8-7 once per coverage build
# with `suffix` and `table_suffix`; 8-6 once with no build.
TRANSITION_ANALYSES = [
    ("6-3a", "analysis_6-3a_cohort_flow.py"),
    ("8-1", "analysis_8-1_comparative_clinical_performance_and_safety_of_autobolus_vs_temporary_basal_dosing_strategies.py"),
    ("8-2", "analysis_8-2_glycemic_outcomes_during_preset_activation.py"),
    ("8-3", "analysis_8-3_preset_parameter_changes.py"),
    ("8-4", "analysis_8-4_preset_activation_duration.py"),
    ("8-5", "analysis_8-5_demographic_subgroup_analysis.py"),
    ("8-8", "analysis_8-8_carbohydrate_consumption_consistency.py"),
    ("ir-1", "analysis_ir-1_preset_characterization.py"),
]
# The sensitivity analyses of the transition comparison that are a second run of an
# analysis with one argument changed: (name, file, the argument). Each runs once, on the
# primary window build, and writes to its own output folder. The one exception reads every
# window build (SENSITIVITY_ANALYSES_ACROSS_WINDOW_BUILDS, below).
TRANSITION_SENSITIVITY_ANALYSES = [
    # Test Methods Section 11.7 (NMA decisions D33 and D38): every day of the window at the day floor
    ("11-7", TRANSITION_ANALYSES[1][1], {"coverage_rule": "daily"}),
    # The pump-settings criterion of the window (MC, 2026-12-10), bracketed: the settings not
    # read, so the windows with a guardrail violation are admitted; and a settings record in
    # effect required, so the windows whose settings were never read are left out
    ("8-1-no-settings-criterion", TRANSITION_ANALYSES[1][1], {"settings_rule": "no_criterion"}),
    ("8-1-settings-record-required", TRANSITION_ANALYSES[1][1], {"settings_rule": "record_required"}),
    # The primary comparison beside those two repetitions, in figures (MC, 2026-12-10); it reads
    # the three cohorts itself and no output of the runs above
    ("8-1-pump-settings-comparison", "analysis_8-1_sensitivity_comparison.py", {"comparison": "pump_settings"}),
    # The primary comparison beside the 11-7 repetition, in the same figures (the report's
    # Appendix A.7); it reads the two cohorts itself
    ("8-1-daily-glucose-coverage-comparison", "analysis_8-1_sensitivity_comparison.py", {"comparison": "daily_glucose_coverage"}),
    # The comparison on the three window builds, in the same figures (the report's Appendix A.1);
    # it reads the cohort of each build itself, so it runs once and not per build
    ("8-1-segment-quality-filter-comparison", "analysis_8-1_sensitivity_comparison.py", {"comparison": "segment_quality_filter"}),
]
DURABILITY_ANALYSIS = ("8-7", "analysis_8-7_autobolus_adoption_durability.py")
STABLE_ANALYSIS = ("8-6", "analysis_8-6_socioeconomic_subgroup_analysis.py")
# The interactive-review analyses, after the PLN-1001 ones, each once on the
# production tables (box-independent): IR-1002's two, then IR-6 and IR-6B.
INTERACTIVE_REVIEW_ANALYSES = [
    ("ir-2", "analysis_ir-2_guardrail_group_outcomes.py"),
    ("ir-3", "analysis_ir-3_preset_characterization_ab_days.py"),
    ("ir-6", "analysis_ir-6_extreme_preset_outcomes.py"),
    ("ir-6b", "analysis_ir-6b_dose_response.py"),
]
# The PLN-1008 analyses (2026-11-17, merge plan step 3), last, each once on the
# production nma_user_day_analysis_ready table through its `main(spark)`, the
# entry point every PLN-1008 analysis has: 7-1's flow, then 8-1 to 8-4 and the
# supplement, each running its four age groups (all ages, pediatric, adult, age unknown).
NMA_ANALYSES = [
    ("nma-7-1", "analysis_nma_7-1_cohort_flow.py"),
    ("nma-8-1", "analysis_nma_8-1_glycemic_outcomes_vs_carb_entry.py"),
    ("nma-8-2", "analysis_nma_8-2_by_delivery_strategy.py"),
    ("nma-8-3", "analysis_nma_8-3_tdd_stratified.py"),
    ("nma-8-4", "analysis_nma_8-4_by_delivery_strategy_stratified.py"),
    ("nma-8-supp", "analysis_nma_8-supp_finding_explanation.py"),
    # the day boundary sensitivity (NMA decision D45): needs the snapshots of the shifted cohort
    # tables, which the staging step nma_day_boundary writes
    ("nma-11-6", "analysis_nma_11-6_day_boundary_sensitivity.py"),
]
# The analyses of the FDA Additional Information request (2026-12-05), after every other one,
# each once on the production tables. The insulin class analysis reads analysis 8-1's tables of
# the same run, so it runs after 8-1.
RFAI_ANALYSES = [
    ("rfai-insulin", "analysis_rfai_insulin_class_outcomes.py"),
]
# The tables the staging's last step, insulin, builds for the insulin class analysis. Until
# that step has run, the analysis is left out and recorded, as an unstaged durability build is.
RFAI_STAGED_TABLES = [
    "dev.fda_510k_rwd.dosing_day_insulin_cohort",
    "dev.fda_510k_rwd.glycemic_endpoints_dosing_days_insulin",
    "dev.fda_510k_rwd.transition_insulin_cohort",
]
# The exercise presets analysis (2026-12-08), after every other one, each once on the
# production tables.
EXERCISE_ANALYSES = [
    ("exercise-8-1", "analysis_exercise_8-1_preset_use.py"),
    ("exercise-8-2", "analysis_exercise_8-2_outcomes_with_and_without_presets.py"),
    ("exercise-8-3", "analysis_exercise_8-3_reference_setting.py"),
]
# The tables the staging's exercise step builds for those analyses. Until that step has run,
# they are left out and recorded, as the insulin class analysis is.
EXERCISE_STAGED_TABLES = [
    "dev.fda_510k_rwd.exercise_sessions",
    "dev.fda_510k_rwd.exercise_record_counts",
    "dev.fda_510k_rwd.exercise_override_recording",
    "dev.fda_510k_rwd.glycemic_endpoints_exercise_sessions",
    "dev.fda_510k_rwd.exercise_glucose_trace",
]
ANALYSIS_NAMES = ([name for name, _ in TRANSITION_ANALYSES] + [name for name, _, _ in TRANSITION_SENSITIVITY_ANALYSES]
                  + [DURABILITY_ANALYSIS[0], STABLE_ANALYSIS[0]]
                  + [name for name, _ in INTERACTIVE_REVIEW_ANALYSES] + [name for name, _ in NMA_ANALYSES]
                  + [name for name, _ in RFAI_ANALYSES] + [name for name, _ in EXERCISE_ANALYSES])

# The window builds and the coverage builds, by suffix (run_all_boxes.py and
# run_all_coverages.py name them); the default window build is the primary
# only, the default coverage builds every one (as the staging driver).
BOX_SUFFIXES = ["", "_box070", "_box090"]
COVERAGE_SUFFIXES = ["", "_cov070", "_cov090", "_allversions"]
DEFAULT_BOXES = [""]
PROD_TOKEN = "prod"
ALL_TOKEN = "all"
# The sensitivity analyses that read the tables of more window builds than the primary one, each
# with the builds it reads. Such an analysis runs whatever window builds the run selects, because
# it reads the builds' staged tables and no output of this run. The variant builds are staged
# only when the staging driver is asked for them, so until every build it reads is staged the
# analysis is left out and recorded, as the insulin class analysis is.
SENSITIVITY_ANALYSES_ACROSS_WINDOW_BUILDS = {
    "8-1-segment-quality-filter-comparison": list(BOX_SUFFIXES),
}
# The tables of a window build that those analyses read (the transition loader's two tables,
# analysis/utils/data_loading.py load_transition_endpoints), by suffix.
WINDOW_BUILD_TABLES = [
    "dev.fda_510k_rwd.transition_cohort{suffix}",
    "dev.fda_510k_rwd.glycemic_endpoints_transition{suffix}",
]

MANIFEST_PATH = os.path.join("outputs", "run_manifest.json")
# The schema whose record of earlier builds decides whether an analysis runs again (run_reuse.py).
CATALOG = "dev.fda_510k_rwd"
# What the Run button runs: it passes no arguments, so this selection stands in for
# --analyses (None means every analysis). Set for the run at hand and recorded in the
# history with the run; the CLI's --analyses overrides it. Every analysis that is not held
# back, the PLN-1008 ones included (NMA decision D59, 2026-12-07). From 2026-11-18 to
# 2026-12-07 the PLN-1008 analyses were left out and run on the laptop, because they took
# hours on Databricks; the cause was the metadata Spark Connect puts on a converted table
# (D58), and with it removed they run at about the laptop's speed.
# Analyses a run leaves out unless they are named in `analyses`, as the staging driver's
# HELD_BACK_STEPS. MC held back the insulin class analysis on 2026-12-05 and included it
# again on 2026-12-07; none is held back now.
HELD_BACK_ANALYSES = []
RUN_BUTTON_ANALYSES = [name for name in ANALYSIS_NAMES if name not in HELD_BACK_ANALYSES]
# The window builds the Run button runs, standing in for --boxes (None means DEFAULT_BOXES,
# the primary only). 2026-11-18: every build, for the variants' flow tables.
RUN_BUTTON_BOXES = list(BOX_SUFFIXES)


def load_analysis(filename):
    """Load an analysis module by path (the file names carry hyphens)."""
    path = os.path.join(_ANALYSIS_DIR, filename)
    module_name = "production_" + filename.replace("-", "_")[:-3]
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"could not load analysis module from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# The staged table a durability build is read from, by suffix.
DURABILITY_TABLE = "dev.fda_510k_rwd.autobolus_durability{suffix}"


def durability_build_is_staged(spark, suffix):
    """Whether the durability table of a build exists. A build added to the
    code is absent until the next staging run; the driver leaves it out and
    records that, so the other analyses still run (2026-12-04)."""
    return spark.catalog.tableExists(DURABILITY_TABLE.format(suffix=suffix))


def window_build_is_staged(spark, suffix):
    """Whether every table of WINDOW_BUILD_TABLES exists for a window build (2026-12-10)."""
    return all(spark.catalog.tableExists(table.format(suffix=suffix)) for table in WINDOW_BUILD_TABLES)


def insulin_tables_are_staged(spark):
    """Whether every table of RFAI_STAGED_TABLES exists (2026-12-05)."""
    return all(spark.catalog.tableExists(table) for table in RFAI_STAGED_TABLES)


def exercise_tables_are_staged(spark):
    """Whether every table of EXERCISE_STAGED_TABLES exists (2026-12-08)."""
    return all(spark.catalog.tableExists(table) for table in EXERCISE_STAGED_TABLES)


def run(spark, boxes=None, coverages=None, analyses=None, load=load_analysis, manifest_path=MANIFEST_PATH,
        is_staged=durability_build_is_staged, insulin_is_staged=insulin_tables_are_staged,
        exercise_is_staged=exercise_tables_are_staged, window_is_staged=window_build_is_staged, reuse=None):
    """Run the selected analyses on the selected builds and write the manifest.

    `boxes` and `coverages` are lists of suffixes ("" the primary) or None
    for the defaults; `analyses` a list of short names or None for every
    one. `load` is the module loader (the tests pass a stub).

    An analysis on a build runs again only when something it depends on changed
    (run_reuse.py): its code and the constants it reads, the tables it reads, the files of
    this project it reads (another analysis's tables, for one that checks itself against
    them), and the tables and figures it wrote. A kept analysis says so in the manifest, with
    the run that built it. `reuse` is the run's use of that record; None makes one on the
    production record table, following run_reuse's two switches.
    """
    boxes = list(DEFAULT_BOXES) if boxes is None else list(boxes)
    coverages = list(COVERAGE_SUFFIXES) if coverages is None else list(coverages)
    if analyses is None:
        analyses = [name for name in ANALYSIS_NAMES if name not in HELD_BACK_ANALYSES]
        held_back = [name for name in ANALYSIS_NAMES if name in HELD_BACK_ANALYSES]
        if held_back:
            print(f"[production analyses] held back, not run: {', '.join(held_back)} (HELD_BACK_ANALYSES)")
    else:
        analyses = list(analyses)
    for label, chosen, known in (("box", boxes, BOX_SUFFIXES), ("coverage", coverages, COVERAGE_SUFFIXES),
                                 ("analysis", analyses, ANALYSIS_NAMES)):
        unknown = sorted(set(chosen) - set(known))
        if unknown:
            raise ValueError(f"unknown {label}(es) {unknown}; known: {known}")

    started = dt.datetime.now(dt.timezone.utc)
    runs = []
    not_staged = []
    if DURABILITY_ANALYSIS[0] in analyses:
        not_staged = [suffix for suffix in coverages if not is_staged(spark, suffix)]
        coverages = [suffix for suffix in coverages if suffix not in not_staged]
        for suffix in not_staged:
            print(f"[production analyses] 8-7 on coverage build {suffix or PROD_TOKEN} LEFT OUT: "
                  f"{DURABILITY_TABLE.format(suffix=suffix)} is not staged (run the staging driver's durability step)")
    analyses_not_staged = []
    # An analysis across window builds needs every build it reads; the builds are looked up
    # only when the analysis is selected.
    for name, builds_read in SENSITIVITY_ANALYSES_ACROSS_WINDOW_BUILDS.items():
        if name not in analyses:
            continue
        builds_not_staged = [suffix for suffix in builds_read if not window_is_staged(spark, suffix)]
        if builds_not_staged:
            analyses_not_staged = analyses_not_staged + [name]
            print(f"[production analyses] {name} LEFT OUT: window build(s) "
                  f"{', '.join(suffix or PROD_TOKEN for suffix in builds_not_staged)} not staged, a table of "
                  f"{[table.format(suffix=suffix) for suffix in builds_not_staged for table in WINDOW_BUILD_TABLES]} "
                  f"is missing (run the staging driver's transition step with --boxes {ALL_TOKEN})")
    rfai_selected = [name for name, _ in RFAI_ANALYSES if name in analyses]
    if rfai_selected and not insulin_is_staged(spark):
        analyses_not_staged = analyses_not_staged + rfai_selected
        print(f"[production analyses] {', '.join(rfai_selected)} LEFT OUT: a table of {RFAI_STAGED_TABLES} "
              f"is not staged (run the staging driver's insulin step)")
    exercise_selected = [name for name, _ in EXERCISE_ANALYSES if name in analyses]
    if exercise_selected and not exercise_is_staged(spark):
        analyses_not_staged = analyses_not_staged + exercise_selected
        print(f"[production analyses] {', '.join(exercise_selected)} LEFT OUT: a table of {EXERCISE_STAGED_TABLES} "
              f"is not staged (run the staging driver's exercise step)")
    planned = (len(boxes) * sum(1 for name, _ in TRANSITION_ANALYSES if name in analyses)
               + sum(1 for name, _, _ in TRANSITION_SENSITIVITY_ANALYSES if name in analyses and name not in analyses_not_staged)
               + (len(coverages) if DURABILITY_ANALYSIS[0] in analyses else 0)
               + (1 if STABLE_ANALYSIS[0] in analyses else 0)
               + sum(1 for name, _ in INTERACTIVE_REVIEW_ANALYSES + NMA_ANALYSES if name in analyses)
               + sum(1 for name in rfai_selected + exercise_selected if name not in analyses_not_staged))
    progress = run_progress.RunProgress("production_analyses:" + ",".join(analyses), total=planned)
    if reuse is None:
        reuse = run_reuse.for_run(spark, _FDA_ROOT, CATALOG, f"production analyses {started.isoformat(timespec='seconds')}")
    # The earlier run's times, added over what this run will build and what it will keep (run_forecast.py).
    run_forecast.announce(reuse, progress, prefix="[production analyses] ")

    def run_analysis(name, build, entry, **arguments):
        """Run one analysis on one build unless the record shows it need not run, and add its
        line to the manifest. A kept analysis's line carries when and by which run it was built."""
        reuse.call(entry, spark, **arguments)
        outcome = reuse.outcomes[-1]
        run_forecast.note(progress, reuse, [outcome])      # the build this step held, for the next run's estimate
        if not outcome["built"]:
            progress.mark_open_step_kept()
        line = {"analysis": name, "build": build, "seconds": round(progress.end_step(), 1)}
        if not outcome["built"]:
            line.update({"kept": True, "built_at_utc": outcome["built_at_utc"], "built_by_run": outcome["run"]})
        runs.append(line)

    for suffix in boxes:
        for name, filename in TRANSITION_ANALYSES:
            if name not in analyses:
                continue
            print("=" * 72)
            progress.step(f"[production analyses] {name} on window build {suffix or PROD_TOKEN}")
            print("=" * 72)
            run_analysis(name, suffix, load(filename).run_in_databricks, suffix=suffix)
    for name, filename, argument in TRANSITION_SENSITIVITY_ANALYSES:
        if name not in analyses or name in analyses_not_staged:
            continue
        builds_read = SENSITIVITY_ANALYSES_ACROSS_WINDOW_BUILDS.get(name, [""])
        print("=" * 72)
        progress.step(f"[production analyses] {name} on "
                      + ("the primary window build" if builds_read == [""]
                         else f"the window builds {', '.join(suffix or PROD_TOKEN for suffix in builds_read)}"))
        print("=" * 72)
        # an analysis across window builds names its builds itself and takes no suffix of its own
        run_analysis(name, "", load(filename).run_in_databricks, suffix="", **argument)
    if DURABILITY_ANALYSIS[0] in analyses:
        for suffix in coverages:
            print("=" * 72)
            progress.step(f"[production analyses] 8-7 on coverage build {suffix or PROD_TOKEN}")
            print("=" * 72)
            run_analysis("8-7", suffix, load(DURABILITY_ANALYSIS[1]).run_in_databricks, suffix=suffix, table_suffix=suffix)
    if STABLE_ANALYSIS[0] in analyses:
        print("=" * 72)
        progress.step("[production analyses] 8-6 export for the JAEB hand-off")
        print("=" * 72)
        run_analysis("8-6", "", load(STABLE_ANALYSIS[1]).run_in_databricks)
    for name, filename in INTERACTIVE_REVIEW_ANALYSES:
        if name not in analyses:
            continue
        print("=" * 72)
        progress.step(f"[production analyses] {name} on the production tables")
        print("=" * 72)
        run_analysis(name, "", load(filename).run_in_databricks)
    for name, filename in NMA_ANALYSES:
        if name not in analyses:
            continue
        print("=" * 72)
        progress.step(f"[production analyses] {name} on the production analysis-ready table")
        print("=" * 72)
        run_analysis(name, "", load(filename).main)
    for name, filename in RFAI_ANALYSES + EXERCISE_ANALYSES:
        if name not in analyses or name in analyses_not_staged:
            continue
        print("=" * 72)
        progress.step(f"[production analyses] {name} on the production tables")
        print("=" * 72)
        run_analysis(name, "", load(filename).run_in_databricks)

    progress.finish()
    reuse.print_summary()
    manifest = {
        "run_started_utc": started.isoformat(timespec="seconds"),
        "run_finished_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "spark_version": getattr(spark, "version", None),
        "code_root": _FDA_ROOT,
        **tree_manifest.tree_manifest(_FDA_ROOT),
        "runs": runs,
        "durability_builds_not_staged": not_staged,
        "analyses_not_staged": analyses_not_staged,
    }
    os.makedirs(os.path.dirname(manifest_path), exist_ok=True)
    with open(manifest_path, "w") as handle:
        json.dump(manifest, handle, indent=2)
    print(f"[production analyses] manifest written to {manifest_path}: tree {manifest['tree_sha256'][:12]}, "
          f"{len(runs)} run(s)")
    if not_staged:
        print(f"[production analyses] NOT RUN, durability build(s) not staged: {', '.join(s or PROD_TOKEN for s in not_staged)}")
    if analyses_not_staged:
        print(f"[production analyses] NOT RUN, tables not staged: {', '.join(analyses_not_staged)}")
    return manifest


def _suffixes(text, known):
    """A CLI list of builds: None when absent, every known suffix for 'all',
    else the suffixes ('prod' for the primary)."""
    if text is None:
        return None
    if text == ALL_TOKEN:
        return list(known)
    return ["" if token == PROD_TOKEN else token for token in text.split(",") if token != ""]


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841
    _parser = argparse.ArgumentParser()
    _parser.add_argument("--boxes", default=None,
                         help=f"window builds, e.g. '{PROD_TOKEN},_box070' or '{ALL_TOKEN}'; default the primary only")
    _parser.add_argument("--coverages", default=None,
                         help=f"coverage builds for 8-7, e.g. '{PROD_TOKEN}' or '{ALL_TOKEN}'; default every one")
    _parser.add_argument("--analyses", default=None,
                         help=f"comma-separated subset of {', '.join(ANALYSIS_NAMES)}; default every one")
    _args, _ = _parser.parse_known_args()
    run(
        spark,
        boxes=RUN_BUTTON_BOXES if _args.boxes is None else _suffixes(_args.boxes, BOX_SUFFIXES),
        coverages=_suffixes(_args.coverages, COVERAGE_SUFFIXES),
        analyses=RUN_BUTTON_ANALYSES if _args.analyses is None else [a for a in _args.analyses.split(",") if a],
    )
