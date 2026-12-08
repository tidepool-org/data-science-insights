"""The numbers a methods text states, read from the code that applies them.

    python3 FDA_real_world_data/reports/method_constants.py "<data root>"

A methods section says "at least 3 automated boluses" or "201 of 288 readings". Typed by hand,
such a number drifts from the code (the methods review of 2026-11-20 found several that had).
This script reads each number from the line of code that sets it and writes them to the data
root, where a section reads them like any other source (report tools, `cell(...)`), so a
methods text cannot state a threshold the code does not use, and a threshold that moves or
disappears in the code stops the build here.

What is read, and how:
  a module-level constant    NAME = <expression of literals and earlier constants>, evaluated
                             from the file's syntax tree; the module is never imported, so a
                             staging script that needs Spark is read as text
  a literal inside SQL       one regular expression with one group, which must match the file
                             exactly once
  a dictionary of limits     the pump-settings guardrails, taken whole
  a function's default       a keyword default in a function definition

What is written into <data root>:
  code/<path from the subproject folder>   a copy of every file read, so the values travel with
                                           the code they came from and the render record holds it
  derived/method_constants.csv             label, value, description; the description names the
                                           file and line. With its .inputs.json of file hashes,
                                           so a stale file fails the render (report tools).
  derived/guardrail_limits.csv             parameter, unit, minimum, maximum
  derived/exercise_constants.csv           the exercise presets plan's labels (read as source "ex"),
                                           in the layout of method_constants.csv, with its own
                                           .inputs.json

A section's derived.py (with the report sources, on Drive) calls `write(data_root)`.
build_report.py puts this folder on the path of that script.
"""

import ast
import csv
import os
import re
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SUBPROJECT = os.path.dirname(HERE)                      # FDA_real_world_data
CODE_FOLDER = "code"
CONSTANTS_FILE = os.path.join("derived", "method_constants.csv")
GUARDRAILS_FILE = os.path.join("derived", "guardrail_limits.csv")
EXERCISE_FILE = os.path.join("derived", "exercise_constants.csv")
SAFE_BUILTINS = {"int": int, "float": float, "round": round, "len": len, "min": min, "max": max}

STAGING = "data_staging"
ANALYSIS = "analysis"
RUNS = "production_runs"
COHORT = f"{STAGING}/cohort_constants.py"
DAY_TABLE = f"{STAGING}/export_loop_recommendations.py"
DOSES = f"{STAGING}/export_loop_dose_classification.py"
GLUCOSE = f"{STAGING}/export_cbg_from_loop.py"
ENDPOINTS = f"{STAGING}/compute_glycemic_endpoints.py"
WINDOWS = f"{STAGING}/export_valid_transition_segments.py"
STABLE = f"{STAGING}/export_stable_autobolus_segments.py"
DURABILITY = f"{STAGING}/export_autobolus_durability.py"
EVENT_TIMES = f"{STAGING}/export_autobolus_event_times.py"
GUARDRAILS = f"{STAGING}/export_segments_within_guardrails.py"
DAY_CLASSES = f"{STAGING}/export_nma_user_day_classification.py"
STATISTICS = f"{ANALYSIS}/utils/statistics.py"
LOADERS = f"{ANALYSIS}/utils/data_loading.py"
SUBGROUPS = f"{ANALYSIS}/analysis_8-5_demographic_subgroup_analysis.py"
INSULIN_STRATA = f"{ANALYSIS}/analysis_nma_8-3_tdd_stratified.py"
STRATA = f"{ANALYSIS}/utils/strata.py"
ACTIVATIONS = f"{STAGING}/export_overrides_from_transitions.py"
ACTIVATION_GLUCOSE = f"{STAGING}/export_cbg_from_overrides.py"
PRESET_GUARDRAILS = f"{STAGING}/export_override_guardrail_flags.py"
EXTREME_PRESETS = f"{STAGING}/export_extreme_preset_cohort.py"
EPISODES = f"{STAGING}/export_dose_response_episodes.py"
EPISODE_ANALYSIS = f"{ANALYSIS}/analysis_ir-6b_dose_response.py"
COMPARISON = f"{ANALYSIS}/analysis_8-1_comparative_clinical_performance_and_safety_of_autobolus_vs_temporary_basal_dosing_strategies.py"
DIAGNOSIS_SERIES = f"{ANALYSIS}/utils/diagnosis_series.py"
CARBOHYDRATE_CONSISTENCY = f"{ANALYSIS}/analysis_8-8_carbohydrate_consumption_consistency.py"
INSULIN_CLASS = f"{ANALYSIS}/analysis_rfai_insulin_class_outcomes.py"
FILTER_BUILDS = f"{RUNS}/run_all_boxes.py"
COVERAGE_BUILDS = f"{RUNS}/run_all_coverages.py"


# ---------------------------------------------------------------- reading the code

def source_text(relative_path):
    with open(os.path.join(SUBPROJECT, relative_path), encoding="utf-8") as handle:
        return handle.read()


def module_constants(relative_path):
    """{name: (value, line)} for every module-level NAME = <expression> that evaluates from
    literals and the constants above it. Nothing is imported or run beyond those expressions."""
    found, namespace = {}, {}
    for node in ast.parse(source_text(relative_path)).body:
        if not (isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)):
            continue
        try:
            value = eval(compile(ast.Expression(node.value), relative_path, "eval"), {"__builtins__": SAFE_BUILTINS}, dict(namespace))
        except Exception:
            continue
        namespace[node.targets[0].id] = value
        found[node.targets[0].id] = (value, node.lineno)
    return found


def constant(relative_path, name):
    constants = module_constants(relative_path)
    if name not in constants:
        raise LookupError(f"{relative_path} no longer sets {name} as a constant")
    return constants[name]


def literal(relative_path, pattern):
    """(text of the one group, line) of a pattern that must match the file exactly once."""
    text = source_text(relative_path)
    matches = list(re.finditer(pattern, text))
    if len(matches) != 1:
        raise LookupError(f"{relative_path}: {len(matches)} match(es) for {pattern!r}, expected 1")
    return matches[0].group(1), text[:matches[0].start()].count("\n") + 1


def default_argument(relative_path, function, argument):
    """(value, line) of a keyword default in a function definition."""
    for node in ast.walk(ast.parse(source_text(relative_path))):
        if isinstance(node, ast.FunctionDef) and node.name == function:
            names = [a.arg for a in node.args.args]
            defaults = dict(zip(names[len(names) - len(node.args.defaults):], node.args.defaults))
            defaults.update({a.arg: d for a, d in zip(node.args.kwonlyargs, node.args.kw_defaults) if d is not None})
            if argument in defaults:
                return ast.literal_eval(defaults[argument]), defaults[argument].lineno
    raise LookupError(f"{relative_path}: {function} has no default for {argument}")


def version_text(version_int):
    """major.minor.patch of the staging's version integer (major*1000000 + minor*1000 + patch)."""
    return f"{version_int // 1000000}.{(version_int // 1000) % 1000}.{version_int % 1000}"


# ---------------------------------------------------------------- the constants

def _collector(rows):
    """The three ways a row is added to `rows`: a value found with its line, a module-level
    constant, and a literal inside SQL."""
    def add(label, found, what, relative_path, convert=None):
        value, line = found
        rows.append((label, convert(value) if convert else value, what, relative_path, line))

    def from_constant(label, relative_path, name, what, convert=None):
        add(label, constant(relative_path, name), what, relative_path, convert)

    def from_literal(label, relative_path, pattern, what, convert=None):
        add(label, literal(relative_path, pattern), what, relative_path, convert)

    return add, from_constant, from_literal


def collect():
    """[(label, value, what it is, file, line)] for every number the methods text states."""
    rows = []
    add, from_constant, from_literal = _collector(rows)

    # --- glucose readings
    from_literal("glucose_plausible_minimum", GLUCOSE, r"cbg_mg_dl BETWEEN (\d+) AND \d+ AS is_plausible", "lowest glucose value treated as plausible, mg/dL")
    from_literal("glucose_plausible_maximum", GLUCOSE, r"cbg_mg_dl BETWEEN \d+ AND (\d+) AS is_plausible", "highest glucose value treated as plausible, mg/dL")
    from_literal("glucose_interval_minutes", GLUCOSE, r"INTERVAL '(\d+)' MINUTE \* FLOOR\(MINUTE\(cbg_timestamp\) / \d+\)", "length of the interval that keeps one glucose reading, minutes")
    from_constant("glucose_conversion_factor", COHORT, "MMOL_TO_MGDL", "mg/dL per mmol/L applied to every glucose value")
    from_constant("readings_per_day", COHORT, "SAMPLES_PER_DAY", "glucose readings a sensor produces in a day")
    from_constant("coverage_fraction", COHORT, "MIN_CGM_COVERAGE", "share of expected glucose readings required")
    from_constant("day_minimum_readings", COHORT, "MIN_DAILY_CBG_COUNT", "glucose readings required of a day")
    from_constant("period_minimum_readings", COHORT, "MIN_CBG_COUNT", "glucose readings required of a 14-day period")

    # --- carbohydrate entries
    from_constant("carbohydrate_entry_minimum_grams", COHORT, "CARB_ENTRY_MIN_GRAMS", "smallest carbohydrate entry counted, grams")
    from_constant("carbohydrate_entry_maximum_grams", COHORT, "CARB_ENTRY_MAX_GRAMS", "largest carbohydrate entry counted, grams")

    # --- automated doses and the day classes
    from_constant("decision_window_seconds", DOSES, "DECISION_WINDOW_SECONDS", "seconds after a Loop dosing decision within which a dose is matched to it")
    from_constant("user_bolus_window_seconds", DOSES, "USER_BOLUS_WINDOW_SECONDS", "seconds either side of a user-bolus decision that rule out the match")
    from_constant("autobolus_day_minimum_boluses", DAY_TABLE, "AUTOBOLUS_DAY_MIN_BOLUSES", "automated boluses that make a day an autobolus day")
    from_constant("unmarked_boluses_minimum_count", DAY_TABLE, "UNRECOGNISED_AUTOMATED_MIN_BOLUSES", "boluses with no marker in a day at which they are taken to resemble automated dosing")
    from_constant("unmarked_boluses_maximum_median_units", DAY_TABLE, "UNRECOGNISED_AUTOMATED_MAX_MEDIAN_UNITS", "median size under which boluses with no marker resemble automated dosing, units")

    # --- inclusion criteria
    from_constant("loop_version_limit", COHORT, "MAX_LOOP_VERSION_INT", "Loop version a day or window must be below", version_text)
    from_constant("missing_version_date", COHORT, "MAX_SEG2_END_DATE", "date before which a day or window with no Loop version is kept")
    from_constant("minimum_age_years", COHORT, "MIN_AGE_YEARS", "minimum age, years")
    from_constant("maximum_plausible_age_years", COHORT, "MAX_PLAUSIBLE_AGE_YEARS", "age above which a date of birth is treated as unknown, years")
    from_constant("pediatric_age_limit_years", COHORT, "PEDIATRIC_AGE_CUTOFF_YEARS", "age below which a user-day is pediatric, years")
    from_constant("minimum_days_per_user", COHORT, "MIN_USER_ELIGIBLE_DAYS", "days with enough glucose data a user must contribute")
    from_literal("days_per_year", COHORT, r"DATEDIFF\(\{day\}, \{dob\}\) / ([0-9.]+)\)", "days per year in the computation of an age")
    from_constant("minimum_users_reported", DIAGNOSIS_SERIES, "MIN_USERS_PER_SERIES", "users below which a diagnosis group's statistics are withheld")

    # --- the transition window
    from_constant("period_days", COHORT, "SEGMENT_DAYS", "days in each period of a transition window")
    from_constant("period_minimum_days_of_strategy", WINDOWS, "DEFAULT_MIN_PERIOD_DAYS", "days of the expected dosing strategy a period needs")
    from_literal("filter_looser_days", FILTER_BUILDS, r'\("_box070",\s*(\d+)\)', "days of the expected strategy in the looser sensitivity setting")
    from_literal("filter_stricter_days", FILTER_BUILDS, r'\("_box090",\s*(\d+)\)', "days of the expected strategy in the stricter sensitivity setting")

    # --- stable autobolus periods and adoption durability
    from_constant("stable_minimum_days_after_first_autobolus", STABLE, "MIN_DAYS_AFTER_FIRST_AUTOBOLUS", "days after the first autobolus day before a stable period may start")
    from_literal("adoption_days", DURABILITY, r"(\d+) AS adoption_window_days", "consecutive days that mark adoption")
    from_literal("adoption_share", DURABILITY, r"([0-9.]+) AS adoption_threshold", "share of the adoption days that must be autobolus days")
    from_literal("follow_up_minimum_days", DURABILITY, r"(\d+) AS min_followup_days", "days of follow-up after adoption")
    from_literal("final_period_days", DURABILITY, r"(\d+) AS final_period_days", "days in the final period")
    from_literal("discontinuation_temp_basal_share", DURABILITY, r"([0-9.]+) AS discontinuation_threshold", "share of days not autobolus in the final period that marks discontinuation")
    from_constant("durability_dosing_coverage", DURABILITY, "DEFAULT_MIN_COVERAGE", "share of the final period's days that must carry dosing data")
    from_literal("durability_coverage_looser", COVERAGE_BUILDS, r'\("_cov070",\s*([0-9.]+)\)', "dosing-data coverage in the looser sensitivity setting")
    from_literal("durability_coverage_stricter", COVERAGE_BUILDS, r'\("_cov090",\s*([0-9.]+)\)', "dosing-data coverage in the stricter sensitivity setting")
    from_literal("retention_trailing_weeks", EVENT_TIMES, r"(\d+) AS trailing_weeks", "weeks in the trailing window of the retention curve")
    from_literal("retention_autobolus_share", EVENT_TIMES, r"([0-9.]+) AS discontinuation_threshold", "trailing autobolus share at or below which the retention curve records discontinuation")

    # --- endpoints
    from_literal("range_very_low", ENDPOINTS, r"cbg_mg_dl < (\d+) THEN 1 ELSE 0 END\) \* 100\.0 / COUNT\(\*\) AS tbr_very_low", "upper bound of very low glucose, mg/dL")
    from_literal("range_low", ENDPOINTS, r"cbg_mg_dl < (\d+) THEN 1 ELSE 0 END\) \* 100\.0 / COUNT\(\*\) AS tbr,", "upper bound of low glucose, mg/dL")
    from_literal("range_target_minimum", ENDPOINTS, r"cbg_mg_dl >= (\d+) AND cbg_mg_dl <= \d+ THEN 1 ELSE 0 END\) \* 100\.0 / COUNT\(\*\) AS tir", "lower bound of the target range, mg/dL")
    from_literal("range_target_maximum", ENDPOINTS, r"cbg_mg_dl >= \d+ AND cbg_mg_dl <= (\d+) THEN 1 ELSE 0 END\) \* 100\.0 / COUNT\(\*\) AS tir", "upper bound of the target range, mg/dL")
    from_literal("range_very_high", ENDPOINTS, r"cbg_mg_dl > (\d+) THEN 1 ELSE 0 END\) \* 100\.0 / COUNT\(\*\) AS tar_very_high", "lower bound of very high glucose, mg/dL")
    add("hypoglycemic_event_start", default_argument(ENDPOINTS, "_compute_hypo_events", "threshold_start"), "glucose below which readings start a hypoglycemic event, mg/dL", ENDPOINTS)
    add("hypoglycemic_event_end", default_argument(ENDPOINTS, "_compute_hypo_events", "threshold_end"), "glucose at or above which readings end a hypoglycemic event, mg/dL", ENDPOINTS)
    add("hypoglycemic_event_readings", default_argument(ENDPOINTS, "_compute_hypo_events", "consec"), "consecutive readings that start or end a hypoglycemic event", ENDPOINTS)
    from_constant("hypoglycemic_event_gap_minutes", COHORT, "HYPOGLYCEMIC_EVENT_MAX_GAP_MINUTES", "gap between readings that breaks a run of readings in hypoglycemic-event detection, minutes")
    from_constant("day_boundary_first_shift_hours", COHORT, "DAY_BOUNDARY_SHIFT_HOURS", "hours after midnight UTC at which a day begins in the first day boundary build", lambda shifts: shifts[0])
    from_constant("day_boundary_second_shift_hours", COHORT, "DAY_BOUNDARY_SHIFT_HOURS", "hours after midnight UTC at which a day begins in the second day boundary build", lambda shifts: shifts[1])

    # --- user-days with and without meal announcement
    from_literal("high_announcement_carbohydrate_entries", DAY_CLASSES, r"carb_entry_count >= (\d+) AND bolus_entry_count >= \d+\) AS in_ce_ge3_be_ge3", "carbohydrate entries of a high meal-announcement day")
    from_literal("high_announcement_bolus_entries", DAY_CLASSES, r"carb_entry_count >= \d+ AND bolus_entry_count >= (\d+)\) AS in_ce_ge3_be_ge3", "bolus entries of a high meal-announcement day")
    from_constant("matched_comparator_half_window_days", LOADERS, "NMA_WINDOW_HALF", "days either side of a day without meal announcement from which its matched comparator days are taken")
    from_constant("rolling_reference_days", INSULIN_STRATA, "ROLL_WINDOW_DAYS", "days in the rolling reference for total daily insulin")
    from_constant("rolling_reference_minimum_days", INSULIN_STRATA, "ROLL_MIN_DAYS", "days the rolling reference needs")
    from_constant("insulin_reference_minimum_days", STRATA, "MIN_REF_DAYS", "days with a total daily insulin a user needs to be stratified")

    # --- subgroups and carbohydrate consistency
    from_literal("age_band_children_below", SUBGROUPS, r'if age < (\d+):\n\s+return "Children', "age below which a user is in the children band, years")
    from_literal("age_band_adolescents_below", SUBGROUPS, r'elif age < (\d+):\n\s+return "Adolescents', "age below which a user is in the adolescent band, years")
    from_literal("age_band_adults_below", SUBGROUPS, r'elif age < (\d+):\n\s+return "Adults', "age below which a user is in the adult band, years")
    from_literal("duration_band_early_below", SUBGROUPS, r'if yld < (\d+):\n\s+return "Early', "years with diabetes below which a user is in the early band")
    from_literal("duration_band_established_to", SUBGROUPS, r'elif yld <= (\d+):\n\s+return "Established', "years with diabetes up to which a user is in the established band")
    from_constant("carbohydrate_change_share", CARBOHYDRATE_CONSISTENCY, "CHO_CHANGE_THRESHOLD", "change in daily carbohydrate up to which a user's intake is consistent")

    # --- preset activations
    from_constant("starting_glucose_lookback_minutes", ACTIVATIONS, "STARTING_GLUCOSE_LOOKBACK_MINUTES", "minutes before an activation in which its starting glucose is read")
    from_constant("starting_glucose_minimum", ACTIVATIONS, "_STARTING_GLUCOSE_LOW", "lowest starting glucose of an activation analyzed for outcomes, mg/dL")
    from_constant("starting_glucose_maximum", ACTIVATIONS, "_STARTING_GLUCOSE_HIGH", "highest starting glucose of an activation analyzed for outcomes, mg/dL")
    from_constant("matched_preset_minimum_activations", COHORT, "MATCHED_PRESET_MINIMUM_ACTIVATIONS", "covered activations of a preset each period needs for the preset to be matched")
    from_constant("activation_tail_hours", COHORT, "ACTIVATION_TAIL_HOURS", "hours after the end of an activation included in its window")
    from_constant("preset_needs_with_no_factor", COHORT, "PRESET_NEEDS_WITH_NO_FACTOR", "insulin needs of a preset that records no basal rate scale factor, as a fraction")
    from_constant("preset_target_minimum", PRESET_GUARDRAILS, "GUARDRAIL_TARGET_LOW", "lower limit of a preset's glucose target, mg/dL")
    from_constant("preset_target_maximum", PRESET_GUARDRAILS, "GUARDRAIL_TARGET_HIGH", "upper limit of a preset's glucose target, mg/dL")
    from_constant("preset_needs_minimum", PRESET_GUARDRAILS, "GUARDRAIL_NEEDS_MIN", "lower limit of a preset's insulin needs, as a fraction")
    from_constant("preset_needs_maximum", PRESET_GUARDRAILS, "GUARDRAIL_NEEDS_MAX", "upper limit of a preset's insulin needs, as a fraction")
    from_constant("mitigation_needs_threshold", PRESET_GUARDRAILS, "MITIGATION_NEEDS_THRESHOLD", "insulin needs above which the mitigation applies, as a fraction")
    from_constant("mitigation_target_minimum", PRESET_GUARDRAILS, "MITIGATION_TARGET_LB", "lowest target lower bound the mitigation allows, mg/dL")
    from_constant("extreme_needs_low", EXTREME_PRESETS, "NEEDS_LOW_MAX", "insulin needs at or below which a preset is at the lower extreme, as a fraction")
    from_constant("extreme_needs_high", EXTREME_PRESETS, "NEEDS_HIGH_MIN", "insulin needs at or above which a preset is at the upper extreme, as a fraction")
    from_constant("extreme_low_target_band_maximum", EXTREME_PRESETS, "TARGET_LOW_BAND_HIGH_MAX", "target upper bound at or below which a preset is in the low target band, mg/dL")
    from_constant("extreme_high_target_band_minimum", EXTREME_PRESETS, "TARGET_HIGH_BAND_LOW_MIN", "target lower bound at or above which a preset is in the high target band, mg/dL")
    from_constant("episode_hours_before", EPISODES, "PRE_WINDOW_HOURS", "hours before an activation included in its episode")
    from_constant("episode_hours_after", EPISODES, "POST_WINDOW_HOURS", "hours after the end of an activation included in its episode")
    from_constant("episode_maximum_hours", EPISODES, "MAX_DURATION_HOURS", "hours of an activation after which its episode is cut")
    from_constant("episode_starting_glucose_lookback_minutes", EPISODES, "START_LOOKBACK_MINUTES", "minutes up to and including an activation in which an episode's starting glucose is read")
    from_constant("episode_minimum_users_for_line", EPISODE_ANALYSIS, "MIN_USERS_FOR_LINE", "users a group of episodes needs to be drawn as a filled point")

    # --- outcomes by confirmed insulin class
    from_constant("insulin_class_sensitivity_minimum_days", INSULIN_CLASS, "MIN_DAYS_SENSITIVITY", "outcome days a user needs in a subgroup of the insulin class sensitivity analysis")
    from_constant("insulin_class_minimum_users_reported", INSULIN_CLASS, "SMALL_SUBGROUP_USERS", "users below which the statistics of an insulin subgroup are withheld")

    # --- statistics
    add("non_inferiority_margin", default_argument(STATISTICS, "paired_non_inferiority", "margin"), "non-inferiority margin, percentage points of time in range", STATISTICS)
    add("significance_level", default_argument(STATISTICS, "paired_non_inferiority", "alpha"), "significance level", STATISTICS)
    from_constant("subgroup_significance_level", SUBGROUPS, "ALPHA_BONFERRONI", "significance level for the comparisons across demographic subgroups")
    add("bootstrap_resamples", default_argument(STATISTICS, "cluster_bootstrap_ci", "n_boot"), "bootstrap resamples", STATISTICS)

    # derived from two constants of one file, so the text never multiplies
    readings_per_day, _ = constant(COHORT, "SAMPLES_PER_DAY")
    period_days, line = constant(COHORT, "SEGMENT_DAYS")
    rows.append(("period_expected_readings", period_days * readings_per_day, "glucose readings a full 14-day period would hold", COHORT, line))
    rows.append(("window_days", 2 * period_days, "days in a transition window of two periods", COHORT, line))
    share, line = literal(DURABILITY, r"([0-9.]+) AS discontinuation_threshold")
    rows.append(("discontinuation_autobolus_share", round(1 - float(share), 6), "share of autobolus days in the final period at or below which a user is discontinued", DURABILITY, line))
    weeks, line = literal(EVENT_TIMES, r"(\d+) AS trailing_weeks")
    rows.append(("retention_trailing_weeks_before", int(weeks) - 1, "weeks before the current one in the trailing window of the retention curve", EVENT_TIMES, line))
    alpha, line = default_argument(STATISTICS, "paired_non_inferiority", "alpha")
    rows.append(("confidence_level", round(1 - alpha, 6), "confidence level of the intervals", STATISTICS, line))
    return rows


def collect_exercise():
    """[(label, value, what it is, file, line)] for every number the exercise presets plan
    states (its §7 and the compiled report's exercise Test Methods), written to its own file
    and read there as source "ex"."""
    rows = []
    _, from_constant, _ = _collector(rows)
    from_constant("exercise_minimum_minutes", COHORT, "EXERCISE_MINIMUM_MINUTES", "shortest session analyzed, minutes")
    from_constant("exercise_maximum_minutes", COHORT, "EXERCISE_MAXIMUM_MINUTES", "longest session analyzed, minutes")
    from_constant("exercise_duration_band_short_below", COHORT, "EXERCISE_DURATION_BAND_SHORT_BELOW_MINUTES", "upper end of the short duration band, minutes")
    from_constant("exercise_duration_band_long_from", COHORT, "EXERCISE_DURATION_BAND_LONG_FROM_MINUTES", "lower end of the long duration band, minutes")
    from_constant("exercise_lookback_minutes", COHORT, "EXERCISE_LOOKBACK_MINUTES", "time before a session searched for an override, minutes")
    from_constant("exercise_after_window_minutes", COHORT, "EXERCISE_AFTER_WINDOW_MINUTES", "length of the window after a session, minutes")
    from_constant("exercise_glucose_lookback_minutes", COHORT, "EXERCISE_GLUCOSE_LOOKBACK_MINUTES", "lookback of the starting and ending glucose, minutes")
    from_constant("exercise_carbohydrate_lookback_minutes", COHORT, "EXERCISE_CARBOHYDRATE_LOOKBACK_MINUTES", "carbohydrate counted from this long before the start, minutes")
    from_constant("exercise_early_start_minutes", COHORT, "EXERCISE_EARLY_START_MINUTES", "clock check: override started this soon after the start, minutes")
    from_constant("reference_needs_percent", COHORT, "EXERCISE_REFERENCE_NEEDS_PERCENT", "reference insulin needs, percent")
    from_constant("reference_needs_margin_percent", COHORT, "EXERCISE_REFERENCE_NEEDS_MARGIN_PERCENT", "margin on the reference insulin needs, percentage points")
    from_constant("reference_needs_low_percent", COHORT, "EXERCISE_REFERENCE_NEEDS_LOW_PERCENT", "lowest insulin needs at the reference setting, percent")
    from_constant("reference_needs_high_percent", COHORT, "EXERCISE_REFERENCE_NEEDS_HIGH_PERCENT", "highest insulin needs at the reference setting, percent")
    from_constant("reference_target_low", COHORT, "EXERCISE_REFERENCE_TARGET_LOW_MGDL", "reference target lower bound, mg/dL")
    from_constant("reference_target_high", COHORT, "EXERCISE_REFERENCE_TARGET_HIGH_MGDL", "reference target upper bound, mg/dL")
    from_constant("reference_target_margin", COHORT, "EXERCISE_REFERENCE_TARGET_MARGIN_MGDL", "margin on each reference target bound, mg/dL")
    from_constant("reference_target_low_minimum", COHORT, "EXERCISE_REFERENCE_TARGET_LOW_MINIMUM_MGDL", "lowest lower bound at the reference setting, mg/dL")
    from_constant("reference_target_low_maximum", COHORT, "EXERCISE_REFERENCE_TARGET_LOW_MAXIMUM_MGDL", "highest lower bound at the reference setting, mg/dL")
    from_constant("reference_target_high_minimum", COHORT, "EXERCISE_REFERENCE_TARGET_HIGH_MINIMUM_MGDL", "lowest upper bound at the reference setting, mg/dL")
    from_constant("reference_target_high_maximum", COHORT, "EXERCISE_REFERENCE_TARGET_HIGH_MAXIMUM_MGDL", "highest upper bound at the reference setting, mg/dL")
    from_constant("narrow_needs_margin_percent", COHORT, "EXERCISE_REFERENCE_NARROW_NEEDS_MARGIN_PERCENT", "narrow margin on insulin needs, percentage points")
    from_constant("narrow_target_margin", COHORT, "EXERCISE_REFERENCE_NARROW_TARGET_MARGIN_MGDL", "narrow margin on each target bound, mg/dL")
    from_constant("narrow_needs_low_percent", COHORT, "EXERCISE_REFERENCE_NARROW_NEEDS_LOW_PERCENT", "lowest insulin needs, narrow margins, percent")
    from_constant("narrow_needs_high_percent", COHORT, "EXERCISE_REFERENCE_NARROW_NEEDS_HIGH_PERCENT", "highest insulin needs, narrow margins, percent")
    from_constant("narrow_target_low_minimum", COHORT, "EXERCISE_REFERENCE_NARROW_TARGET_LOW_MINIMUM_MGDL", "lowest lower bound, narrow margins, mg/dL")
    from_constant("narrow_target_low_maximum", COHORT, "EXERCISE_REFERENCE_NARROW_TARGET_LOW_MAXIMUM_MGDL", "highest lower bound, narrow margins, mg/dL")
    from_constant("narrow_target_high_minimum", COHORT, "EXERCISE_REFERENCE_NARROW_TARGET_HIGH_MINIMUM_MGDL", "lowest upper bound, narrow margins, mg/dL")
    from_constant("narrow_target_high_maximum", COHORT, "EXERCISE_REFERENCE_NARROW_TARGET_HIGH_MAXIMUM_MGDL", "highest upper bound, narrow margins, mg/dL")
    from_constant("needs_band_first_upper", COHORT, "EXERCISE_NEEDS_BAND_FIRST_UPPER_PERCENT", "upper end of the first insulin needs band, percent")
    from_constant("needs_band_second_upper", COHORT, "EXERCISE_NEEDS_BAND_SECOND_UPPER_PERCENT", "upper end of the second insulin needs band, percent")
    from_constant("needs_band_third_upper", COHORT, "EXERCISE_NEEDS_BAND_THIRD_UPPER_PERCENT", "upper end of the third insulin needs band, percent")
    from_constant("needs_unchanged", COHORT, "EXERCISE_NEEDS_UNCHANGED_PERCENT", "insulin needs of an unchanged setting, percent")
    from_constant("target_band_first", COHORT, "EXERCISE_TARGET_BAND_FIRST_MGDL", "first bound of the target midpoint bands, mg/dL")
    from_constant("target_band_second", COHORT, "EXERCISE_TARGET_BAND_SECOND_MGDL", "second bound of the target midpoint bands, mg/dL")
    from_constant("target_band_third", COHORT, "EXERCISE_TARGET_BAND_THIRD_MGDL", "third bound of the target midpoint bands, mg/dL")
    from_constant("pair_minimum_sessions", COHORT, "EXERCISE_PAIR_MINIMUM_SESSIONS", "covered sessions a user needs in each group to be paired")
    from_constant("loop_3_minimum_version", COHORT, "LOOP_3_MIN_VERSION_INT", "first Loop version that records overrides", version_text)
    return rows


# The guardrail table of the methods text: (row label, unit, key of the minimum or None, key of the maximum).
GUARDRAIL_ROWS = [
    ("Correction Range", "mg/dL", "bg_target_min", "bg_target_max"),
    ("Pre-Meal Glucose Target", "mg/dL", "bg_target_preprandial_min", "bg_target_preprandial_max"),
    ("Workout Glucose Target", "mg/dL", "bg_target_workout_min", "bg_target_workout_max"),
    ("Glucose Safety Limit", "mg/dL", "bg_safety_limit_min", "bg_safety_limit_max"),
    ("Insulin Sensitivity", "mg/dL per unit", "insulin_sensitivity_min", "insulin_sensitivity_max"),
    ("Carbohydrate Ratio", "g per unit", "carb_ratio_min", "carb_ratio_max"),
    ("Scheduled Basal Rate", "units per hour", "basal_schedule_rate_min", "basal_schedule_rate_max"),
    ("Maximum Basal Rate", "units per hour", None, "basal_rate_max"),
    ("Maximum Bolus", "units", None, "bolus_amount_max"),
]


def guardrail_limits():
    limits, _ = constant(GUARDRAILS, "GUARDRAILS")
    used = {key for _, _, low, high in GUARDRAIL_ROWS for key in (low, high) if key}
    if used != set(limits):
        raise LookupError(f"the guardrail table and {GUARDRAILS} name different limits: {sorted(used ^ set(limits))}")
    return [(label, unit, "" if low is None else limits[low], limits[high]) for label, unit, low, high in GUARDRAIL_ROWS]


# ---------------------------------------------------------------- writing

def write(data_root):
    """Copy the files read into the data root and write the three CSVs from the copies' values;
    returns the rows of the house file."""
    sys.path.insert(0, os.path.join(os.path.dirname(SUBPROJECT), "tools"))
    from report.derived_values import write_derived_values

    rows = collect()
    exercise_rows = collect_exercise()
    files = sorted({relative_path for _, _, _, relative_path, _ in rows + exercise_rows} | {GUARDRAILS})
    copies = []
    for relative_path in files:
        destination = os.path.join(data_root, CODE_FOLDER, relative_path)
        os.makedirs(os.path.dirname(destination), exist_ok=True)
        shutil.copyfile(os.path.join(SUBPROJECT, relative_path), destination)
        copies.append(destination)
    os.makedirs(os.path.join(data_root, os.path.dirname(CONSTANTS_FILE)), exist_ok=True)
    def as_values(collected):
        return [{"label": label, "value": value, "description": f"{what} (FDA_real_world_data/{relative_path}:{line})"}
                for label, value, what, relative_path, line in collected]

    write_derived_values(as_values(rows), os.path.join(data_root, CONSTANTS_FILE), copies)
    exercise_copies = [os.path.join(data_root, CODE_FOLDER, relative_path)
                       for relative_path in sorted({relative_path for _, _, _, relative_path, _ in exercise_rows})]
    write_derived_values(as_values(exercise_rows), os.path.join(data_root, EXERCISE_FILE), exercise_copies)
    with open(os.path.join(data_root, GUARDRAILS_FILE), "w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(["parameter", "unit", "minimum", "maximum"])
        writer.writerows(guardrail_limits())
    return rows


if __name__ == "__main__":
    if len(sys.argv) == 2:
        written = write(sys.argv[1])
        print(f"{len(written)} constants written to {os.path.join(sys.argv[1], CONSTANTS_FILE)}")
        print(f"{len(collect_exercise())} exercise constants written to {os.path.join(sys.argv[1], EXERCISE_FILE)}")
    else:
        for label, value, what, relative_path, line in collect() + collect_exercise():
            print(f"{label:45s} {value!s:12s} {relative_path}:{line}")
        for row in guardrail_limits():
            print(row)
