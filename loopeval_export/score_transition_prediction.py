"""How well do LoopEval and PyLoopEval predict the change in outcomes when a person switches
from temporary basal to automatic bolus? (local)

Each person of the transition cohort has a first period on temporary basal and a second period
on automatic bolus. Outcomes are computed for each person on the record and on each simulator:

    (1) the recorded first period (temporary basal)
    (2) the recorded second period (automatic bolus)
    (3) the first period replayed as temporary basal      (LoopEval, and PyLoopEval)
    (4) the first period replayed as automatic bolus      (LoopEval, and PyLoopEval)

and from them the changes:

    (5) the recorded change   = (2) - (1)
    (6) the simulated change  = (4) - (3)                 (LoopEval, and PyLoopEval)

Read:     the export bundle (each person's `glucose.json`, manifest, and `decision_times.csv`),
          the LoopEval traces written by replay_transition_strategies.py, and the PyLoopEval
          traces written by pyloopeval/run_comparison.py with the arms loop_temp_basal and
          loop_automatic_bolus.
Do:       score the sets, take the changes, and compare each simulator's change with the
          recorded change across people, and the two simulators with each other.
Produce:  in the output folder
            outcomes_by_person.csv        one row per person and set
            changes_by_person.csv         one row per person: (5), (6) of each simulator, and
                                          each simulator's (3) minus the record
            prediction_summary.csv        one row per simulator, group of people, and outcome
            simulator_agreement.csv       one row per group and outcome: LoopEval's change
                                          against PyLoopEval's
            people_left_out.csv           the people not scored, with the reason
            figures/change_distributions.png     (5) beside (6) of each simulator
            figures/change_distributions_with_ordinary_movement.png
                                                 (5) beside (6) plus each person's ordinary
                                                 week-to-week movement
            figures/change_distributions_connected.png and
            figures/change_distributions_with_ordinary_movement_connected.png
                                                 the two figures above with each person's dots
                                                 joined by a line across the violins
            figures/change_scatter.png           (5) against (6), one row per simulator
            figures/change_scatter_with_ordinary_movement.png
                                                 (5) against (6) plus each person's ordinary
                                                 movement, one row per simulator
            figures/change_scatter_movement_connected.png
                                                 (5) against (6), each person drawn twice: at the
                                                 simulated change alone and at that change plus
                                                 the person's ordinary movement, joined by a line
            figures/simulator_agreement.png      (6) of LoopEval against (6) of PyLoopEval
            figures/person_<n>_<kind>.png        traces of chosen people

The same people are scored for the record and for both simulators: a person is left out when
either simulator has no usable replay of them.

The replays are scored on the same part of the first period. LoopEval starts each replay 16
hours into the period and its cohort scorer leaves out a further 6 hours, so both simulators
are scored from 22 hours after the start of the period.

People are in two groups, by whether their export holds recorded Loop decisions
(`decision_times.csv`): people who have them, and people whose data came through HealthKit
only, who have none. LoopEval replays the second group with one decision at each CGM sample.
Every comparison is made for all people and for each group. With
`--recorded-decisions-only` the people without recorded decisions are left out of every
table and figure, and `people_left_out.csv` lists them with that reason.

A replay holds the fortnight fixed and changes only the strategy, so (6) has none of the
ordinary movement between one fortnight and the next that (5) has. That movement is measured
for each person from the record: the four weeks are paired so that each side holds one
temporary-basal week and one automatic-bolus week (weeks 1 and 4 minus weeks 2 and 3), which
cancels the strategy and leaves the movement. The second distribution figure adds it to (6).

With `--replayed-period seg2` the replays read are of the second period (the automatic-bolus
fortnight, replayed with replay_transition_strategies.py --period seg2), so (3) and (4) are
that period replayed under each strategy and (6) asks the reverse question: what the
automatic-bolus days would have been with temporary basal. The replay compared with the
record is then the automatic-bolus one.

With `--quiet-hours-only` every set is scored on each person's quiet six hours only: the six
consecutive hours of the day (UTC; the bundle holds no local time) with the fewest carb
entries over the four weeks, ties going to the fewest manual boluses. They stand in for the
night, when meals and manual boluses add least to the person's ordinary movement.

The figures of single people are drawn only for the whole day and the first period.

People are numbered in the figures. The tables carry the alias and stay off the repository.

Run (house interpreter):
    /Users/mconn/miniconda3/envs/tidepool-data-science-simulator-dev/bin/python \\
        loopeval_export/score_transition_prediction.py <bundle folder> \\
        --loopeval-folder <folder> --pyloopeval-folder <folder> --output-folder <folder> \\
        [--recorded-decisions-only] [--replayed-period seg2] [--quiet-hours-only]
"""

import argparse
import json
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates          # noqa: E402
import matplotlib.pyplot as plt            # noqa: E402
import numpy as np                         # noqa: E402
import pandas as pd                        # noqa: E402
from scipy import stats                    # noqa: E402

REPOSITORY_FOLDER = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPOSITORY_FOLDER, "pyloopeval"))
from pyloopeval import scoring             # noqa: E402  (one implementation of the glucose outcomes)

# =============================================================================
# Constants
# =============================================================================
# Both simulators are scored from this long after the start of the first period: LoopEval
# starts its replay 16 hours in, and its cohort scorer leaves out the next 6 hours
# (replay_period_strategy.py, BURN_IN_HOURS).
LOOPEVAL_REPLAY_STARTS_AFTER = pd.Timedelta(hours=16)
BURN_IN = pd.Timedelta(hours=6)
REPLAYS_SCORED_FROM = LOOPEVAL_REPLAY_STARTS_AFTER + BURN_IN

# A person is scored only when each replay holds at least this share of the glucose samples
# of the recorded first period. LoopEval steps at the recorded decision times, so a person
# whose recorded decisions stop early in the period has a replay that stops early too.
MINIMUM_SHARE_OF_PERIOD_REPLAYED = 0.7

# The two simulators, and the PyLoopEval arm that plays each strategy.
LOOPEVAL = "LoopEval"
PYLOOPEVAL = "PyLoopEval"
SIMULATORS = [LOOPEVAL, PYLOOPEVAL]
SIMULATOR_COLUMN_PREFIX = {LOOPEVAL: "loopeval", PYLOOPEVAL: "pyloopeval"}
LOOPEVAL_TRACE_SUFFIX = {"temp_basal": "temp", "automatic_bolus": "bolus"}
PYLOOPEVAL_ARM = {"temp_basal": "loop_temp_basal", "automatic_bolus": "loop_automatic_bolus"}

# The names of the recorded sets.
RECORDED_FIRST_PERIOD = "recorded_temp_basal_period"
RECORDED_SECOND_PERIOD = "recorded_automatic_bolus_period"
# The recorded period that was replayed, cut to the part the replays are scored on, for the
# replay of the recorded strategy minus the record.
RECORDED_REPLAYED_PART = "recorded_replayed_part"

# The two periods by their manifest names, and the strategy each was recorded under: the
# replay of that strategy is the one compared with the record of the same hours.
FIRST_PERIOD = "seg1"
SECOND_PERIOD = "seg2"
PERIODS = [FIRST_PERIOD, SECOND_PERIOD]
RECORDED_STRATEGY_OF_PERIOD = {FIRST_PERIOD: "temp_basal", SECOND_PERIOD: "automatic_bolus"}

# The length of the quiet part of the day scored with --quiet-hours-only.
QUIET_HOURS_LENGTH = 6
HOURS_IN_A_DAY = 24


# The four recorded weeks, two per period, for the person's ordinary week-to-week movement.
RECORDED_WEEKS = ["recorded_week_1", "recorded_week_2", "recorded_week_3", "recorded_week_4"]
ONE_WEEK = pd.Timedelta(days=7)


def replay_set_name(simulator, strategy):
    """The name of one simulator's replay set, for example `loopeval_as_temp_basal`."""
    return f"{SIMULATOR_COLUMN_PREFIX[simulator]}_as_{strategy}"


# The outcomes compared, with the label each carries in a figure.
OUTCOME_LABELS = {
    "percent_time_in_range_70_180": "Time in range 70-180 mg/dL\n(percentage points)",
    "percent_time_below_70": "Time below 70 mg/dL\n(percentage points)",
    "percent_time_below_54": "Time below 54 mg/dL\n(percentage points)",
    "percent_time_above_180": "Time above 180 mg/dL\n(percentage points)",
    "percent_time_above_250": "Time above 250 mg/dL\n(percentage points)",
    "mean_glucose_mgdl": "Mean glucose\n(mg/dL)",
    "coefficient_of_variation_percent": "Coefficient of variation\n(percentage points)",
}
OUTCOMES_IN_FIGURES = ["percent_time_in_range_70_180", "percent_time_below_70", "percent_time_above_180", "mean_glucose_mgdl"]

# The people drawn one by one are chosen on this outcome.
DRILL_DOWN_OUTCOME = "percent_time_in_range_70_180"
DRILL_DOWN_PEOPLE_PER_KIND = 2

# The two groups of people.
ALL_PEOPLE = "all people"
RECORDED_DECISIONS = "recorded Loop decisions"
NO_RECORDED_DECISIONS = "no recorded decisions (HealthKit only)"
GROUPS = [ALL_PEOPLE, RECORDED_DECISIONS, NO_RECORDED_DECISIONS]
GROUP_COLOURS = {RECORDED_DECISIONS: "#627CFF", NO_RECORDED_DECISIONS: "#B8860B"}
GROUP_LABELS = {RECORDED_DECISIONS: "Recorded Loop decisions", NO_RECORDED_DECISIONS: "No recorded decisions (HealthKit only)"}
SMALLEST_GROUP_SUMMARIZED = 3
LEFT_OUT_ON_REQUEST = "no recorded Loop decisions; left out with --recorded-decisions-only"

# Colours and sizes.
RECORDED_COLOUR = "#888888"
RECORDED_SECOND_PERIOD_COLOUR = "#B8860B"
SIMULATOR_COLOURS = {LOOPEVAL: "#281946", PYLOOPEVAL: "#627CFF"}
ORDINARY_MOVEMENT_COLOUR = "#B8860B"
REFERENCE_LINE_COLOUR = "#888888"
CONNECTING_LINE_COLOUR = "#555555"
TARGET_BAND_COLOUR = "#D9F0E6"
FIGURE_DPI = 300
PERSON_FIGURE_DPI = 150
FONT_SIZE = 11


# =============================================================================
# Reading
# =============================================================================
def empty_glucose_series():
    return pd.Series(dtype=float, index=pd.DatetimeIndex([], tz="UTC"))


def read_recorded_glucose(person_folder):
    """The person's CGM record as a pandas Series of mg/dL indexed by UTC time."""
    with open(os.path.join(person_folder, "glucose.json")) as glucose_file:
        samples = json.load(glucose_file)
    table = pd.DataFrame(samples)
    times = pd.to_datetime(table["startDate"], utc=True)
    series = pd.Series(table["quantity"].astype(float).values, index=times).sort_index()
    return series[~series.index.duplicated()]


def read_loopeval_glucose(trace_path):
    """A LoopEval replay's glucose as a pandas Series of mg/dL indexed by UTC time. Empty if the file is missing."""
    if not os.path.exists(trace_path):
        return empty_glucose_series()
    with open(trace_path) as trace_file:
        trace = json.load(trace_file)
    if len(trace["counter"]) == 0:
        return empty_glucose_series()
    table = pd.DataFrame(trace["counter"])
    times = pd.to_datetime(table["t"], utc=True)
    series = pd.Series(table["bg"].astype(float).values, index=times).dropna().sort_index()
    return series[~series.index.duplicated()]


def read_pyloopeval_glucose(trace_path):
    """A PyLoopEval replay's glucose as a pandas Series of mg/dL indexed by UTC time. Empty if the file is missing."""
    if not os.path.exists(trace_path):
        return empty_glucose_series()
    table = pd.read_csv(trace_path, usecols=["time", "glucose_mgdl"])
    times = pd.to_datetime(table["time"], utc=True)
    return pd.Series(table["glucose_mgdl"].values, index=times).dropna().sort_index()


def read_replays(alias, loopeval_folder, pyloopeval_folder):
    """The four replays of one person, keyed by set name."""
    replays = {}
    for strategy in ["temp_basal", "automatic_bolus"]:
        loopeval_path = os.path.join(loopeval_folder, "traces", f"{alias}__{LOOPEVAL_TRACE_SUFFIX[strategy]}.json")
        replays[replay_set_name(LOOPEVAL, strategy)] = read_loopeval_glucose(loopeval_path)
        pyloopeval_path = os.path.join(pyloopeval_folder, "traces", f"{alias}__{PYLOOPEVAL_ARM[strategy]}.csv")
        replays[replay_set_name(PYLOOPEVAL, strategy)] = read_pyloopeval_glucose(pyloopeval_path)
    return replays


def period_bounds(manifest, period):
    """A period's first day at 00:00 UTC and the day after its last at 00:00 UTC."""
    dates = manifest["segment_dates"]
    start = pd.Timestamp(dates[f"{period}_start"], tz="UTC")
    end_exclusive = pd.Timestamp(dates[f"{period}_end"], tz="UTC") + pd.Timedelta(days=1)
    return start, end_exclusive


def cut_to_period(series, start, end_exclusive):
    return series[(series.index >= start) & (series.index < end_exclusive)]


def read_carb_entry_times(person_folder):
    """The UTC time of every carb entry of the person."""
    with open(os.path.join(person_folder, "carbs.json")) as carbs_file:
        entries = json.load(carbs_file)
    return pd.DatetimeIndex(pd.to_datetime([entry["startDate"] for entry in entries], utc=True))


def read_manual_bolus_times(person_folder):
    """The UTC time of every bolus the person gave by hand."""
    with open(os.path.join(person_folder, "doses.json")) as doses_file:
        doses = json.load(doses_file)
    times = [dose["startDate"] for dose in doses if dose["deliveryType"] == "bolus" and dose.get("automatic") is not True]
    return pd.DatetimeIndex(pd.to_datetime(times, utc=True))


def quiet_hours_start(person_folder, window_start, window_end_exclusive):
    """The first UTC hour of the person's quiet hours over the window.

    The quiet hours are the QUIET_HOURS_LENGTH consecutive hours of the day with the fewest
    carb entries; a tie goes to the fewest manual boluses, then to the earliest hour.
    """
    counts_by_hour = []
    for times in (read_carb_entry_times(person_folder), read_manual_bolus_times(person_folder)):
        in_window = times[(times >= window_start) & (times < window_end_exclusive)]
        counts_by_hour.append(np.bincount(in_window.hour, minlength=HOURS_IN_A_DAY))
    carb_entries_by_hour, manual_boluses_by_hour = counts_by_hour
    candidates = []
    for start_hour in range(HOURS_IN_A_DAY):
        hours = [(start_hour + offset) % HOURS_IN_A_DAY for offset in range(QUIET_HOURS_LENGTH)]
        candidates.append((carb_entries_by_hour[hours].sum(), manual_boluses_by_hour[hours].sum(), start_hour))
    return min(candidates)[2]


def keep_quiet_hours(series, start_hour):
    """The samples of a glucose series that fall in the quiet hours starting at `start_hour` (UTC)."""
    hours_into_quiet = (series.index.hour - start_hour) % HOURS_IN_A_DAY
    return series[hours_into_quiet < QUIET_HOURS_LENGTH]


def group_of_person(person_folder):
    """The person's group: whether the export holds any recorded Loop decision."""
    with open(os.path.join(person_folder, "decision_times.csv")) as decision_file:
        number_of_lines = sum(1 for _ in decision_file)
    return RECORDED_DECISIONS if number_of_lines > 1 else NO_RECORDED_DECISIONS


# =============================================================================
# Scoring
# =============================================================================
def score_people(bundle_folder, loopeval_folder, pyloopeval_folder, replayed_period=FIRST_PERIOD, quiet_hours_only=False):
    """Score every set for every person both simulators replayed.

    `replayed_period` says which period the replays are of. With `quiet_hours_only` every set
    is cut to the person's quiet hours before it is scored.

    Returns the outcome table (one row per person and set), the glucose series of each
    person (for the drill-down figures), and the table of people left out with the reason.
    """
    aliases = sorted(name for name in os.listdir(bundle_folder)
                     if os.path.exists(os.path.join(bundle_folder, name, "_export_manifest.json")))
    outcome_rows = []
    series_by_person = {}
    left_out = []
    for person_number, alias in enumerate(aliases, start=1):
        person_folder = os.path.join(bundle_folder, alias)
        with open(os.path.join(person_folder, "_export_manifest.json")) as manifest_file:
            manifest = json.load(manifest_file)
        first_start, first_end = period_bounds(manifest, "seg1")
        second_start, second_end = period_bounds(manifest, "seg2")

        # The record, and each replay cut to the part of the replayed period that is scored.
        replayed_start, replayed_end = (first_start, first_end) if replayed_period == FIRST_PERIOD else (second_start, second_end)
        recorded = read_recorded_glucose(person_folder)
        series = {
            RECORDED_FIRST_PERIOD: cut_to_period(recorded, first_start, first_end),
            RECORDED_SECOND_PERIOD: cut_to_period(recorded, second_start, second_end),
            RECORDED_REPLAYED_PART: cut_to_period(recorded, replayed_start + REPLAYS_SCORED_FROM, replayed_end),
        }
        series["recorded_week_1"] = cut_to_period(recorded, first_start, first_start + ONE_WEEK)
        series["recorded_week_2"] = cut_to_period(recorded, first_start + ONE_WEEK, first_end)
        series["recorded_week_3"] = cut_to_period(recorded, second_start, second_start + ONE_WEEK)
        series["recorded_week_4"] = cut_to_period(recorded, second_start + ONE_WEEK, second_end)
        for set_name, replay in read_replays(alias, loopeval_folder, pyloopeval_folder).items():
            series[set_name] = cut_to_period(replay, replayed_start + REPLAYS_SCORED_FROM, replayed_end)

        # Leave the person out if a simulator has too little of the period.
        fewest_samples_needed = MINIMUM_SHARE_OF_PERIOD_REPLAYED * len(series[RECORDED_REPLAYED_PART])
        simulators_short = [simulator for simulator in SIMULATORS
                            if min(len(series[replay_set_name(simulator, "temp_basal")]),
                                   len(series[replay_set_name(simulator, "automatic_bolus")])) < max(fewest_samples_needed, 1)]
        if simulators_short:
            reason = "too little of the replayed period replayed by " + " and ".join(simulators_short)
            left_out.append({"person": person_number, "alias": alias, "group": group_of_person(person_folder), "reason": reason})
            continue

        # With the quiet hours only, every set is cut to them (found once per person, over the four weeks).
        if quiet_hours_only:
            start_hour = quiet_hours_start(person_folder, first_start, second_end)
            series = {set_name: keep_quiet_hours(glucose, start_hour) for set_name, glucose in series.items()}

        series_by_person[person_number] = series
        for set_name, glucose in series.items():
            row = {"person": person_number, "alias": alias, "group": group_of_person(person_folder), "set": set_name}
            row.update(scoring.glucose_outcomes(glucose.values))
            outcome_rows.append(row)
    left_out_table = pd.DataFrame(left_out, columns=["person", "alias", "group", "reason"])
    return pd.DataFrame(outcome_rows), series_by_person, left_out_table


def changes_by_person(outcomes, replayed_period=FIRST_PERIOD):
    """One row per person: the recorded change (5), each simulator's change (6), and its replay of the recorded strategy minus the record."""
    recorded_strategy = RECORDED_STRATEGY_OF_PERIOD[replayed_period]
    rows = []
    for (person_number, alias, group), person_rows in outcomes.groupby(["person", "alias", "group"]):
        by_set = person_rows.set_index("set")
        row = {"person": person_number, "alias": alias, "group": group}
        for outcome in OUTCOME_LABELS:
            recorded_change = by_set.loc[RECORDED_SECOND_PERIOD, outcome] - by_set.loc[RECORDED_FIRST_PERIOD, outcome]
            row[f"recorded_change_{outcome}"] = recorded_change
            # Weeks 1 and 4 minus weeks 2 and 3: one week of each strategy on both sides, so
            # the strategy cancels and the person's ordinary movement is left.
            week_1, week_2, week_3, week_4 = [by_set.loc[week, outcome] for week in RECORDED_WEEKS]
            ordinary_movement = (week_1 + week_4) / 2 - (week_2 + week_3) / 2
            row[f"ordinary_movement_{outcome}"] = ordinary_movement
            for simulator in SIMULATORS:
                prefix = SIMULATOR_COLUMN_PREFIX[simulator]
                as_temp_basal = by_set.loc[replay_set_name(simulator, "temp_basal"), outcome]
                as_automatic_bolus = by_set.loc[replay_set_name(simulator, "automatic_bolus"), outcome]
                row[f"{prefix}_change_{outcome}"] = as_automatic_bolus - as_temp_basal
                row[f"{prefix}_change_plus_ordinary_movement_{outcome}"] = (as_automatic_bolus - as_temp_basal) + ordinary_movement
                row[f"{prefix}_prediction_error_{outcome}"] = (as_automatic_bolus - as_temp_basal) - recorded_change
                # How far the replay of the strategy the person was on sits from the record of the same hours.
                as_recorded_strategy = by_set.loc[replay_set_name(simulator, recorded_strategy), outcome]
                row[f"{prefix}_replay_of_recorded_strategy_minus_recorded_{outcome}"] = (
                    as_recorded_strategy - by_set.loc[RECORDED_REPLAYED_PART, outcome])
        rows.append(row)
    return pd.DataFrame(rows)


def people_of_group(changes, group):
    return changes if group == ALL_PEOPLE else changes[changes["group"] == group]


def summarize_prediction(changes):
    """One row per simulator, group, and outcome: how the simulated change compares with the recorded change."""
    rows = []
    for simulator in SIMULATORS:
        prefix = SIMULATOR_COLUMN_PREFIX[simulator]
        for group in GROUPS:
            people = people_of_group(changes, group)
            if len(people) < SMALLEST_GROUP_SUMMARIZED:
                continue
            for outcome in OUTCOME_LABELS:
                recorded = people[f"recorded_change_{outcome}"].values
                simulated = people[f"{prefix}_change_{outcome}"].values
                simulated_plus_movement = people[f"{prefix}_change_plus_ordinary_movement_{outcome}"].values
                replay_minus_record = people[f"{prefix}_replay_of_recorded_strategy_minus_recorded_{outcome}"].values
                pearson = stats.pearsonr(simulated, recorded)
                spearman = stats.spearmanr(simulated, recorded)
                # The recorded change regressed on the simulated change: a slope of 1 means the
                # simulated change is the right size, below 1 that it is overstated.
                regression = stats.linregress(simulated, recorded)
                rows.append({
                    "simulator": simulator,
                    "group": group,
                    "outcome": outcome,
                    "number_of_people": len(recorded),
                    "mean_recorded_change": recorded.mean(),
                    "mean_simulated_change": simulated.mean(),
                    "median_recorded_change": np.median(recorded),
                    "median_simulated_change": np.median(simulated),
                    "standard_deviation_recorded_change": recorded.std(ddof=1),
                    "standard_deviation_simulated_change": simulated.std(ddof=1),
                    "pearson_correlation": pearson[0],
                    "pearson_p_value": pearson[1],
                    "spearman_correlation": spearman[0],
                    "spearman_p_value": spearman[1],
                    "slope_of_recorded_on_simulated": regression.slope,
                    "slope_standard_error": regression.stderr,
                    "intercept_of_recorded_on_simulated": regression.intercept,
                    "percent_of_people_with_the_same_sign": 100 * np.mean(np.sign(recorded) == np.sign(simulated)),
                    "percent_of_people_with_a_recorded_decrease": 100 * np.mean(recorded < 0),
                    "percent_of_people_with_a_simulated_decrease": 100 * np.mean(simulated < 0),
                    "percent_of_people_with_a_decrease_in_simulated_plus_ordinary_movement": 100 * np.mean(simulated_plus_movement < 0),
                    "standard_deviation_simulated_change_plus_ordinary_movement": simulated_plus_movement.std(ddof=1),
                    "mean_absolute_error_of_the_simulated_change": np.abs(simulated - recorded).mean(),
                    "mean_absolute_error_of_predicting_no_change": np.abs(recorded).mean(),
                    "mean_absolute_error_of_predicting_the_mean_recorded_change": np.abs(recorded - recorded.mean()).mean(),
                    "mean_of_replay_of_recorded_strategy_minus_recorded": replay_minus_record.mean(),
                    "mean_absolute_replay_of_recorded_strategy_minus_recorded": np.abs(replay_minus_record).mean(),
                })
    return pd.DataFrame(rows)


def summarize_simulator_agreement(changes):
    """One row per group and outcome: PyLoopEval's simulated change against LoopEval's."""
    rows = []
    for group in GROUPS:
        people = people_of_group(changes, group)
        if len(people) < SMALLEST_GROUP_SUMMARIZED:
            continue
        for outcome in OUTCOME_LABELS:
            loopeval_change = people[f"loopeval_change_{outcome}"].values
            pyloopeval_change = people[f"pyloopeval_change_{outcome}"].values
            regression = stats.linregress(loopeval_change, pyloopeval_change)
            rows.append({
                "group": group,
                "outcome": outcome,
                "number_of_people": len(people),
                "mean_loopeval_change": loopeval_change.mean(),
                "mean_pyloopeval_change": pyloopeval_change.mean(),
                "pearson_correlation": stats.pearsonr(loopeval_change, pyloopeval_change)[0],
                "spearman_correlation": stats.spearmanr(loopeval_change, pyloopeval_change)[0],
                "slope_of_pyloopeval_on_loopeval": regression.slope,
                "mean_absolute_difference": np.abs(pyloopeval_change - loopeval_change).mean(),
            })
    return pd.DataFrame(rows)


# =============================================================================
# Figures
# =============================================================================
def style_axis(axis):
    axis.spines["top"].set_visible(False)
    axis.spines["right"].set_visible(False)
    axis.tick_params(labelsize=FONT_SIZE)


def draw_violins(axis, columns, connect_people=False):
    """Violins side by side on one axis. `columns` is a list of (label, values, colour).

    With `connect_people` each person's dots are joined by a line across the violins; every
    column must then hold the people in the same order.
    """
    violins = axis.violinplot([values for _, values, _ in columns], positions=range(1, len(columns) + 1), widths=0.8, showextrema=False)
    for body, (_, _, colour) in zip(violins["bodies"], columns):
        body.set_facecolor(colour)
        body.set_edgecolor(colour)
        body.set_alpha(0.35)
    # Each person as a dot, spread a little sideways, and the median and quartiles as a bar.
    random_generator = np.random.default_rng(0)
    dot_positions = []
    for position, (_, values, colour) in enumerate(columns, start=1):
        sideways = random_generator.uniform(-0.08, 0.08, len(values))
        dot_positions.append(position + sideways)
        axis.scatter(position + sideways, values, s=9, color=colour, alpha=0.7, zorder=3)
        lower_quartile, median, upper_quartile = np.percentile(values, [25, 50, 75])
        axis.plot([position, position], [lower_quartile, upper_quartile], color="black", linewidth=3, zorder=4)
        axis.scatter([position], [median], s=40, color="white", edgecolor="black", zorder=5)
    if connect_people:
        dot_positions_by_person = np.column_stack(dot_positions)
        values_by_person = np.column_stack([values for _, values, _ in columns])
        for person_positions, person_values in zip(dot_positions_by_person, values_by_person):
            axis.plot(person_positions, person_values, color=CONNECTING_LINE_COLOUR, linewidth=0.5, alpha=0.45, zorder=2)
    axis.axhline(0, color=REFERENCE_LINE_COLOUR, linewidth=0.8)
    axis.set_xticks(range(1, len(columns) + 1))
    axis.set_xticklabels([label for label, _, _ in columns], fontsize=FONT_SIZE - 1)
    style_axis(axis)


def draw_change_distributions(changes, output_path, connect_people=False):
    """The recorded change beside each simulator's change, one panel per outcome."""
    figure, axes = plt.subplots(1, len(OUTCOMES_IN_FIGURES), figsize=(4.6 * len(OUTCOMES_IN_FIGURES), 5.2))
    for axis, outcome in zip(axes, OUTCOMES_IN_FIGURES):
        columns = [("Recorded\nchange", changes[f"recorded_change_{outcome}"].values, RECORDED_COLOUR)]
        for simulator in SIMULATORS:
            values = changes[f"{SIMULATOR_COLUMN_PREFIX[simulator]}_change_{outcome}"].values
            columns.append((f"{simulator}\nchange", values, SIMULATOR_COLOURS[simulator]))
        draw_violins(axis, columns, connect_people=connect_people)
        axis.set_ylabel(OUTCOME_LABELS[outcome], fontsize=FONT_SIZE)
    figure.tight_layout()
    figure.savefig(output_path, dpi=FIGURE_DPI, bbox_inches="tight")
    plt.close(figure)


def draw_change_distributions_with_ordinary_movement(changes, output_path, connect_people=False):
    """The recorded change beside the ordinary movement alone and each simulator's change plus that movement."""
    figure, axes = plt.subplots(1, len(OUTCOMES_IN_FIGURES), figsize=(5.6 * len(OUTCOMES_IN_FIGURES), 5.4))
    for axis, outcome in zip(axes, OUTCOMES_IN_FIGURES):
        columns = [
            ("Recorded\nchange", changes[f"recorded_change_{outcome}"].values, RECORDED_COLOUR),
            ("Ordinary\nmovement\nalone", changes[f"ordinary_movement_{outcome}"].values, ORDINARY_MOVEMENT_COLOUR),
        ]
        for simulator in SIMULATORS:
            values = changes[f"{SIMULATOR_COLUMN_PREFIX[simulator]}_change_plus_ordinary_movement_{outcome}"].values
            columns.append((f"{simulator}\nchange plus\nmovement", values, SIMULATOR_COLOURS[simulator]))
        draw_violins(axis, columns, connect_people=connect_people)
        axis.set_ylabel(OUTCOME_LABELS[outcome], fontsize=FONT_SIZE)
    figure.tight_layout()
    figure.savefig(output_path, dpi=FIGURE_DPI, bbox_inches="tight")
    plt.close(figure)


def draw_one_scatter(axis, changes, x_values, y_values, x_label, y_label):
    """One panel: y against x, one point per person coloured by group, the diagonal, and the fitted line."""
    # The same limits on both axes, so the line of equal change is the diagonal.
    limit = 1.05 * max(np.abs(x_values).max(), np.abs(y_values).max())
    axis.plot([-limit, limit], [-limit, limit], color=REFERENCE_LINE_COLOUR, linewidth=0.8, linestyle="--", label="Equal change")
    axis.axhline(0, color=REFERENCE_LINE_COLOUR, linewidth=0.5)
    axis.axvline(0, color=REFERENCE_LINE_COLOUR, linewidth=0.5)
    for group, colour in GROUP_COLOURS.items():
        in_group = (changes["group"] == group).values
        if not in_group.any():
            continue
        axis.scatter(x_values[in_group], y_values[in_group], s=18, color=colour, alpha=0.8, zorder=3, label=GROUP_LABELS[group])
    regression = stats.linregress(x_values, y_values)
    line_x = np.array([-limit, limit])
    axis.plot(line_x, regression.intercept + regression.slope * line_x, color="black", linewidth=1.4,
              label=f"Fitted line, all people (r = {regression.rvalue:.2f}, slope {regression.slope:.2f})")
    axis.set_xlim(-limit, limit)
    axis.set_ylim(-limit, limit)
    axis.set_aspect("equal")
    axis.set_xlabel(x_label, fontsize=FONT_SIZE)
    axis.set_ylabel(y_label, fontsize=FONT_SIZE)
    axis.legend(loc="upper center", bbox_to_anchor=(0.5, -0.2), frameon=False, fontsize=FONT_SIZE - 2)
    style_axis(axis)


def draw_change_scatter(changes, output_path, with_ordinary_movement=False):
    """The recorded change against the simulated change: one row per simulator, one panel per outcome.

    With `with_ordinary_movement` the horizontal axis is the simulated change plus the person's
    own ordinary movement.
    """
    simulated_column = "change_plus_ordinary_movement" if with_ordinary_movement else "change"
    simulated_label = "simulated change\nplus ordinary movement" if with_ordinary_movement else "simulated change"
    figure, axes = plt.subplots(len(SIMULATORS), len(OUTCOMES_IN_FIGURES), figsize=(4.8 * len(OUTCOMES_IN_FIGURES), 5.6 * len(SIMULATORS)))
    for row_of_axes, simulator in zip(axes, SIMULATORS):
        for axis, outcome in zip(row_of_axes, OUTCOMES_IN_FIGURES):
            draw_one_scatter(
                axis, changes,
                x_values=changes[f"{SIMULATOR_COLUMN_PREFIX[simulator]}_{simulated_column}_{outcome}"].values,
                y_values=changes[f"recorded_change_{outcome}"].values,
                x_label=f"{simulator} {simulated_label}",
                y_label=f"Recorded change\n{OUTCOME_LABELS[outcome]}",
            )
    figure.tight_layout()
    figure.savefig(output_path, dpi=FIGURE_DPI, bbox_inches="tight")
    plt.close(figure)


def draw_change_scatter_movement_connected(changes, output_path):
    """The recorded change against the simulated change, each person at two joined positions.

    The open point is the simulated change alone; the filled point is that change plus the
    person's own ordinary movement. The line between them is how far the movement carries the
    person along the horizontal axis.
    """
    figure, axes = plt.subplots(len(SIMULATORS), len(OUTCOMES_IN_FIGURES), figsize=(4.8 * len(OUTCOMES_IN_FIGURES), 5.6 * len(SIMULATORS)))
    for row_of_axes, simulator in zip(axes, SIMULATORS):
        prefix = SIMULATOR_COLUMN_PREFIX[simulator]
        colour = SIMULATOR_COLOURS[simulator]
        for axis, outcome in zip(row_of_axes, OUTCOMES_IN_FIGURES):
            simulated_alone = changes[f"{prefix}_change_{outcome}"].values
            simulated_plus_movement = changes[f"{prefix}_change_plus_ordinary_movement_{outcome}"].values
            recorded = changes[f"recorded_change_{outcome}"].values
            # The same limits on both axes, so the line of equal change is the diagonal.
            limit = 1.05 * max(np.abs(simulated_alone).max(), np.abs(simulated_plus_movement).max(), np.abs(recorded).max())
            axis.plot([-limit, limit], [-limit, limit], color=REFERENCE_LINE_COLOUR, linewidth=0.8, linestyle="--", label="Equal change")
            axis.axhline(0, color=REFERENCE_LINE_COLOUR, linewidth=0.5)
            axis.axvline(0, color=REFERENCE_LINE_COLOUR, linewidth=0.5)
            for x_alone, x_plus_movement, y_recorded in zip(simulated_alone, simulated_plus_movement, recorded):
                axis.plot([x_alone, x_plus_movement], [y_recorded, y_recorded], color=colour, linewidth=0.6, alpha=0.45, zorder=2)
            axis.scatter(simulated_alone, recorded, s=16, facecolors="white", edgecolors=colour, linewidths=0.9, zorder=3,
                         label=f"{simulator} simulated change alone")
            axis.scatter(simulated_plus_movement, recorded, s=16, color=colour, alpha=0.85, zorder=4,
                         label="Plus the person's ordinary movement")
            axis.set_xlim(-limit, limit)
            axis.set_ylim(-limit, limit)
            axis.set_aspect("equal")
            axis.set_xlabel(f"{simulator} simulated change", fontsize=FONT_SIZE)
            axis.set_ylabel(f"Recorded change\n{OUTCOME_LABELS[outcome]}", fontsize=FONT_SIZE)
            axis.legend(loc="upper center", bbox_to_anchor=(0.5, -0.2), frameon=False, fontsize=FONT_SIZE - 2)
            style_axis(axis)
    figure.tight_layout()
    figure.savefig(output_path, dpi=FIGURE_DPI, bbox_inches="tight")
    plt.close(figure)


def draw_simulator_agreement(changes, output_path):
    """PyLoopEval's simulated change against LoopEval's, one panel per outcome."""
    figure, axes = plt.subplots(1, len(OUTCOMES_IN_FIGURES), figsize=(4.8 * len(OUTCOMES_IN_FIGURES), 5.6))
    for axis, outcome in zip(axes, OUTCOMES_IN_FIGURES):
        draw_one_scatter(
            axis, changes,
            x_values=changes[f"loopeval_change_{outcome}"].values,
            y_values=changes[f"pyloopeval_change_{outcome}"].values,
            x_label="LoopEval simulated change",
            y_label=f"PyLoopEval simulated change\n{OUTCOME_LABELS[outcome]}",
        )
    figure.tight_layout()
    figure.savefig(output_path, dpi=FIGURE_DPI, bbox_inches="tight")
    plt.close(figure)


def median_by_hour_of_day(glucose):
    """The median glucose in each hour of the day (UTC, dates shifted), as 24 values."""
    return glucose.groupby(glucose.index.hour).median().reindex(range(24))


def draw_person(person_number, series, person_changes, output_path):
    """Four panels for one person: each strategy's replays over the record, the second period, and the day profiles."""
    figure, (temp_axis, bolus_axis, second_axis, profile_axis) = plt.subplots(
        4, 1, figsize=(15, 16), gridspec_kw={"height_ratios": [1.2, 1.2, 1, 1.1]})
    recorded_first = series[RECORDED_FIRST_PERIOD]
    recorded_second = series[RECORDED_SECOND_PERIOD]

    # Panels 1 and 2: the first period as recorded, with both simulators' replay of one strategy.
    for axis, strategy, strategy_label in [(temp_axis, "temp_basal", "temporary basal"), (bolus_axis, "automatic_bolus", "automatic bolus")]:
        axis.axhspan(70, 180, color=TARGET_BAND_COLOUR, zorder=0)
        axis.plot(recorded_first.index, recorded_first.values, color=RECORDED_COLOUR, linewidth=0.9, label="Recorded (temporary basal)")
        for simulator in SIMULATORS:
            replay = series[replay_set_name(simulator, strategy)]
            axis.plot(replay.index, replay.values, color=SIMULATOR_COLOURS[simulator], linewidth=0.9, label=f"{simulator}, replayed as {strategy_label}")
        axis.set_ylabel(f"First period, replayed as\n{strategy_label} (mg/dL)", fontsize=FONT_SIZE)
        axis.legend(loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=3, frameon=False, fontsize=FONT_SIZE)

    # Panel 3: the second period as recorded.
    second_axis.axhspan(70, 180, color=TARGET_BAND_COLOUR, zorder=0)
    second_axis.plot(recorded_second.index, recorded_second.values, color=RECORDED_SECOND_PERIOD_COLOUR, linewidth=0.9, label="Recorded (automatic bolus)")
    second_axis.set_ylabel("Second period\nglucose (mg/dL)", fontsize=FONT_SIZE)
    second_axis.legend(loc="upper center", bbox_to_anchor=(0.5, -0.14), frameon=False, fontsize=FONT_SIZE)
    for axis in (temp_axis, bolus_axis, second_axis):
        axis.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))

    # Panel 4: the median glucose by hour of day. Colour is the source, a dashed line is automatic bolus.
    hours = np.arange(24)
    profile_axis.axhspan(70, 180, color=TARGET_BAND_COLOUR, zorder=0)
    profile_axis.plot(hours, median_by_hour_of_day(recorded_first).values, color=RECORDED_COLOUR, linewidth=2.2, label="Recorded, first period (temporary basal)")
    profile_axis.plot(hours, median_by_hour_of_day(recorded_second).values, color=RECORDED_SECOND_PERIOD_COLOUR, linewidth=2.2, linestyle="--", label="Recorded, second period (automatic bolus)")
    for simulator in SIMULATORS:
        as_temp_basal = series[replay_set_name(simulator, "temp_basal")]
        as_automatic_bolus = series[replay_set_name(simulator, "automatic_bolus")]
        profile_axis.plot(hours, median_by_hour_of_day(as_temp_basal).values, color=SIMULATOR_COLOURS[simulator], linewidth=1.8, label=f"{simulator} as temporary basal")
        profile_axis.plot(hours, median_by_hour_of_day(as_automatic_bolus).values, color=SIMULATOR_COLOURS[simulator], linewidth=1.8, linestyle="--", label=f"{simulator} as automatic bolus")
    profile_axis.set_xticks(range(0, 24, 3))
    profile_axis.set_xlabel("Hour of day (UTC, dates shifted)", fontsize=FONT_SIZE)
    profile_axis.set_ylabel("Median glucose\nby hour (mg/dL)", fontsize=FONT_SIZE)
    profile_axis.legend(loc="upper center", bbox_to_anchor=(0.5, -0.2), ncol=3, frameon=False, fontsize=FONT_SIZE)

    # The person's three changes on the drill-down outcome, above the panels.
    figure.suptitle(
        f"Person {person_number}. Change in time in range 70-180 mg/dL: "
        f"recorded {person_changes[f'recorded_change_{DRILL_DOWN_OUTCOME}']:+.1f}, "
        f"LoopEval {person_changes[f'loopeval_change_{DRILL_DOWN_OUTCOME}']:+.1f}, "
        f"PyLoopEval {person_changes[f'pyloopeval_change_{DRILL_DOWN_OUTCOME}']:+.1f} percentage points",
        fontsize=FONT_SIZE + 2)

    for axis in (temp_axis, bolus_axis, second_axis, profile_axis):
        style_axis(axis)
    figure.tight_layout()
    figure.savefig(output_path, dpi=PERSON_FIGURE_DPI, bbox_inches="tight")
    plt.close(figure)


def choose_drill_down_people(changes):
    """The people drawn one by one, by kind.

    Chosen on LoopEval's prediction error: the people whose simulated change was closest to,
    furthest below, and furthest above the recorded change. A fourth kind is the people on
    whom the two simulators differ most.
    """
    error_column = f"loopeval_prediction_error_{DRILL_DOWN_OUTCOME}"
    by_error = changes.sort_values(error_column)
    by_absolute_error = changes.reindex(changes[error_column].abs().sort_values().index)
    simulator_difference = (changes[f"pyloopeval_change_{DRILL_DOWN_OUTCOME}"] - changes[f"loopeval_change_{DRILL_DOWN_OUTCOME}"]).abs()
    by_simulator_difference = changes.reindex(simulator_difference.sort_values().index)
    return {
        "closest": list(by_absolute_error["person"].head(DRILL_DOWN_PEOPLE_PER_KIND)),
        "simulated_too_low": list(by_error["person"].head(DRILL_DOWN_PEOPLE_PER_KIND)),
        "simulated_too_high": list(by_error["person"].tail(DRILL_DOWN_PEOPLE_PER_KIND)),
        "simulators_differ": list(by_simulator_difference["person"].tail(DRILL_DOWN_PEOPLE_PER_KIND)),
    }


# =============================================================================
# Main
# =============================================================================
def keep_people_with_recorded_decisions(outcomes, left_out):
    """Move the people without recorded Loop decisions from the outcomes to the left-out table."""
    without_decisions = outcomes[outcomes["group"] != RECORDED_DECISIONS]
    newly_left_out = without_decisions[["person", "alias", "group"]].drop_duplicates().assign(reason=LEFT_OUT_ON_REQUEST)
    kept_outcomes = outcomes[outcomes["group"] == RECORDED_DECISIONS].reset_index(drop=True)
    return kept_outcomes, pd.concat([left_out, newly_left_out], ignore_index=True)


def run_analysis(bundle_folder, loopeval_folder, pyloopeval_folder, output_folder, recorded_decisions_only=False,
                 replayed_period=FIRST_PERIOD, quiet_hours_only=False):
    os.makedirs(os.path.join(output_folder, "figures"), exist_ok=True)

    # Step 1: score every set for every person both simulators replayed.
    outcomes, series_by_person, left_out = score_people(bundle_folder, loopeval_folder, pyloopeval_folder,
                                                        replayed_period=replayed_period, quiet_hours_only=quiet_hours_only)
    if recorded_decisions_only:
        outcomes, left_out = keep_people_with_recorded_decisions(outcomes, left_out)
    outcomes.to_csv(os.path.join(output_folder, "outcomes_by_person.csv"), index=False)
    left_out.to_csv(os.path.join(output_folder, "people_left_out.csv"), index=False)
    print(f"[1/4] scored {outcomes['person'].nunique()} people; {len(left_out)} left out")
    if len(left_out) > 0:
        print(left_out.groupby(["group", "reason"]).size().to_string())

    # Step 2: the recorded change and each simulator's change, person by person.
    changes = changes_by_person(outcomes, replayed_period)
    changes.to_csv(os.path.join(output_folder, "changes_by_person.csv"), index=False)
    print("[2/4] wrote changes_by_person.csv")

    # Step 3: each simulator's change against the recorded change, and the simulators against each other.
    summary = summarize_prediction(changes)
    summary.to_csv(os.path.join(output_folder, "prediction_summary.csv"), index=False)
    agreement = summarize_simulator_agreement(changes)
    agreement.to_csv(os.path.join(output_folder, "simulator_agreement.csv"), index=False)
    print("[3/4] prediction summary")
    for (simulator, group), group_summary in summary.groupby(["simulator", "group"], sort=False):
        print(f"\n{simulator}, {group}")
        print(group_summary.drop(columns=["simulator", "group"]).set_index("outcome").T.round(2).to_string())
    print("\nPyLoopEval's simulated change against LoopEval's")
    print(agreement.round(2).to_string(index=False))

    # Step 4: the figures.
    draw_change_distributions(changes, os.path.join(output_folder, "figures", "change_distributions.png"))
    draw_change_distributions_with_ordinary_movement(changes, os.path.join(output_folder, "figures", "change_distributions_with_ordinary_movement.png"))
    draw_change_distributions(changes, os.path.join(output_folder, "figures", "change_distributions_connected.png"), connect_people=True)
    draw_change_distributions_with_ordinary_movement(changes, os.path.join(output_folder, "figures", "change_distributions_with_ordinary_movement_connected.png"), connect_people=True)
    draw_change_scatter(changes, os.path.join(output_folder, "figures", "change_scatter.png"))
    draw_change_scatter(changes, os.path.join(output_folder, "figures", "change_scatter_with_ordinary_movement.png"), with_ordinary_movement=True)
    draw_change_scatter_movement_connected(changes, os.path.join(output_folder, "figures", "change_scatter_movement_connected.png"))
    draw_simulator_agreement(changes, os.path.join(output_folder, "figures", "simulator_agreement.png"))
    # The people drawn one by one depend on the data, so figures of an earlier run are removed first.
    for file_name in os.listdir(os.path.join(output_folder, "figures")):
        if file_name.startswith("person_") and file_name.endswith(".png"):
            os.remove(os.path.join(output_folder, "figures", file_name))
    # The figures of single people show the whole first period, so they are drawn for that case only.
    if replayed_period != FIRST_PERIOD or quiet_hours_only:
        print("\n[4/4] figures written; the figures of single people are not drawn for this case")
        print(f"\nOutput: {output_folder}")
        return outcomes, changes, summary
    drill_down = choose_drill_down_people(changes)
    changes_by_person_number = changes.set_index("person")
    chosen_rows = []
    for kind, person_numbers in drill_down.items():
        for person_number in person_numbers:
            person_changes = changes_by_person_number.loc[person_number]
            draw_person(person_number, series_by_person[person_number], person_changes,
                        os.path.join(output_folder, "figures", f"person_{person_number}_{kind}.png"))
            chosen_rows.append({
                "kind": kind,
                "person": person_number,
                "group": person_changes["group"],
                "recorded_change": person_changes[f"recorded_change_{DRILL_DOWN_OUTCOME}"],
                "loopeval_change": person_changes[f"loopeval_change_{DRILL_DOWN_OUTCOME}"],
                "pyloopeval_change": person_changes[f"pyloopeval_change_{DRILL_DOWN_OUTCOME}"],
            })
    print("\n[4/4] drill-down people (time in range, percentage points)")
    print(pd.DataFrame(chosen_rows).round(1).to_string(index=False))
    print(f"\nOutput: {output_folder}")
    return outcomes, changes, summary


def main(argv=None):
    parser = argparse.ArgumentParser(description="Compare each simulator's change at the strategy switch with the recorded change.")
    parser.add_argument("bundle_folder", help="folder holding one LoopEval input folder per person")
    parser.add_argument("--loopeval-folder", required=True, help="the output folder of replay_transition_strategies.py")
    parser.add_argument("--pyloopeval-folder", required=True, help="the output folder of pyloopeval/run_comparison.py (arms loop_temp_basal and loop_automatic_bolus)")
    parser.add_argument("--output-folder", required=True, help="where tables and figures are written (keep it out of the repository)")
    parser.add_argument("--recorded-decisions-only", action="store_true", help="leave out the people whose export holds no recorded Loop decision (HealthKit only)")
    parser.add_argument("--replayed-period", choices=PERIODS, default=FIRST_PERIOD,
                        help="the period the replays are of: seg1 (temporary basal, the default) or seg2 (automatic bolus)")
    parser.add_argument("--quiet-hours-only", action="store_true",
                        help=f"score every set on each person's quiet {QUIET_HOURS_LENGTH} hours of the day only")
    arguments = parser.parse_args(argv)
    run_analysis(arguments.bundle_folder, arguments.loopeval_folder, arguments.pyloopeval_folder, arguments.output_folder,
                 recorded_decisions_only=arguments.recorded_decisions_only,
                 replayed_period=arguments.replayed_period, quiet_hours_only=arguments.quiet_hours_only)


if __name__ == "__main__":
    main()
