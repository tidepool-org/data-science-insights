"""Timing, a progress line, and a kept record for the long runs: the staging driver,
the analysis driver, the integration harness, and the test runner.

A run is a sequence of named steps. Each step is announced with where the run
stands (the step number, the time elapsed, an estimate of the time left), its
duration is printed when it ends, and the run closes with a table of every step
and the total beside the previous run's.

Every run appends its steps to one file, outputs/run_times/run_times.csv under the
project root (git-ignored, like every output; on Databricks it sits in the
Workspace copy and comes down with the outputs folder): one row per step with the
run's start time, its label, the step, the seconds, and whether it passed. The
file is the record over time (production_runs/show_run_times.py summarises it) and
the source of the estimate: the durations of the latest earlier run with the same
label. With no earlier run the estimate is the mean of the steps finished so far
times the steps left, when the number of steps is known, and is left out otherwise.
A run can be given its own first estimates (`estimates`), used only when no earlier
run has its label: the one-click run takes them from the records of its four steps.
If the outputs folder cannot be written the file goes to the temp folder and the
run says so; a failure to write never fails a run.

Since 2026-12-04 a staging run also records which device-data source it read: the
raw device-data table or the copy of the Loop users' records
(data_staging/export_loop_user_records.py). The marker is the last field of each of
its rows. A row written before that date has no marker and read the raw table, and
is read so. A staging run closes with each table's build time beside the latest
earlier build of the same table that read the raw table
(compare_with_raw_source_builds, print_source_comparison).

No Spark, no third-party imports: the test runner and the harness load it too.
"""
import csv
import datetime as dt
import math
import os
import statistics
import tempfile
import time

HISTORY_COLUMNS = ["run_started_utc", "run_label", "step_number", "step", "seconds", "passed", "steps_in_run",
                   "device_data_source"]
# The device-data source a staging run read, the last field of its rows. A row with no
# marker (every row written before 2026-12-04, and every run that reads no device data)
# is read as the raw table.
DEVICE_DATA_SOURCE_COLUMN = "device_data_source"
SOURCE_RAW = "raw"
SOURCE_LOOP_USER_RECORDS = "loop_user_records"
# Set to a path to send the record somewhere else (the stub-driven tests do).
HISTORY_PATH = None
# What a step's name ends with when nothing in it ran because the record of earlier builds
# showed it unchanged (run_reuse.py). Its few seconds are recorded under this name, so they
# are never read as the time the step takes to build.
KEPT_SUFFIX = " (kept)"


def default_history_path():
    """outputs/run_times/run_times.csv under the project root, found from this module's own
    location (production_runs/ is one level below the root)."""
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return os.path.join(root, "outputs", "run_times", "run_times.csv")


def history_path():
    return HISTORY_PATH if HISTORY_PATH is not None else default_history_path()


def format_duration(seconds):
    """A duration for a progress line: 42s, 3m05s, 1h02m."""
    seconds = int(round(max(0.0, seconds)))
    if seconds < 60:
        return f"{seconds}s"
    minutes, seconds = divmod(seconds, 60)
    if minutes < 60:
        return f"{minutes}m{seconds:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h{minutes:02d}m"


def read_history(path=None):
    """Every recorded step, oldest first, as dicts with `seconds` a float and `passed` a bool."""
    path = path if path is not None else history_path()
    try:
        with open(path, newline="") as handle:
            rows = list(csv.DictReader(handle))
    except OSError:
        return []
    for row in rows:
        row["seconds"] = float(row["seconds"])
        row["passed"] = row["passed"] == "1"
        # The marker is under its own column in a file begun since 2026-12-04. In a file begun
        # earlier the header has no such column, and a newer row's marker is the field past the
        # header's last, which the reader hands over under the key None.
        beyond_the_header = row.pop(None, None) or []
        marker = row.get(DEVICE_DATA_SOURCE_COLUMN) or (beyond_the_header[0] if beyond_the_header else "")
        row[DEVICE_DATA_SOURCE_COLUMN] = marker or SOURCE_RAW
    return rows


def runs_by_label(rows):
    """{label: [run, ...]} oldest first, each run {"started", "steps": {step: seconds}, "total", "passed"}."""
    runs = {}
    for row in rows:
        key = (row["run_label"], row["run_started_utc"])
        run = runs.setdefault(key, {"started": row["run_started_utc"], "steps": {}, "total": 0.0, "passed": True})
        run["steps"][row["step"]] = row["seconds"]
        run["total"] += row["seconds"]
        run["passed"] = run["passed"] and row["passed"]
    by_label = {}
    for (label, _), run in sorted(runs.items(), key=lambda item: item[0][1]):
        by_label.setdefault(label, []).append(run)
    return by_label


def latest_step_seconds(rows, label_prefix):
    """{step: seconds} over every run whose label starts with `label_prefix`: each step's duration
    in the latest such run that has it. A first estimate for a run of a selection never run before,
    drawn from the runs of other selections of the same driver."""
    latest = {}
    for label, runs in runs_by_label(rows).items():
        if label.startswith(label_prefix):
            for run in runs:
                for step, seconds in run["steps"].items():
                    if step.endswith(KEPT_SUFFIX):
                        continue
                    if step not in latest or run["started"] >= latest[step][0]:
                        latest[step] = (run["started"], seconds)
    return {step: seconds for step, (_, seconds) in latest.items()}


def summarize(rows, last=5):
    """Per label: how many runs, the latest total against the median, the last few totals, and
    the steps whose latest duration moved most against their own median."""
    lines = []
    for label, runs in sorted(runs_by_label(rows).items()):
        totals = [run["total"] for run in runs]
        latest = runs[-1]
        lines.append(f"{label}: {len(runs)} run(s), latest {format_duration(totals[-1])} on {latest['started']}"
                     f", median {format_duration(statistics.median(totals))}")
        lines.append("  last totals: " + ", ".join(f"{run['started'][:16]} {format_duration(run['total'])}"
                                                   f"{'' if run['passed'] else ' (a step failed)'}" for run in runs[-last:]))
        moved = []
        for step, seconds in latest["steps"].items():
            earlier = [run["steps"][step] for run in runs[:-1] if step in run["steps"]]
            if earlier:
                moved.append((seconds - statistics.median(earlier), step, seconds, statistics.median(earlier)))
        for change, step, seconds, median in sorted(moved, key=lambda item: -abs(item[0]))[:last]:
            if abs(change) >= 1.0:
                lines.append(f"  {step}: {format_duration(seconds)} against a median of {format_duration(median)}"
                             f" ({'+' if change > 0 else '-'}{format_duration(abs(change))})")
    return lines


def compare_with_raw_source_builds(rows, steps, run_started_utc, label_prefix, device_data_source,
                                   extract_step_prefix=None, extract_built=False):
    """This run's build time for each table beside the latest earlier build of the same table
    that read the raw device-data table. Pure: no file, no clock.

    `rows` is the recorded history (read_history), `steps` this run's (name, seconds, passed)
    as RunProgress.finish returns them, and `run_started_utc` its start as recorded. An earlier
    build is a passed step of the same name in a run whose label starts with `label_prefix`,
    that started before this run, and whose rows carry the raw-source marker or none. The steps
    whose names start with `extract_step_prefix` build the copy of the Loop users' records: they
    are kept out of the table and the totals and reported on their own. The number of runs that
    pay the copy's build time back is that time over the time saved on the tables that have an
    earlier build, rounded up; it is None unless this run read the copy, built it
    (`extract_built`), and was faster on those tables.

    Returns {"device_data_source", "tables": [{"table", "seconds", "earlier_seconds",
    "earlier_run_started_utc", "difference_seconds"}], "compared_tables", "compared_seconds",
    "compared_earlier_seconds", "compared_difference_seconds", "all_tables_seconds",
    "extract_step_ran", "extract_seconds", "extract_built", "runs_to_pay_back"}."""
    latest_raw_build = {}
    for row in rows:
        if (row["run_label"].startswith(label_prefix) and row["run_started_utc"] < run_started_utc and row["passed"]
                and row.get(DEVICE_DATA_SOURCE_COLUMN, SOURCE_RAW) == SOURCE_RAW):
            known = latest_raw_build.get(row["step"])
            if known is None or row["run_started_utc"] >= known[0]:
                latest_raw_build[row["step"]] = (row["run_started_utc"], row["seconds"])

    def builds_the_extract(name):
        return extract_step_prefix is not None and name.startswith(extract_step_prefix)

    tables = []
    for name, seconds, _ in steps:
        if builds_the_extract(name):
            continue
        earlier = latest_raw_build.get(name)
        tables.append({
            "table": name,
            "seconds": seconds,
            "earlier_seconds": None if earlier is None else earlier[1],
            "earlier_run_started_utc": None if earlier is None else earlier[0],
            "difference_seconds": None if earlier is None else seconds - earlier[1],
        })
    compared = [table for table in tables if table["earlier_seconds"] is not None]
    compared_seconds = sum(table["seconds"] for table in compared)
    compared_earlier_seconds = sum(table["earlier_seconds"] for table in compared)
    extract_seconds = sum(seconds for name, seconds, _ in steps if builds_the_extract(name))
    saved_seconds = compared_earlier_seconds - compared_seconds
    pays_back = device_data_source == SOURCE_LOOP_USER_RECORDS and extract_built and saved_seconds > 0
    return {
        "device_data_source": device_data_source,
        "tables": tables,
        "compared_tables": len(compared),
        "compared_seconds": compared_seconds,
        "compared_earlier_seconds": compared_earlier_seconds,
        "compared_difference_seconds": compared_seconds - compared_earlier_seconds,
        "all_tables_seconds": sum(table["seconds"] for table in tables),
        "extract_step_ran": any(builds_the_extract(name) for name, _, _ in steps),
        "extract_seconds": extract_seconds,
        "extract_built": bool(extract_built),
        "runs_to_pay_back": max(1, math.ceil(extract_seconds / saved_seconds)) if pays_back else None,
    }


def _signed_duration(seconds):
    """A difference of durations with its sign: -2m00s for a build two minutes faster."""
    return ("+" if seconds > 0 else "-" if seconds < 0 else "") + format_duration(abs(seconds))


def print_source_comparison(comparison, emit=print):
    """Print compare_with_raw_source_builds's result: one line per table, the totals, the
    extract step on its own line, and the number of runs that pay its build time back."""
    read = {SOURCE_RAW: "the raw device-data table",
            SOURCE_LOOP_USER_RECORDS: "the copy of the Loop users' records"}[comparison["device_data_source"]]
    emit(f"build times of this run, which read {read}, beside the latest earlier build of each table "
         f"that read the raw device-data table")
    tables = comparison["tables"]
    width = max([len(table["table"]) for table in tables] + [len("total of the tables with an earlier build")])
    emit(f"  {'table':<{width}}  {'this run':>8}  {'earlier':>8}  {'difference':>10}")
    for table in tables:
        if table["earlier_seconds"] is None:
            emit(f"  {table['table']:<{width}}  {format_duration(table['seconds']):>8}  no earlier build recorded")
        else:
            emit(f"  {table['table']:<{width}}  {format_duration(table['seconds']):>8}  "
                 f"{format_duration(table['earlier_seconds']):>8}  {_signed_duration(table['difference_seconds']):>10}"
                 f"  (built {table['earlier_run_started_utc'][:10]})")
    if comparison["compared_tables"]:
        emit(f"  {'total of the tables with an earlier build':<{width}}  {format_duration(comparison['compared_seconds']):>8}  "
             f"{format_duration(comparison['compared_earlier_seconds']):>8}  "
             f"{_signed_duration(comparison['compared_difference_seconds']):>10}")
    else:
        emit(f"  {'total of the tables with an earlier build':<{width}}  no earlier build recorded")
    emit(f"  {'total of every table of this run':<{width}}  {format_duration(comparison['all_tables_seconds']):>8}")
    if comparison["device_data_source"] != SOURCE_LOOP_USER_RECORDS:
        return
    if not comparison["extract_step_ran"]:
        emit("  the loop_user_records step was not part of this run, so the runs that pay the copy's build back "
             "are not computed here")
        return
    state = "built in this run" if comparison["extract_built"] else "kept in this run, so this is the time of the check"
    emit(f"  {'the loop_user_records step, outside the totals':<{width}}  "
         f"{format_duration(comparison['extract_seconds']):>8}  ({state})")
    saved_seconds = -comparison["compared_difference_seconds"]
    if comparison["runs_to_pay_back"] is not None:
        emit(f"  the tables with an earlier build took {format_duration(saved_seconds)} less than their earlier builds, "
             f"so the build of the copy is paid back after {comparison['runs_to_pay_back']} run(s) of these tables")
    elif not comparison["extract_built"]:
        emit("  the copy was not built in this run, so the runs that pay its build back are not computed here")
    elif not comparison["compared_tables"]:
        emit("  no table of this run has an earlier build to compare with, so the runs that pay the copy's build "
             "back cannot be computed")
    else:
        emit("  the tables with an earlier build were not faster in this run, so the build of the copy is not paid back")


class RunProgress:
    """The steps of one run, timed and recorded. `label` names the run and its selection, so
    a later run of the same selection finds this one's durations; `total` is the number of
    steps when it is known up front."""

    def __init__(self, label, total=None, clock=time.monotonic, history=None, emit=print, now=None, estimates=None,
                 device_data_source="", forecast=None):
        self.label = label
        # Which device-data source the run read, recorded on each of its rows: a staging run
        # passes SOURCE_RAW or SOURCE_LOOP_USER_RECORDS, and every other run leaves it empty.
        self.device_data_source = device_data_source
        self.total = total
        self._clock = clock
        self._emit = emit
        self._history = history if history is not None else history_path()
        self._run_started_utc = (now if now is not None else dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds")
        earlier = runs_by_label(read_history(self._history)).get(label, [])
        # The durations the estimate is drawn from: the latest earlier run of this label, and
        # the caller's own estimates when there is none.
        self._previous = earlier[-1]["steps"] if earlier else dict(estimates or {})
        self._units = {}          # step name -> the builds decided in it (note_units)
        self._previous_total = earlier[-1]["total"] if earlier else None
        if self.total is None and self._previous:
            self.total = len(self._previous)
        self.use_forecast(forecast)
        self._started = clock()
        self._steps = []          # (name, seconds, ok), in run order
        self._open = None         # (name, start time, announced)
        self._seen = {}

    def _key(self, name):
        """A step's name, numbered when the run repeats it (a build run per variant)."""
        self._seen[name] = self._seen.get(name, 0) + 1
        return name if self._seen[name] == 1 else f"{name} #{self._seen[name]}"

    def step(self, name, line=None, announce=True):
        """Close the open step, then open `name`. Announced steps print `line` (the name by
        default) with the run's status, and their duration when they end."""
        self.end_step()
        key = self._key(name)
        self._open = (key, self._clock(), announce)
        if announce:
            self._emit(f"{line if line is not None else name}  ({self.status()})")

    def mark_open_step_kept(self):
        """Record the open step as kept: nothing in it ran (run_reuse.py). Its name takes KEPT_SUFFIX."""
        if self._open is not None and not self._open[0].endswith(KEPT_SUFFIX):
            key, started, announced = self._open
            self._open = (key + KEPT_SUFFIX, started, announced)

    def use_forecast(self, seconds_by_step):
        """Take the time left from `seconds_by_step`, the time each step is expected to take in
        this run given what the run will build (run_forecast.py), in place of the earlier run's
        durations. The number of steps is left as it was. Nothing changes when it is empty."""
        if seconds_by_step:
            self._previous = dict(seconds_by_step)

    def note_units(self, units):
        """Note the builds decided in the open step, as Reuse.units_since_mark() gives them
        ({build: {code file: hash}}), for the step map the next run's estimate reads (run_forecast.py)."""
        if self._open is not None and units:
            key = self._open[0]
            key = key[:-len(KEPT_SUFFIX)] if key.endswith(KEPT_SUFFIX) else key
            self._units.setdefault(key, {}).update(units)

    def _write_step_units(self):
        """Add this run's steps to the step map. A failure is said in one line and changes nothing else."""
        if not self._units:
            return
        try:
            import run_forecast
            run_forecast.write_step_units(self.label, self._run_started_utc, self._units,
                                          path=run_forecast.step_units_path(self._history))
        except Exception as error:  # noqa: BLE001  (the map only feeds the next run's estimate)
            self._emit(f"  the step map of this run was not written ({type(error).__name__}: {error})")

    def end_step(self, ok=True):
        """Close the open step and return its seconds (None when no step is open)."""
        if self._open is None:
            return None
        key, started, announced = self._open
        seconds = self._clock() - started
        self._steps.append((key, seconds, ok))
        self._open = None
        if announced:
            self._emit(f"    took {format_duration(seconds)}")
        return seconds

    def _remaining_seconds(self):
        """The estimate of the time left, or None when there is nothing to base it on."""
        # a kept step is done under the name it is built under
        done = {name[:-len(KEPT_SUFFIX)] if name.endswith(KEPT_SUFFIX) else name for name, _, _ in self._steps}
        open_elapsed = 0.0 if self._open is None else self._clock() - self._open[1]
        if self._previous:
            # the earlier run's steps under the names they are built under too: a step it kept is
            # recorded as "<name> (kept)" and is the same step as "<name>" in this run
            previous = {(name[:-len(KEPT_SUFFIX)] if name.endswith(KEPT_SUFFIX) else name): seconds
                        for name, seconds in self._previous.items()}
            left = sum(seconds for name, seconds in previous.items() if name not in done)
            open_name = None if self._open is None else (
                self._open[0][:-len(KEPT_SUFFIX)] if self._open[0].endswith(KEPT_SUFFIX) else self._open[0])
            if open_name in previous:
                left -= min(open_elapsed, previous[open_name])
            return max(0.0, left)
        if self.total is not None and self._steps:
            mean = sum(seconds for _, seconds, _ in self._steps) / len(self._steps)
            return max(0.0, mean * (self.total - len(self._steps)) - open_elapsed)
        return None

    def status(self):
        """Where the run stands: the step number, the time elapsed, the time left."""
        number = len(self._steps) + (1 if self._open is not None else 0)
        position = f"{number}/{self.total}" if self.total is not None else f"step {number}"
        text = f"{position}, {format_duration(self._clock() - self._started)} elapsed"
        left = self._remaining_seconds()
        return text if left is None else f"{text}, about {format_duration(left)} left"

    def _append_history(self):
        """Append this run's steps to the record; the temp folder when outputs/ cannot be written."""
        rows = [[self._run_started_utc, self.label, number, name, f"{seconds:.1f}", "1" if ok else "0", len(self._steps),
                 self.device_data_source]
                for number, (name, seconds, ok) in enumerate(self._steps, 1)]
        for path in (self._history, os.path.join(tempfile.gettempdir(), "fda_run_times.csv")):
            try:
                os.makedirs(os.path.dirname(path), exist_ok=True)
                is_new = not os.path.exists(path) or os.path.getsize(path) == 0
                with open(path, "a", newline="") as handle:
                    writer = csv.writer(handle)
                    if is_new:
                        writer.writerow(HISTORY_COLUMNS)
                    writer.writerows(rows)
                return path
            except OSError:
                continue
        return None

    def finish(self, announce=True):
        """Close the run: append its steps to the record, print the table of steps and the
        total against the previous run's when announced, and return the totals."""
        self.end_step()
        total = self._clock() - self._started
        recorded_at = self._append_history() if self._steps else None
        self._write_step_units()
        slowest = sorted(((name, seconds) for name, seconds, _ in self._steps), key=lambda pair: -pair[1])
        against = "" if self._previous_total is None else f" (the previous run: {format_duration(self._previous_total)})"
        if announce and self._steps:
            width = max(len(name) for name, _, _ in self._steps)
            self._emit(f"[{self.label}] {len(self._steps)} step(s) in {format_duration(total)}{against}")
            for name, seconds, ok in self._steps:
                share = 100.0 * seconds / total if total > 0 else 0.0
                self._emit(f"  {name:<{width}}  {format_duration(seconds):>7}  {share:4.0f}%{'' if ok else '  FAILED'}")
            self._emit(f"  times recorded in {recorded_at}" if recorded_at else "  times could not be recorded")
        return {"total_seconds": total, "steps": list(self._steps), "slowest": slowest,
                "previous_total_seconds": self._previous_total, "recorded_at": recorded_at,
                "run_started_utc": self._run_started_utc}
