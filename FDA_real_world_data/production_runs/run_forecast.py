"""The time a run's builds will take, worked out before the first build from what the run will keep.

MC, 2026-12-10: "is the estimated total run time based on the specific subset of things that need
to be rerun after the reuse layer?", then "I would imagine you would just track the runtime of each
build step/test and then add them for the next run". The run times of each timed step are already
tracked (run_progress.py). This file adds the part that was missing: which of those steps this run
will build and which it will keep (run_reuse.py), so that the times added are those of the steps
that run.

Read
  1. The record of earlier builds, the reader of the code, and the decision of run_reuse.py, all
     through the run's own Reuse (Reuse.before_the_run), so each table's history is read once.
  2. The run times of earlier runs (run_progress.read_history): each step's latest time when it
     was built and its latest time when it was kept.
  3. The step map: which builds each timed step held in the latest run that made it, and the
     hash each file of their code had then. It is written by RunProgress when a run ends
     (STEP_UNITS_FILE beside the run times).

Done
  Each build on record that a step of this run holds is put in one of three states:
    builds     the switches force it, no earlier build is on record, the earlier build cannot be
               reused, a part of its code has changed, a table or file it read or wrote is not as
               recorded, or it reads a table that a build in this state writes;
    may build  it reads a table or a file that a build which runs again may leave unchanged
               (the table of a build that can never be kept is compared by content, and a file
               by its hash), or a file of its code has changed and the code itself cannot be
               compared before the build is called;
    kept       none of these.
  A step builds when a build it holds builds, may build when one may, and is kept otherwise.
  The estimate is a range: the low end adds the built time of the steps that build and the kept
  time of every other step; the high end takes the built time for the steps that may build too.

Produced
  Nothing is written and no build is called. A step with no time on record, or with no record
  of the builds it holds, is counted and named, and no time is added for it.

Limits
  Whether a table comes out changed is known only when its build has run, so the estimate is a
  range and not one figure. A build's code is compared part by part, as run_reuse.py does, when
  its function is loaded before the run (the staging files are); a part reached only through an
  argument is not compared, and such a build is placed in "may build". An analysis file is
  loaded only when its turn comes, and nine of them change a plotting or warning setting when
  loaded, so the estimate never loads one: an analysis is compared by the hash of each file its
  code is in, and a changed file places it in "may build" even when the parts it uses are
  unchanged (an edit to a file many analyses share widens the range). The hashes are taken when
  the step ends, so a file saved while its build ran is seen as that build's code.
  A step this run makes for the first time is not in the step map and has no estimate.
  A step kept for the first time has no kept time on record: it is named and adds nothing.

The drivers
  A build driver (run_production_staging.py, run_production_analyses.py) makes two calls:
  announce() before its first build, on its own Reuse, and note() as each timed step ends.
  A one-click driver (run_everything.py, run_insulin.py, run_exercise.py,
  run_insulin_and_exercise.py) calls announce_total() once: the latest earlier run of the same
  steps, with each step that ran a build driver replaced by that driver's estimate plus the
  step's time outside its timed builds. The tests and the packaging keep their earlier times.
  At that point no build file is loaded and no table's history is read, so every build is
  compared by its files and the range is wider than the one the build driver prints when its
  turn comes. The record of earlier builds is read once more for it, through a Reuse that is
  never given a build. Each of the three calls catches its own failure and says it in one line.
"""

import datetime as dt
import json
import os
import sys
import types

import run_progress
import run_reuse

BUILDS, MAY_BUILD, KEPT = "builds", "may build", "kept"
_RANK = {KEPT: 0, MAY_BUILD: 1, BUILDS: 2}
# The step map: {driver: {step: {"units": {build: {code file: its hash when the step was made}},
# "run": the run that last made the step}}}.
STEP_UNITS_FILE = "step_units.json"
# How many steps the opening line names in each state.
STEPS_NAMED = 4


# ---------------------------------------------------------------------------
# The step map
# ---------------------------------------------------------------------------

def step_units_path(history=None):
    """The step map's file, beside the run times."""
    return os.path.join(os.path.dirname(history if history is not None else run_progress.history_path()), STEP_UNITS_FILE)


def driver_of(label):
    """The driver a run label belongs to: the label up to its first colon ("production_staging")."""
    return label.split(":", 1)[0]


def read_step_units(label, path=None):
    """{step: {"units": [...], "run": ...}} for the driver of `label`; empty when there is no map."""
    try:
        with open(path if path is not None else step_units_path()) as handle:
            return json.load(handle).get(driver_of(label), {})
    except (OSError, ValueError):
        return {}


def write_step_units(label, run_started_utc, units_by_step, path=None):
    """Add this run's steps to the map of its driver, each step replacing its earlier entry, and
    leave the steps this run did not make as they were. Returns the path, or None when the file
    could not be written."""
    path = path if path is not None else step_units_path()
    try:
        try:
            with open(path) as handle:
                everything = json.load(handle)
        except (OSError, ValueError):
            everything = {}
        of_driver = everything.setdefault(driver_of(label), {})
        for step, units in units_by_step.items():
            of_driver[step] = {"units": {unit: dict(files) for unit, files in sorted(units.items())}, "run": run_started_utc}
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path + ".writing", "w") as handle:
            json.dump(everything, handle, indent=1, sort_keys=True)
        os.replace(path + ".writing", path)
        return path
    except OSError:
        return None


# ---------------------------------------------------------------------------
# The state of each build
# ---------------------------------------------------------------------------

def unit_function(unit):
    """(file, qualified name) of the function a unit is a call of: "a/b.py:run(x=1)" gives ("a/b.py", "run")."""
    file, _, call = unit.partition(":")
    return file, call.split("(", 1)[0]


def functions_of_project(code_reader, functions=(), modules=None):
    """{(file, qualified name): function} for `functions` and for every function a loaded module
    of this project holds at its top level. Nothing is imported."""
    found = {}
    candidates = list(functions)
    for module in list((modules if modules is not None else sys.modules).values()):
        if code_reader.is_local(getattr(module, "__file__", None)):
            candidates.extend(value for value in list(vars(module).values())
                              if isinstance(value, types.FunctionType) or hasattr(value, run_reuse.REUSE_ORIGINAL))
    for candidate in candidates:
        function = run_reuse.original_of(candidate)
        if isinstance(function, types.FunctionType) and code_reader.is_local(function.__code__.co_filename):
            found.setdefault((code_reader.relative(function.__code__.co_filename), function.__qualname__), function)
    return found


def state_of_units(view, units, functions=(), modules=None, tables=True):
    """{unit: (state, reason)} for `units` ({unit: {code file: hash on the step map}}), from
    `view` (Reuse.before_the_run()). A unit with no row on record builds. With `tables` False the
    tables and files a build read and wrote are not looked at (no table's history is read): the
    code, the switches, and the readers of what is built again only. Nothing is built, written,
    or imported."""
    recorded, code_reader = view["recorded"], view["code_reader"]
    if not view["enabled"]:
        return {unit: (BUILDS, "reuse is off (REUSE_UNCHANGED)") for unit in units}
    known = functions_of_project(code_reader, functions, modules)
    states, file_hashes = {}, {}
    for unit, files_on_map in units.items():
        row = recorded.get(unit)
        if row is None:
            states[unit] = (BUILDS, "no earlier build is on record")
            continue
        recorded_parts = json.loads(row["parts"])
        if tables:
            # the switches, the earlier build's own record, and the tables and files it read and wrote
            build, reason = view["decide"](row, recorded_parts)
        elif view["force"]:
            build, reason = True, "a rebuild was forced (FORCE_REBUILD)"
        elif row.get("not_reusable"):
            build, reason = True, f"the earlier build cannot be reused: {row['not_reusable']}"
        else:
            build, reason = False, f"built {row['built_at_utc']} by {row['run']}; its code is unchanged"
        if build:
            states[unit] = (BUILDS, reason)
            continue
        function = known.get(unit_function(unit))
        if function is None:
            # Not loaded, and never loaded here: compared by the files its code is in.
            for file in files_on_map:
                if file not in file_hashes:
                    file_hashes[file] = view["file_hash_of"](file)
            changed_files = sorted(file for file, was in files_on_map.items() if file_hashes[file] != was)
            if not files_on_map:
                states[unit] = (MAY_BUILD, "the files of its code are not on the step map")
            elif changed_files:
                more = "" if len(changed_files) <= run_reuse.CHANGES_NAMED else f", and {len(changed_files) - run_reuse.CHANGES_NAMED} more"
                states[unit] = (MAY_BUILD, f"changed since its step was last made: {', '.join(changed_files[:run_reuse.CHANGES_NAMED])}{more}")
            else:
                states[unit] = (KEPT, reason)
            continue
        try:
            current = code_reader.parts_of(function, [[], {}])
        except Exception as error:  # noqa: BLE001  (code that cannot be read is decided when it is called)
            states[unit] = (MAY_BUILD, f"its code could not be read before the run ({type(error).__name__})")
            continue
        changed = sorted(name for name in current
                         if name != run_reuse.ARGUMENTS_PART and recorded_parts.get(name) != current[name])
        through_arguments = [name for name in recorded_parts if name not in current and name != run_reuse.ARGUMENTS_PART]
        if changed:
            more = "" if len(changed) <= run_reuse.CHANGES_NAMED else f", and {len(changed) - run_reuse.CHANGES_NAMED} more"
            states[unit] = (BUILDS, f"changed since the earlier build: {', '.join(changed[:run_reuse.CHANGES_NAMED])}{more}")
        elif through_arguments:
            states[unit] = (MAY_BUILD, f"{len(through_arguments)} part(s) of its code are reached through its arguments "
                                       "and are compared when it is called")
        else:
            states[unit] = (KEPT, reason)
    return _with_readers(states, recorded)


def _with_readers(states, recorded):
    """`states` with each build that reads what another build of `states` writes raised to that
    build's consequence: a table rewritten is a new version, so its readers build, unless the
    table is compared by content (the table of a build that can never be kept) or the thing read
    is a file (compared by its hash), in which case its readers may build."""
    written = {}        # table or file -> [(unit that writes it, whether a rewrite may leave it unchanged)]
    read = {}
    for unit in states:
        row = recorded.get(unit)
        if row is None:
            continue
        inputs, outputs = json.loads(row["inputs"]), json.loads(row["outputs"])
        read[unit] = list(inputs["tables"]) + list(inputs["files"])
        by_content = set(outputs.get("content", {}))
        for table in outputs["tables"]:
            written.setdefault(table, []).append((unit, table in by_content))
        for path in outputs["files"]:
            written.setdefault(path, []).append((unit, True))
    states = dict(states)
    moved = True
    while moved:
        moved = False
        for unit, things in read.items():
            for thing in things:
                for writer, may_be_unchanged in written.get(thing, ()):
                    if writer == unit or states[writer][0] == KEPT:
                        continue
                    certain = states[writer][0] == BUILDS and not may_be_unchanged
                    state = BUILDS if certain else MAY_BUILD
                    if _RANK[state] > _RANK[states[unit][0]]:
                        states[unit] = (state, f"it reads {thing}, which {writer} "
                                               + ("builds again" if certain else "may leave changed"))
                        moved = True
    return states


# ---------------------------------------------------------------------------
# The estimate
# ---------------------------------------------------------------------------

def step_seconds(history_rows, label):
    """({step: latest built seconds}, {step: latest kept seconds}) over the runs of the driver of `label`."""
    built, kept = {}, {}
    prefix = driver_of(label) + ":"
    for run_label, runs in run_progress.runs_by_label(history_rows).items():
        if not run_label.startswith(prefix):
            continue
        for run in runs:
            for step, seconds in run["steps"].items():
                is_kept = step.endswith(run_progress.KEPT_SUFFIX)
                name = step[:-len(run_progress.KEPT_SUFFIX)] if is_kept else step
                latest = kept if is_kept else built
                if name not in latest or run["started"] >= latest[name][0]:
                    latest[name] = (run["started"], seconds)
    return ({step: seconds for step, (_, seconds) in built.items()},
            {step: seconds for step, (_, seconds) in kept.items()})


def estimate(steps, step_units, states, built_seconds, kept_seconds):
    """The estimate for `steps`, the timed steps this run is expected to make.

    Returns {"low", "high": seconds; "builds", "may_build", "kept", "untimed": step names;
    "seconds": {step: its high-end seconds}; "reasons": {step: why it builds or may build};
    "map_runs": the runs the step map's entries for these steps came from}."""
    result = {"low": 0.0, "high": 0.0, "builds": [], "may_build": [], "kept": [], "untimed": [], "seconds": {},
              "reasons": {}, "map_runs": set()}
    for step in steps:
        entry = step_units.get(step)
        if entry is None or not entry.get("units"):
            result["untimed"].append(step)      # the builds it holds are not on record: nothing to forecast
            continue
        result["map_runs"].add(entry["run"])
        worst = max((states.get(unit, (BUILDS, "no earlier build is on record")) for unit in entry["units"]),
                    key=lambda found: _RANK[found[0]])
        low = built_seconds.get(step) if worst[0] == BUILDS else kept_seconds.get(step)
        high = kept_seconds.get(step) if worst[0] == KEPT else built_seconds.get(step)
        if low is None or high is None:
            result["untimed"].append(step)      # no time of the kind needed is on record
            continue
        result["low"] += low
        result["high"] += high
        result["seconds"][step] = high
        result[{BUILDS: "builds", MAY_BUILD: "may_build", KEPT: "kept"}[worst[0]]].append(step)
        if worst[0] != KEPT:
            result["reasons"][step] = worst[1]
    return result


def describe(found):
    """The estimate as the driver's opening line (without the driver's own prefix)."""
    def named(steps):
        more = "" if len(steps) <= STEPS_NAMED else f", and {len(steps) - STEPS_NAMED} more"
        return f"{', '.join(steps[:STEPS_NAMED])}{more}"
    timed = len(found["builds"]) + len(found["may_build"]) + len(found["kept"])
    if timed == 0:
        return (f"no estimate from what this run will build: none of its {len(found['untimed'])} step(s) has both "
                "a record of the builds it holds and a time on record")
    low, high = run_progress.format_duration(found["low"]), run_progress.format_duration(found["high"])
    span = f"about {high}" if low == high else f"between {low} and {high}"
    parts = [f"{len(found['builds'])} step(s) build" + (f" ({named(found['builds'])})" if found["builds"] else "")]
    if found["may_build"]:
        parts.append(f"{len(found['may_build'])} more build if what they read comes out changed ({named(found['may_build'])})")
    parts.append(f"{len(found['kept'])} are kept")
    line = f"estimated time of this run's builds: {span}: " + ", ".join(parts)
    if found["untimed"]:
        line += f"; {len(found['untimed'])} with no time on record are left out ({named(found['untimed'])})"
    runs = sorted(found["map_runs"])
    if runs:
        line += ("; the builds each step holds are as of the run of " + runs[0] if len(runs) == 1
                 else f"; the builds each step holds are as of the runs of {runs[0]} to {runs[-1]}")
    return line


def for_steps(reuse, label, steps, functions=(), history_rows=None, step_units=None, modules=None, tables=True):
    """The estimate for the timed `steps` of a run labelled `label`, on the run's own `reuse`
    (or, with `tables` False, on one made only to read the record). Returns estimate()'s result.
    The caller prints describe() of it."""
    step_units = read_step_units(label) if step_units is None else step_units
    units = {}
    for step in steps:
        units.update(step_units.get(step, {}).get("units", {}))
    states = state_of_units(reuse.before_the_run(), units, functions=functions, modules=modules, tables=tables)
    built, kept = step_seconds(run_progress.read_history() if history_rows is None else history_rows, label)
    return estimate(steps, step_units, states, built, kept)


# ---------------------------------------------------------------------------
# What a build driver calls: one line before its first build, one note as each step ends
# ---------------------------------------------------------------------------

def _without_kept(step):
    return step[:-len(run_progress.KEPT_SUFFIX)] if step.endswith(run_progress.KEPT_SUFFIX) else step


def expected_steps(history_rows, label, step_units, belongs=None):
    """The timed steps a run labelled `label` is expected to make: those of the latest earlier
    run of the same label (the same selection). With no such run, every step of the driver on
    the step map or in the run times for which `belongs(step)` holds."""
    earlier = run_progress.runs_by_label(history_rows).get(label, [])
    if earlier:
        return [_without_kept(step) for step in earlier[-1]["steps"]]
    built, kept = step_seconds(history_rows, label)
    return [step for step in dict.fromkeys(list(step_units) + list(built) + list(kept)) if belongs is None or belongs(step)]


def announce(reuse, progress, functions=(), belongs=None, prefix="", emit=print):
    """Print the estimate for the run of `progress` on its own `reuse`, and give `progress` the
    time each step is expected to take. Returns estimate()'s result, or None when the estimate
    failed: a failure is said in one line and never reaches the run."""
    try:
        history_rows = run_progress.read_history()
        step_units = read_step_units(progress.label)
        steps = expected_steps(history_rows, progress.label, step_units, belongs)
        found = for_steps(reuse, progress.label, steps, functions=functions, history_rows=history_rows, step_units=step_units)
        emit(prefix + describe(found))
        progress.use_forecast(found["seconds"])
        return found
    except Exception as error:  # noqa: BLE001  (an estimate must never stop a run)
        emit(f"{prefix}no estimate from what this run will build ({type(error).__name__}: {error})")
        return None


def note(progress, reuse, outcomes=None, emit=print):
    """Note, on the open step of `progress`, the builds decided in it: `outcomes` (entries of
    reuse.outcomes), or with None every build decided since the driver's last mark(). A failure
    is said in one line and never reaches the run."""
    try:
        progress.note_units(reuse.units_since_mark() if outcomes is None else reuse.code_files_of(outcomes))
    except Exception as error:  # noqa: BLE001  (the note only feeds the next run's estimate)
        emit(f"  the builds of this step were not noted for the next run's estimate ({type(error).__name__}: {error})")


# ---------------------------------------------------------------------------
# What a one-click driver calls: the total of its steps, the build drivers' among them
# ---------------------------------------------------------------------------

# The start of the label each build driver records its runs under (run_production_staging.py,
# run_production_analyses.py).
BUILD_DRIVER_LABELS = ("production_staging:", "production_analyses:")
# The catalog of the record of earlier builds (CATALOG of the two build drivers).
RECORD_CATALOG = "dev.fda_510k_rwd"
# A build driver's run starts within its one-click step; the two start times are kept to the second.
START_SLACK_SECONDS = 1.0


def _seconds_of(timestamp):
    return dt.datetime.fromisoformat(timestamp).timestamp()


def build_runs_within(history_rows, run):
    """{step of `run`: (label, the build driver's run)} for each step of the one-click `run`
    (an entry of runs_by_label) within which a build driver's run started."""
    build_runs = sorted(((_seconds_of(build_run["started"]), label, build_run)
                         for label, runs in run_progress.runs_by_label(history_rows).items()
                         if label.startswith(BUILD_DRIVER_LABELS) for build_run in runs), key=lambda found: found[0])
    found, start = {}, _seconds_of(run["started"])
    for step, seconds in run["steps"].items():
        inside = [entry for entry in build_runs if start - START_SLACK_SECONDS <= entry[0] < start + seconds]
        if inside:
            found[step] = (inside[0][1], inside[0][2])
            build_runs.remove(inside[0])
        start += seconds
    return found


def reader_of_the_record(spark, code_root, catalog=RECORD_CATALOG):
    """A Reuse made only to read the record before a one-click run: it is never given a build,
    and the build drivers make their own. No table's history is read through it."""
    return run_reuse.Reuse(spark, code_root, run_reuse.RecordTable(spark, f"{catalog}.{run_reuse.RECORD_TABLE_NAME}"),
                           None, "the estimate of a one-click run", enabled=run_reuse.REUSE_UNCHANGED,
                           force=run_reuse.FORCE_REBUILD, emit=lambda line: None)


def total_for(reuse, label, history_rows, step_units_of=read_step_units, modules=None):
    """The estimate of a one-click run's total: the latest earlier run of the same `label`, with
    each step that ran a build driver replaced by that driver's estimate for this run plus the
    step's time outside its timed builds. The other steps (the tests, the packaging) keep their
    earlier times. The code, the switches, and the readers of what is built again decide; no
    table's history is read. None when no earlier run of the label is recorded.

    Returns {"low", "high": seconds; "seconds": {step: its high-end seconds}; "of": the earlier
    run's start; "build_steps": {step: estimate()'s result}; "untimed": how many timed builds
    have no time on record}."""
    earlier = run_progress.runs_by_label(history_rows).get(label, [])
    if not earlier:
        return None
    latest = earlier[-1]
    within = build_runs_within(history_rows, latest)
    # The builds of every build step are placed together, so that an analysis which reads a table
    # the staging step builds again is counted as built too.
    maps = {step: step_units_of(build_label) or {} for step, (build_label, _) in within.items()}
    steps = {step: [_without_kept(name) for name in build_run["steps"]] for step, (_, build_run) in within.items()}
    units = {}
    for step in within:
        for name in steps[step]:
            units.update(maps[step].get(name, {}).get("units", {}))
    states = state_of_units(reuse.before_the_run(), units, modules=modules, tables=False) if units else {}
    result = {"low": 0.0, "high": 0.0, "seconds": {}, "of": latest["started"], "build_steps": {}, "untimed": 0}
    for step, seconds in latest["steps"].items():
        low = high = seconds
        if step in within:
            build_label, build_run = within[step]
            built, kept = step_seconds(history_rows, build_label)
            found = estimate(steps[step], maps[step], states, built, kept)
            if found["builds"] or found["may_build"] or found["kept"]:
                outside = max(0.0, seconds - build_run["total"])
                low, high = outside + found["low"], outside + found["high"]
                result["build_steps"][step] = found
                result["untimed"] += len(found["untimed"])
        result["low"] += low
        result["high"] += high
        result["seconds"][step] = high
    return result


def describe_total(found):
    """The estimate of a one-click run's total as one line (without the driver's own prefix)."""
    if not found["build_steps"]:
        return ("no estimate of the total from what this run will build: no step of the run of "
                f"{found['of']} has a record of the builds it holds")
    low, high = run_progress.format_duration(found["low"]), run_progress.format_duration(found["high"])
    span = f"about {high}" if low == high else f"between {low} and {high}"
    parts = []
    for step, of_step in found["build_steps"].items():
        text = f"{step}: {len(of_step['builds'])} of its timed builds run again"
        if of_step["may_build"]:
            text += f", {len(of_step['may_build'])} more may"
        parts.append(text + f", {len(of_step['kept'])} are kept")
    line = (f"estimated total from what this run will build, counting changes to the code only and not to the tables "
            f"the builds read: {span} ({'; '.join(parts)}; the other steps as in the run of {found['of']})")
    if found["untimed"]:
        line += f"; {found['untimed']} timed build(s) with no time on record are left out"
    return line


def announce_total(spark, code_root, progress, history_rows=None, prefix="", emit=print):
    """Print the estimate of a one-click run's total and give `progress` the time each of its
    steps is expected to take. Returns total_for()'s result, or None when there is no earlier
    run or the estimate failed: a failure is said in one line and never reaches the run."""
    try:
        history_rows = run_progress.read_history() if history_rows is None else history_rows
        if not run_progress.runs_by_label(history_rows).get(progress.label):
            return None
        found = total_for(reader_of_the_record(spark, code_root), progress.label, history_rows)
        emit(prefix + describe_total(found))
        if found["build_steps"]:
            progress.use_forecast(found["seconds"])
        return found
    except Exception as error:  # noqa: BLE001  (an estimate must never stop a run)
        emit(f"{prefix}no estimate of the total from what this run will build ({type(error).__name__}: {error})")
        return None
