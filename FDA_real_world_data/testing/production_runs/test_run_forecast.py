"""Local test of production_runs/run_forecast.py: the time a run's builds will take, from what the run will keep. No Spark.

Checked, on the invented projects and the stand-in Spark session of test_run_reuse.py:
  - the state of each build before a run: kept when nothing changed; builds when a constant its
    code names changed, when a table it read is at another version, when it has no record, when
    the switches force it or reuse is off; and a build that reads the table of one that builds,
    builds
  - a build that can never be kept builds, and the reader of its table may build (the table is
    compared by content); the reader of a file a build writes again may build
  - a build whose function is not loaded is compared by the hashes of its code files on the step
    map: kept when none changed, may build when one did or when the map holds no file for it
  - without the tables (the estimate a top-level driver makes), a table at another version is
    not looked at and no table's version is asked for
  - the forecast builds nothing: no function is called, no statement is sent, the record is not
    added to, and with reuse off the record is not read
  - the estimate: built time for the steps that build, kept time for the kept, both ends for
    the steps that may build; a step with no map entry, no built time, or no kept time is named
    and adds nothing
  - the times are each step's latest built and latest kept time over the runs of the driver
  - the step map: a run's steps replace their earlier entries and leave the other steps and the
    other drivers as they were; a file that cannot be read gives an empty map
  - RunProgress writes the step map when the run ends, and with a forecast it draws the time
    left from the forecast and not from the earlier run

Run locally:
  python testing/production_runs/test_run_forecast.py

Every table name, constant, and value is invented.
"""

import contextlib
import datetime
import io
import json
import os
import sys
import tempfile

_here = os.path.dirname(os.path.abspath(__file__))
_FDA_ROOT = os.path.normpath(os.path.join(_here, "..", ".."))
sys.path.insert(0, os.path.join(_FDA_ROOT, "production_runs"))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
sys.path.insert(0, _here)
from offline_test_helpers import run_tests, skip  # noqa: E402
import run_forecast  # noqa: E402
import run_progress  # noqa: E402
import run_reuse  # noqa: E402
import test_run_reuse as reuse_test  # noqa: E402  (its invented projects and stand-in session)

# The run times and the step map go to a temp folder, never to outputs/.
run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")

BUILDS, MAY_BUILD, KEPT = run_forecast.BUILDS, run_forecast.MAY_BUILD, run_forecast.KEPT
CHAIN_FUNCTIONS = ("first", "second", "report", "reader_of_the_report")


class CountingRecord(run_reuse.MemoryRecord):
    """A record that counts how often it is read."""

    reads = 0

    def read(self):
        self.reads += 1
        return super().read()


def _unit(project, module, function):
    return f"{module}{project.tag}.py:{function}()"


def _built_chain():
    """The chain of test_run_reuse.py after its first run: first -> second -> report -> reader."""
    project, spark, record = reuse_test._chain()
    reuse_test._run_chain(project, spark, record)
    return project, spark, record


def _states(project, spark, record, names=CHAIN_FUNCTIONS, module="chain", loaded=True, files=None, tables=True, **switches):
    """The states a forecast gives the builds of a project before its next run."""
    reuse = reuse_test.a_run(project, spark, record, **switches)
    units = {_unit(project, module, name): dict((files or {}).get(name, {})) for name in names}
    functions = [getattr(project.load(module), name) for name in names] if loaded else ()
    found = run_forecast.state_of_units(reuse.before_the_run(), units, functions=functions, modules={}, tables=tables)
    return {name: found[_unit(project, module, name)] for name in names}


def _code_files(project, names=CHAIN_FUNCTIONS, module="chain"):
    """{function: {file: hash}} as Reuse.units_since_mark() gives it after a run that decided them."""
    reuse = reuse_test.a_run(project, reuse_test.StandInSpark(), run_reuse.MemoryRecord())
    hashes = {}
    for name in names:
        parts = reuse._code_reader.parts_of(getattr(project.load(module), name), [[], {}])
        files = sorted({part.split(".py:")[0] + ".py" for part in parts if ".py:" in part})
        hashes[name] = {file: run_reuse.file_hash(os.path.join(project.root, file)) for file in files}
    return hashes


# ---------------------------------------------------------------------------
# The state of each build
# ---------------------------------------------------------------------------

def test_nothing_changed_and_every_build_is_kept():
    project, spark, record = _built_chain()
    states = _states(project, spark, record)
    assert [states[name][0] for name in CHAIN_FUNCTIONS] == [KEPT] * 4, states
    assert "its code and its 1 input(s) are unchanged" in states["first"][1]


def test_a_changed_constant_builds_what_names_it_and_the_readers_of_its_table():
    project, spark, record = _built_chain()
    project.write("chain_constants", reuse_test.CHAIN_CONSTANTS.replace("SECOND_LIMIT = 2", "SECOND_LIMIT = 3"))
    states = _states(project, spark, record)
    assert states["first"][0] == KEPT
    assert states["second"][0] == BUILDS and "SECOND_LIMIT" in states["second"][1], states["second"]
    # the report reads the second build's table, which is a new version once it is built again
    assert states["report"][0] == BUILDS and "it reads dev.invented.second, which" in states["report"][1], states["report"]
    # the reader reads the report's file, which is compared by its hash
    assert states["reader_of_the_report"][0] == MAY_BUILD and "outputs/report.csv" in states["reader_of_the_report"][1]
    # the run agrees: the second and the report are built, the reader is kept (the file came out the same)
    reuse, calls = reuse_test._run_chain(project, spark, record)
    assert calls == ["second", "report"], calls


def test_a_table_at_another_version_builds_its_reader_and_everything_below():
    project, spark, record = _built_chain()
    spark.wrote("dev.invented.source")
    states = _states(project, spark, record)
    assert states["first"][0] == BUILDS and "dev.invented.source is at version 2" in states["first"][1]
    assert [states[name][0] for name in ("second", "report", "reader_of_the_report")] == [BUILDS, BUILDS, MAY_BUILD]
    # without the tables the version is not looked at and not asked for
    asked = []
    reuse = reuse_test.a_run(project, spark, record)
    reuse._table_versions.version = lambda table: asked.append(table) or (1, None)
    units = {_unit(project, "chain", name): {} for name in CHAIN_FUNCTIONS}
    module = project.load("chain")
    found = run_forecast.state_of_units(reuse.before_the_run(), units, modules={}, tables=False,
                                        functions=[getattr(module, name) for name in CHAIN_FUNCTIONS])
    assert asked == [] and {state for state, _ in found.values()} == {KEPT}, (asked, found)


def test_no_record_the_switches_and_reuse_off():
    project, spark, record = reuse_test._chain()
    states = _states(project, spark, record)
    assert all(state == (BUILDS, "no earlier build is on record") for state in states.values()), states
    reuse_test._run_chain(project, spark, record)
    forced = _states(project, spark, record, force=True)
    assert all(state[0] == BUILDS and "FORCE_REBUILD" in state[1] for state in forced.values()), forced
    counting = CountingRecord(record.rows)
    off = _states(project, spark, counting, enabled=False)
    assert all(state == (BUILDS, "reuse is off (REUSE_UNCHANGED)") for state in off.values()), off
    assert counting.reads == 0                      # with reuse off nothing is read


def test_a_build_that_can_never_be_kept_and_the_reader_of_its_table():
    project = reuse_test.Project(never_kept=reuse_test.NEVER_KEPT)
    spark, record = reuse_test.StandInSpark(), run_reuse.MemoryRecord()
    spark.contents[reuse_test.DIAGNOSIS] = "the same rows"
    reuse_test._run_never_kept(project, spark, record)
    names = ("diagnosis", "cohort", "analysis")
    states = _states(project, spark, record, names=names, module="never_kept")
    assert states["diagnosis"][0] == BUILDS and "cannot be reused" in states["diagnosis"][1], states["diagnosis"]
    # its table is compared by content, so its reader may build; the analysis reads the reader's table
    assert states["cohort"][0] == MAY_BUILD and "may leave changed" in states["cohort"][1], states["cohort"]
    assert states["analysis"][0] == MAY_BUILD
    # and the estimate holds after a run that rebuilt the table with the same content
    reuse_test._run_never_kept(project, spark, record)
    again = _states(project, spark, record, names=names, module="never_kept")
    assert [again[name][0] for name in names] == [BUILDS, MAY_BUILD, MAY_BUILD], again


def test_a_build_that_is_not_loaded_is_compared_by_its_code_files():
    project, spark, record = _built_chain()
    files = _code_files(project)
    chain_file, constants_file = f"chain{project.tag}.py", f"chain_constants{project.tag}.py"
    # a build's files are the files of the code it names: the two that name a constant hold the constants file too
    assert set(files["first"]) == set(files["second"]) == {chain_file, constants_file}, files
    assert set(files["report"]) == set(files["reader_of_the_report"]) == {chain_file}, files
    states = _states(project, spark, record, loaded=False, files=files)
    assert [states[name][0] for name in CHAIN_FUNCTIONS] == [KEPT] * 4, states
    # a file of its code has changed: which part cannot be told without loading it
    project.write("chain_constants", reuse_test.CHAIN_CONSTANTS.replace("SECOND_LIMIT = 2", "SECOND_LIMIT = 3"))
    states = _states(project, spark, record, loaded=False, files=files)
    assert all(state[0] == MAY_BUILD for state in states.values()), states
    assert f"chain_constants{project.tag}.py" in states["first"][1]
    # no file on the map for it
    states = _states(project, spark, record, loaded=False, files={})
    assert all(state == (MAY_BUILD, "the files of its code are not on the step map") for state in states.values()), states


def test_the_forecast_builds_nothing():
    project, spark, record = _built_chain()
    project.write("chain_constants", reuse_test.CHAIN_CONSTANTS.replace("FIRST_LIMIT = 1", "FIRST_LIMIT = 5"))
    module = project.load("chain")
    del module.CALLS[:]
    rows, statements, versions = json.dumps(record.rows, sort_keys=True), len(spark.statements), dict(spark.versions)
    reuse = reuse_test.a_run(project, spark, record)
    states = _states(project, spark, record)
    assert states["first"][0] == BUILDS
    assert module.CALLS == [] and len(spark.statements) == statements and spark.versions == versions
    assert json.dumps(record.rows, sort_keys=True) == rows and reuse.outcomes == []


# ---------------------------------------------------------------------------
# The estimate
# ---------------------------------------------------------------------------

def _entry(*units):
    return {"units": {unit: {} for unit in units}, "run": "2026-01-02T00:00:00+00:00"}


def test_the_estimate_adds_the_time_of_what_runs():
    step_units = {"a | one": _entry("u1"), "a | two": _entry("u2", "u3"), "b | three": _entry("u4"), "b | four": _entry("u5"),
                  "b | five": _entry("u6"), "b | six": _entry("u7")}
    states = {"u1": (BUILDS, "changed since the earlier build: x"), "u2": (KEPT, ""), "u3": (MAY_BUILD, "it reads t"),
              "u4": (KEPT, ""), "u5": (KEPT, ""), "u6": (BUILDS, "no earlier build is on record")}
    built = {"a | one": 100.0, "a | two": 50.0, "b | three": 30.0, "b | four": 20.0, "b | six": 10.0}
    kept = {"a | one": 2.0, "a | two": 3.0, "b | three": 4.0}
    steps = ["a | one", "a | two", "b | three", "b | four", "b | five", "b | six", "c | new"]
    found = run_forecast.estimate(steps, step_units, states, built, kept)
    assert found["builds"] == ["a | one", "b | six"] and found["may_build"] == ["a | two"] and found["kept"] == ["b | three"]
    # b | four is kept with no kept time, b | five builds with no built time, c | new is not on the map;
    # b | six holds a build with no state at all (u7), which builds
    assert found["untimed"] == ["b | four", "b | five", "c | new"], found["untimed"]
    assert found["low"] == 100.0 + 3.0 + 4.0 + 10.0 and found["high"] == 100.0 + 50.0 + 4.0 + 10.0
    assert found["seconds"] == {"a | one": 100.0, "a | two": 50.0, "b | three": 4.0, "b | six": 10.0}
    assert found["reasons"]["a | two"] == "it reads t" and "b | three" not in found["reasons"]
    line = run_forecast.describe(found)
    assert "between 1m 57s and 2m 44s" in line or "between" in line, line
    assert "2 step(s) build (a | one, b | six)" in line and "1 more build if what they read comes out changed (a | two)" in line
    assert "1 are kept" in line and "3 with no time on record are left out (b | four, b | five, c | new)" in line
    assert "as of the run of 2026-01-02T00:00:00+00:00" in line
    # one figure when nothing may build, and a plain statement when nothing can be estimated
    certain = run_forecast.estimate(["a | one", "b | three"], step_units, states, built, kept)
    assert certain["low"] == certain["high"] == 104.0 and "about " in run_forecast.describe(certain)
    nothing = run_forecast.estimate(["c | new"], step_units, states, built, kept)
    assert run_forecast.describe(nothing).startswith("no estimate from what this run will build")


def test_the_times_are_each_steps_latest_built_and_latest_kept():
    kept = run_progress.KEPT_SUFFIX
    rows = [
        {"run_label": "production_staging:a,b", "run_started_utc": "2026-01-01", "step": "a | one", "seconds": 100.0, "passed": True},
        {"run_label": "production_staging:a,b", "run_started_utc": "2026-01-02", "step": "a | one" + kept, "seconds": 2.0, "passed": True},
        {"run_label": "production_staging:a", "run_started_utc": "2026-01-03", "step": "a | one", "seconds": 90.0, "passed": True},
        {"run_label": "production_staging:a", "run_started_utc": "2026-01-04", "step": "a | one" + kept, "seconds": 3.0, "passed": True},
        {"run_label": "production_analyses:x", "run_started_utc": "2026-01-05", "step": "a | one", "seconds": 7.0, "passed": True},
    ]
    built, kept_seconds = run_forecast.step_seconds(rows, "production_staging:a,b")
    assert built == {"a | one": 90.0} and kept_seconds == {"a | one": 3.0}, (built, kept_seconds)
    assert run_forecast.step_seconds(rows, "production_analyses:x") == ({"a | one": 7.0}, {})


def test_the_step_map_is_kept_per_driver_and_per_step():
    path = os.path.join(tempfile.mkdtemp(), "run_times", run_forecast.STEP_UNITS_FILE)
    assert run_forecast.read_step_units("production_staging:a", path) == {}
    assert run_forecast.write_step_units("production_staging:a,b", "run 1", {"a | one": {"u1": {"f.py": "h1"}},
                                                                             "b | two": {"u2": {}}}, path) == path
    run_forecast.write_step_units("production_analyses:x", "run 2", {"x on y": {"u9": {}}}, path)
    run_forecast.write_step_units("production_staging:a", "run 3", {"a | one": {"u1": {"f.py": "h2"}, "u3": {}}}, path)
    staging = run_forecast.read_step_units("production_staging:anything", path)
    assert staging == {"a | one": {"units": {"u1": {"f.py": "h2"}, "u3": {}}, "run": "run 3"},
                       "b | two": {"units": {"u2": {}}, "run": "run 1"}}, staging
    assert list(run_forecast.read_step_units("production_analyses:x", path)) == ["x on y"]
    with open(path, "w") as handle:
        handle.write("not json")
    assert run_forecast.read_step_units("production_staging:a", path) == {}
    assert run_forecast.step_units_path("/somewhere/run_times/run_times.csv") == "/somewhere/run_times/step_units.json"


def test_run_progress_writes_the_step_map_and_takes_the_time_left_from_the_forecast():
    history = os.path.join(tempfile.mkdtemp(), "run_times.csv")
    clock = iter(range(0, 10000, 10))
    lines = []
    first = run_progress.RunProgress("production_staging:a", clock=lambda: next(clock), history=history, emit=lines.append)
    first.step("a | one")
    first.note_units({"u1": {"f.py": "h1"}})
    first.step("a | two")
    first.note_units({"u2": {}})
    first.note_units({"u3": {}})
    first.mark_open_step_kept()
    first.step("a | three")                      # no build decided in it: not on the map
    first.finish(announce=False)
    written = run_forecast.read_step_units("production_staging:a", run_forecast.step_units_path(history))
    assert {step: sorted(entry["units"]) for step, entry in written.items()} == {"a | one": ["u1"], "a | two": ["u2", "u3"]}, written
    assert written["a | one"]["units"] == {"u1": {"f.py": "h1"}}
    # the earlier run's durations give 10s a step; the forecast says the first step takes 500s
    plain = run_progress.RunProgress("production_staging:a", clock=lambda: 0, history=history, emit=lines.append)
    forecast = run_progress.RunProgress("production_staging:a", clock=lambda: 0, history=history, emit=lines.append,
                                        forecast={"a | one": 500.0, "a | two": 1.0})
    assert plain._remaining_seconds() < 100 and forecast._remaining_seconds() == 501.0
    # a run that noted nothing writes no map
    other = os.path.join(tempfile.mkdtemp(), "run_times.csv")
    quiet = run_progress.RunProgress("production_staging:a", clock=lambda: 0, history=other, emit=lines.append)
    quiet.step("a | one")
    quiet.finish(announce=False)
    assert not os.path.exists(run_forecast.step_units_path(other))


def test_units_since_mark_gives_each_build_its_code_files():
    project, spark, record = reuse_test._chain()
    module = project.load("chain")
    reuse = reuse_test.a_run(project, spark, record)
    reuse.call(module.first, spark)
    reuse.mark()
    reuse.call(module.second, spark)
    reuse.call(module.report, spark)
    found = reuse.units_since_mark()
    assert list(found) == [_unit(project, "chain", "second"), _unit(project, "chain", "report")], list(found)
    chain_file, constants_file = f"chain{project.tag}.py", f"chain_constants{project.tag}.py"
    assert found[_unit(project, "chain", "second")] == {
        chain_file: run_reuse.file_hash(os.path.join(project.root, chain_file)),
        constants_file: run_reuse.file_hash(os.path.join(project.root, constants_file))}
    # the whole of it, through for_steps: the map the run left, then a changed constant
    step_units = {"s | first": {"units": {_unit(project, "chain", "first"): {}}, "run": "r"},
                  "s | second": {"units": found, "run": "r"}}
    history = [{"run_label": "production_staging:s", "run_started_utc": "1", "step": "s | first", "seconds": 60.0, "passed": True},
               {"run_label": "production_staging:s", "run_started_utc": "1", "step": "s | second", "seconds": 40.0, "passed": True},
               {"run_label": "production_staging:s", "run_started_utc": "2", "step": "s | first" + run_progress.KEPT_SUFFIX,
                "seconds": 1.0, "passed": True},
               {"run_label": "production_staging:s", "run_started_utc": "2", "step": "s | second" + run_progress.KEPT_SUFFIX,
                "seconds": 2.0, "passed": True}]
    functions = [module.first, module.second, module.report]
    estimate = run_forecast.for_steps(reuse_test.a_run(project, spark, record), "production_staging:s",
                                      ["s | first", "s | second"], functions=functions, history_rows=history,
                                      step_units=step_units, modules={})
    assert (estimate["low"], estimate["high"], estimate["kept"]) == (3.0, 3.0, ["s | first", "s | second"]), estimate
    project.write("chain_constants", reuse_test.CHAIN_CONSTANTS.replace("SECOND_LIMIT = 2", "SECOND_LIMIT = 3"))
    module = project.load("chain")
    estimate = run_forecast.for_steps(reuse_test.a_run(project, spark, record), "production_staging:s",
                                      ["s | first", "s | second"], functions=[module.first, module.second, module.report],
                                      history_rows=history, step_units=step_units, modules={})
    assert (estimate["low"], estimate["high"], estimate["builds"]) == (41.0, 41.0, ["s | second"]), estimate


# ---------------------------------------------------------------------------
# The total of a one-click run
# ---------------------------------------------------------------------------

def _row(label, started, step, seconds):
    return {"run_label": label, "run_started_utc": started, "step": step, "seconds": seconds, "passed": True}


def test_the_total_of_a_one_click_run_takes_its_build_steps_from_what_will_build():
    project, spark, record = _built_chain()
    files = _code_files(project)
    kept = run_progress.KEPT_SUFFIX
    top, staging, analyses = "run_everything:tests,production_staging,production_analyses", "production_staging:a", "production_analyses:x"
    history = [
        # an earlier staging run that kept both tables, and an earlier analysis run that kept the analysis
        _row(staging, "2026-01-01T00:00:00+00:00", "a | one" + kept, 5.0), _row(staging, "2026-01-01T00:00:00+00:00", "a | two" + kept, 3.0),
        _row(analyses, "2026-01-01T01:00:00+00:00", "x on y" + kept, 2.0),
        # the latest one-click run: the tests, then the two build drivers, each started within its step
        _row(top, "2026-01-02T00:00:00+00:00", "tests", 100.0), _row(top, "2026-01-02T00:00:00+00:00", "production_staging", 1000.0),
        _row(top, "2026-01-02T00:00:00+00:00", "production_analyses", 500.0),
        _row(staging, "2026-01-02T00:01:45+00:00", "a | one", 600.0), _row(staging, "2026-01-02T00:01:45+00:00", "a | two", 300.0),
        _row(analyses, "2026-01-02T00:18:30+00:00", "x on y", 400.0),
    ]
    latest = run_progress.runs_by_label(history)[top][-1]
    within = run_forecast.build_runs_within(history, latest)
    assert {step: label for step, (label, _) in within.items()} == {"production_staging": staging, "production_analyses": analyses}
    maps = {staging: {"a | one": {"units": {_unit(project, "chain", "first"): files["first"]}, "run": "r"},
                      "a | two": {"units": {_unit(project, "chain", "second"): files["second"]}, "run": "r"}},
            analyses: {"x on y": {"units": {_unit(project, "chain", "report"): files["report"]}, "run": "r"}}}

    def total():
        asked = []
        reuse = reuse_test.a_run(project, spark, record)
        reuse._table_versions.version = lambda table: asked.append(table) or (1, None)
        found = run_forecast.total_for(reuse, top, history, step_units_of=maps.get, modules={})
        assert asked == []                         # no table's history is read for a total
        return found

    # nothing changed: the tests as before, and each build step its time outside its builds plus the kept times
    found = total()
    assert found["low"] == found["high"] == 100.0 + (100.0 + 5.0 + 3.0) + (100.0 + 2.0), found
    assert found["seconds"] == {"tests": 100.0, "production_staging": 108.0, "production_analyses": 102.0}
    line = run_forecast.describe_total(found)
    assert "about 5m10s" in line and "production_staging: 0 of its timed builds run again, 2 are kept" in line, line
    assert "the other steps as in the run of 2026-01-02T00:00:00+00:00" in line
    # a file of the two tables' code changed: both may build, and so may the analysis that reads the second
    project.write("chain_constants", reuse_test.CHAIN_CONSTANTS.replace("SECOND_LIMIT = 2", "SECOND_LIMIT = 3"))
    found = total()
    assert (found["low"], found["high"]) == (310.0, 100.0 + 1000.0 + 500.0), found
    assert "between 5m10s and 26m40s" in run_forecast.describe_total(found)
    assert "production_staging: 0 of its timed builds run again, 2 more may, 0 are kept" in run_forecast.describe_total(found)
    # a label with no earlier run has no total, and a run whose build steps are not on the map says so
    assert run_forecast.total_for(reuse_test.a_run(project, spark, record), "run_everything:tests", history) is None
    bare = run_forecast.total_for(reuse_test.a_run(project, spark, record), top, history, step_units_of=lambda label: {}, modules={})
    assert bare["low"] == bare["high"] == 1600.0 and run_forecast.describe_total(bare).startswith("no estimate of the total")
    # the call a one-click driver makes: nothing is read and nothing is said for a label with no earlier run;
    # with no step map the record is not read; and a session that cannot be read gives one line, never an error
    lines = []
    first = run_progress.RunProgress("run_everything:tests", clock=lambda: 0, emit=lines.append)
    assert run_forecast.announce_total(None, project.root, first, history_rows=history, emit=lines.append) is None and lines == []
    progress = run_progress.RunProgress(top, clock=lambda: 0, emit=lines.append)
    found = run_forecast.announce_total(None, project.root, progress, history_rows=history, prefix="[x] ", emit=lines.append)
    assert found["build_steps"] == {} and lines == ["[x] " + run_forecast.describe_total(bare)], lines
    for label, of_label in maps.items():
        run_forecast.write_step_units(label, "r", {step: entry["units"] for step, entry in of_label.items()})
    del lines[:]
    assert run_forecast.announce_total(None, project.root, progress, history_rows=history, prefix="[x] ", emit=lines.append) is None
    assert len(lines) == 1 and lines[0].startswith("[x] no estimate of the total from what this run will build ("), lines


# ---------------------------------------------------------------------------
# The two build drivers, each on a stand-in session
# ---------------------------------------------------------------------------

class _ClockOfRuns:
    """Stands in for the datetime module of run_progress.py so that each run of a test starts a
    minute after the one before: the stand-in session answers at once, and two runs that start
    within one second are recorded as one run."""

    timezone = datetime.timezone

    def __init__(self):
        self.datetime = self
        self._now = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)

    def now(self, zone=None):
        self._now += datetime.timedelta(minutes=1)
        return self._now


@contextlib.contextmanager
def _runs_a_minute_apart_recorded_in_a_temp_folder():
    history, clock = run_progress.HISTORY_PATH, run_progress.dt
    run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")
    run_progress.dt = _ClockOfRuns()
    try:
        yield
    finally:
        run_progress.HISTORY_PATH, run_progress.dt = history, clock


def _estimate_line(output, prefix):
    lines = [line for line in output.splitlines() if line.startswith(prefix + "estimated time of this run's builds")]
    assert len(lines) == 1, [line for line in output.splitlines() if "estimate" in line]
    return lines[0]


def test_the_staging_driver_says_what_it_will_build_and_then_builds_it():
    if reuse_test.ON_DATABRICKS:
        skip("the whole staging driver on a stand-in session is a local check")
    import run_production_staging as driver
    held = None
    with _runs_a_minute_apart_recorded_in_a_temp_folder():
        spark, record, stops = reuse_test.StandInSpark(), run_reuse.MemoryRecord(), {}
        steps = [name for name, _ in driver.STEPS if name != driver.EXTRACT_STEP]
        label = driver.RUN_LABEL_PREFIX + ",".join(steps)

        def a_reuse(number):
            reuse = reuse_test.ToleratesTheStandIn(
                spark, _FDA_ROOT, record, lambda session, table: (session.versions.setdefault(table, 1), None),
                f"stand-in run {number}", emit=lambda line: None)
            reuse.stops = stops
            return reuse

        outputs = []
        for number in (1, 2, 3):
            if number == 3:
                # the estimate, made as the driver makes it, before the third run
                rows = run_progress.read_history()
                step_units = run_forecast.read_step_units(label)
                expected = run_forecast.expected_steps(rows, label, step_units)
                held = run_forecast.for_steps(a_reuse("of the estimate"), label, expected, functions=driver.staging_builds(),
                                              history_rows=rows, step_units=step_units)
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                driver.run(spark, steps=steps, boxes=driver.ALL_TOKEN, coverages=driver.ALL_TOKEN, reuse=a_reuse(number))
            outputs.append(output.getvalue())
        # the first run has no step map; it leaves one, with the files of each build's code
        assert "no estimate from what this run will build" in outputs[0]
        step_units = run_forecast.read_step_units(label)
        assert len(step_units) >= 40 and all(entry["units"] for entry in step_units.values()), len(step_units)
        assert all(files and all(file.endswith(".py") for file in files)
                   for entry in step_units.values() for files in entry["units"].values())
        # the third run prints the estimate, and what it then kept and built is what the estimate said
        line = _estimate_line(outputs[2], "[production staging] ")
        assert f"{len(held['builds'])} step(s) build" in line and f"{len(held['kept'])} are kept" in line, line
        third_started = max(row["run_started_utc"] for row in run_progress.read_history())
        third = [row["step"] for row in run_progress.read_history() if row["run_started_utc"] == third_started]
        kept_steps = {step[:-len(run_progress.KEPT_SUFFIX)] for step in third if step.endswith(run_progress.KEPT_SUFFIX)}
        built_steps = {step for step in third if not step.endswith(run_progress.KEPT_SUFFIX)}
        assert len(kept_steps) >= 40 and held["may_build"] == [], (len(kept_steps), held["may_build"])
        assert set(held["kept"]) == kept_steps - set(held["untimed"]), sorted(set(held["kept"]) ^ kept_steps)[:5]
        assert set(held["builds"]) == built_steps - set(held["untimed"]), sorted(set(held["builds"]) ^ built_steps)[:5]


def test_the_analyses_driver_says_what_it_will_build_and_then_builds_it():
    import run_production_analyses as driver
    with _runs_a_minute_apart_recorded_in_a_temp_folder():
        project = reuse_test.Project(analysis=reuse_test.ANALYSIS)
        module = project.load("analysis")
        spark = reuse_test.StandInSpark(tables=["dev.invented.cohort", "dev.invented.cohort_box070"])
        record = run_reuse.MemoryRecord()
        manifest_path = os.path.join(tempfile.mkdtemp(), "outputs", "run_manifest.json")

        def run_the_driver():
            del module.RUNS[:]
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                driver.run(spark, boxes=["", "_box070"], coverages=[""], analyses=["8-1", "8-7"], load=lambda filename: module,
                           manifest_path=manifest_path, is_staged=lambda session, suffix: True,
                           reuse=reuse_test.a_run(project, spark, record))
            return output.getvalue(), list(module.RUNS)

        output, ran = run_the_driver()
        assert ran == ["", "_box070", ""] and "no estimate from what this run will build" in output
        output, ran = run_the_driver()
        # every analysis is kept, and none has been kept before, so none has a kept time yet: said, not added as zero
        assert ran == [] and "none of its 3 step(s) has both a record of the builds it holds and a time on record" in output
        output, ran = run_the_driver()
        assert ran == [] and "about " in _estimate_line(output, "[production analyses] ")
        assert "0 step(s) build, 3 are kept" in _estimate_line(output, "[production analyses] ")
        # a table one analysis reads is at another version: that one builds, and the run then builds that one
        spark.wrote("dev.invented.cohort_box070")
        output, ran = run_the_driver()
        line = _estimate_line(output, "[production analyses] ")
        assert "1 step(s) build ([production analyses] 8-1 on window build _box070), 2 are kept" in line, line
        assert ran == ["_box070"], ran


if __name__ == "__main__":
    try:
        run_tests([
            test_nothing_changed_and_every_build_is_kept,
            test_a_changed_constant_builds_what_names_it_and_the_readers_of_its_table,
            test_a_table_at_another_version_builds_its_reader_and_everything_below,
            test_no_record_the_switches_and_reuse_off,
            test_a_build_that_can_never_be_kept_and_the_reader_of_its_table,
            test_a_build_that_is_not_loaded_is_compared_by_its_code_files,
            test_the_forecast_builds_nothing,
            test_the_estimate_adds_the_time_of_what_runs,
            test_the_times_are_each_steps_latest_built_and_latest_kept,
            test_the_step_map_is_kept_per_driver_and_per_step,
            test_run_progress_writes_the_step_map_and_takes_the_time_left_from_the_forecast,
            test_units_since_mark_gives_each_build_its_code_files,
            test_the_total_of_a_one_click_run_takes_its_build_steps_from_what_will_build,
            test_the_staging_driver_says_what_it_will_build_and_then_builds_it,
            test_the_analyses_driver_says_what_it_will_build_and_then_builds_it,
        ], "test_run_forecast")
    finally:
        # the invented projects of test_run_reuse.py, and what that file set for its own length
        reuse_test._forget_the_invented_projects()
