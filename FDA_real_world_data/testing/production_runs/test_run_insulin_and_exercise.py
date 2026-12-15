"""
Local test of production_runs/run_insulin_and_exercise.py. Stub steps, no Spark.

Checked:
  - the seven steps run in their order whatever order they are named in
  - a failing test stops the run before the production steps, which are recorded as not run
  - a step that raises is recorded as failed, the steps that need it are skipped, and the other
    pipeline carries on: a failing exercise staging leaves the insulin analysis and the package
    running, and a failing insulin staging skips every step that reads its tables
  - a step whose needed step is not selected runs (it reads the tables of the last run)
  - the package holds the pipelines whose analyses passed or did not run in this click, and the
    run ends with an error naming the failed steps
  - an unknown step is refused, and every step has its file and its runner
  - the tests step selects the tests of both pipelines once each, this file's included
  - the staging and analyses steps call the drivers as run_insulin.py and run_exercise.py do
  - the package takes both pipelines' result folders from where they changed last, leaves out a
    CSV with an identifier column, takes no other analysis's results, holds both manifests, names
    a pipeline with no result, wipes its folder, and refuses a run with no result at all

The run times go to a file in a temp folder (run_progress.HISTORY_PATH), never to outputs/.
"""

import os
import sys
import tempfile
import time
import zipfile

_here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..", "..", "production_runs")))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import raises, run_tests  # noqa: E402
import run_everything  # noqa: E402
import run_exercise  # noqa: E402
import run_insulin  # noqa: E402
import run_insulin_and_exercise as both  # noqa: E402
import run_progress  # noqa: E402

run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")
INSULIN = run_insulin.RESULT_FOLDER
ALL_STEPS = ["test_catalog", "tests", "insulin_staging", "exercise_staging", "insulin_analyses", "exercise_analyses",
             "package"]


def stub_runners(calls, tests_pass=True, raising=()):
    def runner(name):
        def step(spark, outcomes):
            calls.append((name, dict(outcomes)))
            if name in raising:
                raise RuntimeError(f"{name} broke")
            return tests_pass if name == both.TESTS_STEP else True
        return step
    return {name: runner(name) for name in both.STEP_NAMES}


def names(calls):
    return [name for name, _ in calls]


def passed(records):
    return {record["step"]: record["passed"] for record in records}


def test_the_steps_run_in_their_order():
    assert both.STEP_NAMES == ALL_STEPS, both.STEP_NAMES
    calls = []
    records = both.run(None, steps=list(reversed(ALL_STEPS)), runners=stub_runners(calls))
    assert names(calls) == ALL_STEPS, calls
    assert [record["passed"] for record in records] == [True] * 7, records
    # each step is handed the outcomes of the steps before it
    assert calls[-1][1] == {name: True for name in ALL_STEPS[:-1]}, calls[-1]


def test_a_failing_test_stops_the_run_before_the_production_steps():
    calls = []
    records = both.run(None, runners=stub_runners(calls, tests_pass=False))
    assert names(calls) == ["test_catalog", "tests"], calls
    assert [record["passed"] for record in records] == [True, False] + [None] * 5, records
    assert all(record["why"] == "a test failed" for record in records[2:]), records
    raises(RuntimeError, "failed: tests", lambda: both.raise_when_a_step_failed(records))


def test_the_stop_can_be_turned_off():
    calls = []
    records = both.run(None, stop_when_tests_fail=False, runners=stub_runners(calls, tests_pass=False))
    assert names(calls) == ALL_STEPS, calls
    assert [record["passed"] for record in records] == [True, False] + [True] * 5, records


def test_a_failing_exercise_staging_leaves_the_insulin_pipeline_running():
    calls = []
    records = both.run(None, runners=stub_runners(calls, raising=("exercise_staging",)))
    assert names(calls) == ["test_catalog", "tests", "insulin_staging", "exercise_staging", "insulin_analyses",
                            "package"], calls
    assert passed(records) == {"test_catalog": True, "tests": True, "insulin_staging": True, "exercise_staging": False,
                               "insulin_analyses": True, "exercise_analyses": None, "package": True}, records
    assert both.pipelines_to_package(calls[-1][1]) == ["insulin"], calls[-1]
    raises(RuntimeError, "failed: exercise_staging", lambda: both.raise_when_a_step_failed(records))


def test_a_failing_insulin_staging_skips_every_step_that_reads_its_tables():
    calls = []
    records = both.run(None, runners=stub_runners(calls, raising=("insulin_staging",)))
    assert names(calls) == ["test_catalog", "tests", "insulin_staging", "package"], calls
    assert passed(records) == {"test_catalog": True, "tests": True, "insulin_staging": False, "exercise_staging": None,
                               "insulin_analyses": None, "exercise_analyses": None, "package": True}, records
    assert both.pipelines_to_package(calls[-1][1]) == [], calls[-1]


def test_a_failing_insulin_analysis_leaves_the_exercise_pipeline_running():
    calls = []
    records = both.run(None, runners=stub_runners(calls, raising=("insulin_analyses",)))
    assert names(calls) == ALL_STEPS, calls
    assert passed(records)["insulin_analyses"] is False and passed(records)["exercise_analyses"] is True, records
    assert both.pipelines_to_package(calls[-1][1]) == ["exercise"], calls[-1]


def test_a_step_whose_needed_step_is_not_selected_runs():
    calls = []
    records = both.run(None, steps=["exercise_analyses", "insulin_analyses", "package"], runners=stub_runners(calls))
    assert names(calls) == ["insulin_analyses", "exercise_analyses", "package"], calls
    assert [record["passed"] for record in records] == [True] * 3, records
    # a package on its own takes the last results of both
    assert both.pipelines_to_package({}) == ["insulin", "exercise"]
    both.raise_when_a_step_failed(records)


def test_nothing_to_package_is_a_failed_package_step():
    assert both.run_package(None, {"insulin_analyses": False, "exercise_analyses": None}) is False


def test_an_unknown_step_is_refused():
    raises(ValueError, "unknown step", lambda: both.run(None, steps=["staging"], runners=stub_runners([])))


def test_every_step_has_its_file_and_its_runner():
    assert set(both.STEP_RUNNERS) == set(both.STEP_NAMES)
    for _, relative_path in both.STEP_FILES:
        assert os.path.isfile(os.path.join(both._FDA_ROOT, relative_path)), relative_path
    assert set(both.NEEDS) <= set(both.PRODUCTION_STEPS), both.NEEDS
    for step, needed in both.NEEDS.items():
        for need in needed:
            assert both.STEP_NAMES.index(need) < both.STEP_NAMES.index(step), (need, step)
    assert [analyses_step for _, analyses_step, _, _ in both.PIPELINES] == ["insulin_analyses", "exercise_analyses"]


def test_the_tests_step_selects_the_tests_of_both_pipelines():
    seen = []
    original = run_everything.run_test_suite
    run_everything.run_test_suite = lambda only=(), exclude=(): seen.append((list(only), list(exclude))) or True
    try:
        both.run_tests(None, {})
    finally:
        run_everything.run_test_suite = original
    assert seen == [(both.TESTS, [])], seen
    assert len(both.TESTS) == len(set(both.TESTS)), both.TESTS
    assert set(both.TESTS) == set(run_insulin.INSULIN_TESTS) | set(run_exercise.EXERCISE_TESTS), both.TESTS
    testing = os.path.join(both._FDA_ROOT, "testing")
    files = [os.path.relpath(os.path.join(root, name), testing)
             for root, _, names_ in os.walk(testing) for name in names_ if name.startswith("test_") and name.endswith(".py")]
    selected = [path for path in files if any(selection in path for selection in both.TESTS)]
    for needed in ("test_run_insulin_and_exercise", "test_run_insulin.py", "test_run_exercise.py",
                   "test_exercise_staging_tables", "test_analysis_exercise_end_to_end", "test_insulin_archetypes_offline"):
        assert any(needed in path for path in selected), needed


def test_the_staging_and_analyses_steps_call_the_drivers_as_the_single_runs_do():
    seen = []
    original = run_everything.load_step_module

    class Driver:
        RFAI_ANALYSES = [("rfai-insulin", "a.py")]
        EXERCISE_ANALYSES = [("exercise-8-1", "b.py"), ("exercise-8-2", "c.py"), ("exercise-8-3", "d.py")]

        @staticmethod
        def run(spark, **arguments):
            seen.append(arguments)

    run_everything.load_step_module = lambda path: Driver
    try:
        for step in ("insulin_staging", "exercise_staging", "insulin_analyses", "exercise_analyses"):
            assert both.STEP_RUNNERS[step](None, {}) is True, step
    finally:
        run_everything.load_step_module = original
    assert seen == [{"steps": ["insulin"]}, {"steps": ["exercise"]},
                    {"analyses": ["rfai-insulin"], "manifest_path": run_insulin.INSULIN_MANIFEST_PATH},
                    {"analyses": ["exercise-8-1", "exercise-8-2", "exercise-8-3"],
                     "manifest_path": run_exercise.EXERCISE_MANIFEST_PATH}], seen
    # the insulin step comes before the exercise step in the staging driver too
    staging = [name for name, _ in original(both.STAGING_FILE).STEPS]
    assert staging.index("insulin") < staging.index("exercise"), staging
    packager = original(os.path.join("production_runs", "package_run_outputs.py"))
    assert both.EXERCISE_RESULT_FOLDER == packager.EXERCISE_FOLDER
    assert both.EXERCISE_RESULT_FOLDER in packager.NESTED_RESULT_FOLDERS


def _write(path, text, when=None):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as handle:
        handle.write(text)
    if when is not None:
        os.utime(path, (when, when))


def _invented_results(root, now):
    production = os.path.join(root, "production_runs", "outputs")
    local = os.path.join(root, "analysis", "outputs")
    # the insulin table in both places: the production copy changed last and is taken
    _write(os.path.join(production, INSULIN, "table_a.csv"), "class,n\nnew,1\n", now)
    _write(os.path.join(local, INSULIN, "table_a.csv"), "class,n\nold,1\n", now - 3600)
    _write(os.path.join(production, INSULIN, "figure_a.png"), "picture", now)
    _write(os.path.join(production, "exercise", "analysis_8_1", "table_8_1b.csv"), "group,n\nnew,1\n", now)
    _write(os.path.join(production, "exercise", "analysis_8_3", "per_user.csv"), "_userId,tir\nx,1\n", now)
    # results of other analyses are not this package's
    _write(os.path.join(production, "analysis_8_1", "table_8_1a_parametric.csv"), "Endpoint,N\nTIR,1\n", now)
    _write(os.path.join(production, "nma", "analysis_8_1", "table.csv"), "a,b\n1,2\n", now)
    _write(os.path.join(root, "production_runs", run_insulin.INSULIN_MANIFEST_PATH), "{}", now)
    _write(os.path.join(root, "production_runs", run_exercise.EXERCISE_MANIFEST_PATH), "{}", now)


def test_the_package_takes_the_newest_results_of_both_pipelines():
    root = tempfile.mkdtemp()
    _invented_results(root, time.time())
    package_folder = os.path.join(root, "outputs", "insulin_and_exercise_package")
    _write(os.path.join(package_folder, "stale.zip"), "old package")

    result = both.package_results(["insulin", "exercise"], fda_root=root, package_folder=package_folder)
    assert sorted(result["taken"]) == sorted([os.path.join(INSULIN, "table_a.csv"), os.path.join(INSULIN, "figure_a.png"),
                                              os.path.join("exercise", "analysis_8_1", "table_8_1b.csv")]), result["taken"]
    assert [path for path, _ in result["left_out"]] == [os.path.join("exercise", "analysis_8_3", "per_user.csv")]
    assert result["missing"] == [], result["missing"]
    assert sorted(os.listdir(package_folder)) == sorted([both.INDEX_NAME, os.path.basename(result["zips"][0])])
    with zipfile.ZipFile(result["zips"][0]) as archive:
        names_ = archive.namelist()
        assert archive.read(f"results/{INSULIN}/table_a.csv").decode() == "class,n\nnew,1\n"
        index = archive.read(both.INDEX_NAME).decode()
    assert "run_records/production_runs__outputs__insulin__run_manifest.json" in names_, names_
    assert "run_records/production_runs__outputs__exercise__run_manifest.json" in names_, names_
    assert not any("nma" in name or "table_8_1a" in name for name in names_), names_
    assert f"| `{INSULIN}` | 2 |" in index and "| `exercise/analysis_8_1` | 1 |" in index, index
    assert "per_user.csv" in index and "production_runs/outputs" in index, index


def test_the_package_leaves_out_a_pipeline_whose_analyses_failed_and_names_one_with_no_result():
    root = tempfile.mkdtemp()
    _invented_results(root, time.time())
    package_folder = os.path.join(root, "outputs", "insulin_and_exercise_package")
    # the exercise analyses failed in this run: its older results stay out, and so does its manifest
    result = both.package_results(["insulin"], fda_root=root, package_folder=package_folder)
    assert all(path.startswith(INSULIN) for path in result["taken"]), result["taken"]
    assert [name for name, _ in result["missing"]] == ["exercise"], result["missing"]
    with zipfile.ZipFile(result["zips"][0]) as archive:
        names_ = archive.namelist()
        index = archive.read(both.INDEX_NAME).decode()
    assert not any("exercise" in name for name in names_), names_
    assert "- exercise: its analyses step failed or was skipped in this run" in index, index

    # a pipeline asked for with no result anywhere is named, and the other is still packaged
    only_exercise = tempfile.mkdtemp()
    _write(os.path.join(only_exercise, "production_runs", "outputs", "exercise", "analysis_8_2", "table.csv"), "a,b\n1,2\n")
    result = both.package_results(["insulin", "exercise"], fda_root=only_exercise,
                                  package_folder=os.path.join(only_exercise, "outputs", "package"))
    assert result["taken"] == [os.path.join("exercise", "analysis_8_2", "table.csv")], result["taken"]
    assert [name for name, _ in result["missing"]] == ["insulin"], result["missing"]


def test_the_package_refuses_a_run_with_no_result_at_all():
    root = tempfile.mkdtemp()
    _write(os.path.join(root, "production_runs", "outputs", "analysis_8_1", "table.csv"), "a,b\n1,2\n")
    raises(FileNotFoundError, "no result to package", lambda: both.package_results(
        ["insulin", "exercise"], fda_root=root, package_folder=os.path.join(root, "outputs", "package")))


if __name__ == "__main__":
    run_tests([
        test_the_steps_run_in_their_order,
        test_a_failing_test_stops_the_run_before_the_production_steps,
        test_the_stop_can_be_turned_off,
        test_a_failing_exercise_staging_leaves_the_insulin_pipeline_running,
        test_a_failing_insulin_staging_skips_every_step_that_reads_its_tables,
        test_a_failing_insulin_analysis_leaves_the_exercise_pipeline_running,
        test_a_step_whose_needed_step_is_not_selected_runs,
        test_nothing_to_package_is_a_failed_package_step,
        test_an_unknown_step_is_refused,
        test_every_step_has_its_file_and_its_runner,
        test_the_tests_step_selects_the_tests_of_both_pipelines,
        test_the_staging_and_analyses_steps_call_the_drivers_as_the_single_runs_do,
        test_the_package_takes_the_newest_results_of_both_pipelines,
        test_the_package_leaves_out_a_pipeline_whose_analyses_failed_and_names_one_with_no_result,
        test_the_package_refuses_a_run_with_no_result_at_all,
    ], "test_run_insulin_and_exercise")
