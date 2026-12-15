"""
Local test of production_runs/run_insulin.py. Stub steps, no Spark.

Checked:
  - the five steps run in their order whatever order they are named in
  - a failing test stops the run before the production steps, which are recorded as not run
  - an unknown step is refused, and every step has its file and its runner
  - the tests step selects the insulin tests and the tests of the files the pipeline goes
    through, and each selection names at least one test file
  - the staging step runs the insulin step only, and the analyses step the insulin class
    analysis with its own manifest
  - the package takes the insulin result folder from where it changed last, tables and figures,
    leaves out a CSV with an identifier column and names it, takes no other analysis's results,
    holds the run records, and wipes its folder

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
import run_insulin  # noqa: E402
import run_progress  # noqa: E402

run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")
RESULT = run_insulin.RESULT_FOLDER


def stub_runners(calls, tests_pass=True):
    def runner(name):
        def step(spark):
            calls.append(name)
            return tests_pass if name == run_insulin.TESTS_STEP else True
        return step
    return {name: runner(name) for name in run_insulin.STEP_NAMES}


def test_the_steps_run_in_their_order():
    calls = []
    records = run_insulin.run(None, steps=["package", "analyses", "test_catalog", "tests", "staging"],
                              runners=stub_runners(calls))
    assert calls == ["test_catalog", "tests", "staging", "analyses", "package"], calls
    assert [record["passed"] for record in records] == [True] * 5, records


def test_a_failing_test_stops_the_run_before_the_production_steps():
    calls = []
    records = run_insulin.run(None, runners=stub_runners(calls, tests_pass=False))
    assert calls == ["test_catalog", "tests"], calls
    assert [record["passed"] for record in records] == [True, False, None, None, None], records


def test_an_unknown_step_is_refused():
    raises(ValueError, "unknown step", lambda: run_insulin.run(None, steps=["insulin"], runners=stub_runners([])))


def test_every_step_has_its_file_and_its_runner():
    assert set(run_insulin.STEP_RUNNERS) == set(run_insulin.STEP_NAMES)
    for _, relative_path in run_insulin.STEP_FILES:
        assert os.path.isfile(os.path.join(run_insulin._FDA_ROOT, relative_path)), relative_path


def test_the_tests_step_selects_the_insulin_tests():
    seen = []
    original = run_everything.run_test_suite
    run_everything.run_test_suite = lambda only=(), exclude=(): seen.append((list(only), list(exclude))) or True
    try:
        run_insulin.run_tests(None)
    finally:
        run_everything.run_test_suite = original
    assert seen == [(run_insulin.INSULIN_TESTS, [])], seen
    testing = os.path.join(run_insulin._FDA_ROOT, "testing")
    files = [os.path.relpath(os.path.join(root, name), testing)
             for root, _, names in os.walk(testing) for name in names if name.startswith("test_") and name.endswith(".py")]
    for selection in run_insulin.INSULIN_TESTS:
        assert any(selection in path for path in files), f"no test file matches {selection!r}"
    for needed in ("test_insulin_staging_tables", "test_analysis_rfai_insulin_class_outcomes_units",
                   "test_analysis_rfai_insulin.py", "test_run_insulin"):
        assert any(needed in path for path in files if any(s in path for s in run_insulin.INSULIN_TESTS)), needed


def test_the_staging_and_analyses_steps_run_the_insulin_parts_only():
    seen = []
    original = run_everything.load_step_module

    class Driver:
        RFAI_ANALYSES = [("rfai-insulin", "a.py")]

        @staticmethod
        def run(spark, **arguments):
            seen.append(arguments)

    run_everything.load_step_module = lambda path: Driver
    try:
        run_insulin.run_staging(None)
        run_insulin.run_analyses(None)
    finally:
        run_everything.load_step_module = original
    assert seen == [{"steps": [run_insulin.STAGING_STEP]},
                    {"analyses": ["rfai-insulin"], "manifest_path": run_insulin.INSULIN_MANIFEST_PATH}], seen
    # the names are the real drivers'
    staging = original(os.path.join("production_runs", "run_production_staging.py"))
    assert run_insulin.STAGING_STEP in [name for name, _ in staging.STEPS], staging.STEPS
    analyses = original(os.path.join("production_runs", "run_production_analyses.py"))
    assert run_insulin.insulin_analysis_names(analyses) == ["rfai-insulin"], analyses.RFAI_ANALYSES
    assert run_insulin.INSULIN_MANIFEST_PATH != analyses.MANIFEST_PATH
    # the package's folder is the analysis's own output folder
    module = analyses.load_analysis(dict(analyses.RFAI_ANALYSES)["rfai-insulin"])
    assert os.path.basename(module.OUTPUT_DIR) == RESULT, module.OUTPUT_DIR


def _write(path, text, when=None):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as handle:
        handle.write(text)
    if when is not None:
        os.utime(path, (when, when))


def test_the_package_takes_the_newest_insulin_results_and_leaves_out_identifiers():
    root = tempfile.mkdtemp()
    production = os.path.join(root, "production_runs", "outputs")
    local = os.path.join(root, "analysis", "outputs")
    now = time.time()
    # the analysis in both places: the production copy changed last and is taken
    _write(os.path.join(production, RESULT, "table_8_2d_non_inferiority.csv"), "insulin_group,n\nnew,1\n", now)
    _write(os.path.join(production, RESULT, "figure_8_2a_time_in_ranges.png"), "picture", now)
    _write(os.path.join(production, RESULT, "per_user.csv"), "_userId,tir\nx,1\n", now)
    _write(os.path.join(local, RESULT, "table_8_2d_non_inferiority.csv"), "insulin_group,n\nold,1\n", now - 3600)
    # results of other analyses are not this package's
    _write(os.path.join(production, "analysis_8_1", "table_8_1a_parametric.csv"), "Endpoint,N\nTIR,1\n", now)
    _write(os.path.join(production, "exercise", "analysis_8_1", "table.csv"), "a,b\n1,2\n", now)
    _write(os.path.join(root, "production_runs", run_insulin.INSULIN_MANIFEST_PATH), "{}", now)
    package_folder = os.path.join(root, "outputs", "insulin_package")
    _write(os.path.join(package_folder, "stale.zip"), "old package")

    result = run_insulin.package_insulin_results(fda_root=root, package_folder=package_folder)
    assert sorted(result["taken"]) == [os.path.join(RESULT, "figure_8_2a_time_in_ranges.png"),
                                       os.path.join(RESULT, "table_8_2d_non_inferiority.csv")], result["taken"]
    assert [path for path, _ in result["left_out"]] == [os.path.join(RESULT, "per_user.csv")]
    assert sorted(os.listdir(package_folder)) == sorted([run_insulin.INDEX_NAME, os.path.basename(result["zips"][0])])
    with zipfile.ZipFile(result["zips"][0]) as archive:
        names = archive.namelist()
        assert archive.read(f"results/{RESULT}/table_8_2d_non_inferiority.csv").decode() == "insulin_group,n\nnew,1\n"
        index = archive.read(run_insulin.INDEX_NAME).decode()
    assert "run_records/production_runs__outputs__insulin__run_manifest.json" in names, names
    assert not any("exercise" in name or "table_8_1a" in name for name in names), names
    assert "per_user.csv" in index and "production_runs/outputs" in index, index


def test_the_package_refuses_a_run_with_no_insulin_result():
    root = tempfile.mkdtemp()
    _write(os.path.join(root, "production_runs", "outputs", "analysis_8_1", "table.csv"), "a,b\n1,2\n")
    raises(FileNotFoundError, "no insulin class result", lambda: run_insulin.package_insulin_results(
        fda_root=root, package_folder=os.path.join(root, "outputs", "insulin_package")))


if __name__ == "__main__":
    run_tests([
        test_the_steps_run_in_their_order,
        test_a_failing_test_stops_the_run_before_the_production_steps,
        test_an_unknown_step_is_refused,
        test_every_step_has_its_file_and_its_runner,
        test_the_tests_step_selects_the_insulin_tests,
        test_the_staging_and_analyses_steps_run_the_insulin_parts_only,
        test_the_package_takes_the_newest_insulin_results_and_leaves_out_identifiers,
        test_the_package_refuses_a_run_with_no_insulin_result,
    ], "test_run_insulin")
