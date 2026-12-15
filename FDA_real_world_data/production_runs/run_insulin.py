"""The insulin class pipeline (PLN-RFAI-0001) on one click: the test catalog, the insulin tests,
the insulin staging, the insulin class analysis, and one zip of its results to download.

Steps:
  1. test_catalog   testing/integration/run_pipeline.py: the synthetic fixture and every staging
                    chain on it, a forced rebuild (the insulin archetype users and the insulin
                    tables are in it).
  2. tests          testing/run_all_tests.py on INSULIN_TESTS: the insulin tests (the staging
                    tests, the Spark tests of the staged tables and of the analysis on the catalog
                    of step 1, the analysis unit tests) and the tests of the files this pipeline
                    goes through (the two drivers, the packager, this file).
  3. staging        production_runs/run_production_staging.py, the step `insulin` only. It reads
                    the tables of the earlier steps (the day table, the transition cohort and its
                    endpoints, the dose table) as the last full run built them.
  4. analyses       production_runs/run_production_analyses.py, the insulin class analysis only
                    (rfai-insulin), with its own manifest (INSULIN_MANIFEST_PATH), so the full
                    run's manifest is left as it is. The analysis checks its all-users block
                    against analysis 8-1's Table 8.1a of the last full run
                    (outputs/analysis_8_1/), and stops if the two disagree.
  5. package        the results of the analysis (outputs/analysis_rfai_insulin_class_outcomes,
                    the tables and the figures, wherever they changed last) and this run's
                    manifest, in one zip:
                    FDA_real_world_data/outputs/insulin_package/insulin_results_<time>.zip,
                    THE ONE FILE TO DOWNLOAD (in parts over 45 MB, package_run_outputs.write_zip_parts). A CSV file with a column that looks like an
                    identifier is left out and named, by the full package's rule
                    (package_run_outputs.py).

A failing test stops the run before the production steps (STOP_WHEN_TESTS_FAIL): the
production tables are not rewritten by code the tests do not pass. STEPS selects a subset,
in the order above; ["analyses", "package"] redraws the tables and figures on the tables
already staged.

Step 3 rewrites dosing_day_insulin_cohort, which the exercise staging reads: do not run this
while production_runs/run_exercise.py is running.

Before the first step the run forgets every project module the kernel has cached, as
run_everything.py does, so each step imports the code as synced. Timing (run_progress.py):
an estimate of the total from the latest earlier run with the same steps, each step announced
with the time elapsed and left, and the time of each step at the end.

Run on Databricks (the Run button).
"""

import datetime as dt
import os
import shutil
import sys
import tempfile

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _HERE = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/production_runs"
_FDA_ROOT = os.path.dirname(_HERE)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import run_everything  # noqa: E402
import run_forecast  # noqa: E402
import run_log  # noqa: E402
import run_progress  # noqa: E402

# The steps in run order: (name, file under FDA_real_world_data).
STEP_FILES = [
    ("test_catalog", os.path.join("testing", "integration", "run_pipeline.py")),
    ("tests", os.path.join("testing", "run_all_tests.py")),
    ("staging", os.path.join("production_runs", "run_production_staging.py")),
    ("analyses", os.path.join("production_runs", "run_production_analyses.py")),
    ("package", os.path.join("production_runs", "package_run_outputs.py")),
]
STEP_NAMES = [name for name, _ in STEP_FILES]
# The steps to run; None for every one.
STEPS = None
# Stop before the production steps when a test fails.
STOP_WHEN_TESTS_FAIL = True
TESTS_STEP = "tests"
# The tests of step 2, as the test runner selects them: a test whose path from testing/ holds
# one of these is run. "insulin" takes every insulin test, this file's included.
INSULIN_TESTS = [
    "insulin",
    os.path.join("production_runs", "test_run_production_staging"),
    os.path.join("production_runs", "test_run_production_analyses"),
    os.path.join("production_runs", "test_package_run_outputs"),
]
# The staging step of the insulin tables (run_production_staging.STEPS).
STAGING_STEP = "insulin"
# The result folder of the analysis, under each results folder of the packager.
RESULT_FOLDER = "analysis_rfai_insulin_class_outcomes"
# The manifest of the analysis of step 4, beside the results; relative to the folder the driver
# runs from, as the driver's own MANIFEST_PATH is.
INSULIN_MANIFEST_PATH = os.path.join("outputs", "insulin", "run_manifest.json")
# The run records the package takes, from FDA_real_world_data/, when they are there.
INSULIN_RECORD_FILES = [
    os.path.join("production_runs", INSULIN_MANIFEST_PATH),
    os.path.join("analysis", INSULIN_MANIFEST_PATH),
    os.path.join("outputs", "run_times", "run_times.csv"),
]
# The folder of the package, owned and wiped by step 5.
PACKAGE_FOLDER = os.path.join(_FDA_ROOT, "outputs", "insulin_package")
PACKAGE_NAME = "insulin_results"
INDEX_NAME = "INDEX.md"


def run_test_catalog(spark):
    """Step 1: the forced rebuild of the test catalog."""
    return run_everything.run_test_catalog(spark)


def run_tests(spark):
    """Step 2: the insulin tests and the tests of the files the pipeline goes through."""
    return run_everything.run_test_suite(only=INSULIN_TESTS)


def run_staging(spark):
    """Step 3: the insulin staging step only."""
    driver = run_everything.load_step_module(os.path.join("production_runs", "run_production_staging.py"))
    driver.run(spark, steps=[STAGING_STEP])
    return True


def insulin_analysis_names(driver):
    """The names of the insulin class analyses in the analysis driver."""
    return [name for name, _ in driver.RFAI_ANALYSES]


def run_analyses(spark):
    """Step 4: the insulin class analysis, with its own manifest."""
    driver = run_everything.load_step_module(os.path.join("production_runs", "run_production_analyses.py"))
    driver.run(spark, analyses=insulin_analysis_names(driver), manifest_path=INSULIN_MANIFEST_PATH)
    return True


def package_index(taken, left_out, places, records, packaged_at):
    """The index of the package as text: each result folder with its file count and the place it
    was taken from, the run records, and every file left out."""
    by_folder = {}
    for path in taken:
        by_folder.setdefault(path.split(os.sep)[0], []).append(path)
    lines = [f"# Insulin class results of {packaged_at}", "",
             "Gathered by `production_runs/run_insulin.py`, step package. "
             f"{len(taken)} files taken, {len(left_out)} left out.", "",
             "## Result folders", "", "| Folder | Files | Taken from |", "|---|---|---|"]
    for folder in sorted(by_folder):
        lines.append(f"| `{folder}` | {len(by_folder[folder])} | `{places.get(folder, '')}` |")
    lines += ["", "## Records of the run", ""]
    lines.extend([f"- `{path}`" for path in records] or ["- None found."])
    lines += ["", "## Files left out", ""]
    lines.extend([f"- `{path}`: {reason}" for path, reason in left_out] or ["- None."])
    return "\n".join(lines) + "\n"


def package_insulin_results(fda_root=_FDA_ROOT, package_folder=PACKAGE_FOLDER, now=None):
    """Step 5's work: the insulin result folder, taken where it changed last, and the run records,
    in one zip with its index. Returns the paths of the zip or its parts and the files taken."""
    packager = run_everything.load_step_module(os.path.join("production_runs", "package_run_outputs.py"))
    now = now or dt.datetime.now(dt.timezone.utc)
    with tempfile.TemporaryDirectory() as merged:
        places = packager.merge_results(fda_root, merged, only=(RESULT_FOLDER,))
        taken, left_out, _ = packager.collect_results(merged)
        if not taken:
            raise FileNotFoundError("no insulin class result under " + " or ".join(
                os.path.join(fda_root, place, RESULT_FOLDER) for place in packager.RESULTS_FOLDERS))
        records = [path for path in INSULIN_RECORD_FILES if os.path.isfile(os.path.join(fda_root, path))]
        index_text = package_index(taken, left_out, places, records, now.strftime("%Y-%m-%d %H:%M UTC"))
        shutil.rmtree(package_folder, ignore_errors=True)
        os.makedirs(package_folder)
        with open(os.path.join(package_folder, INDEX_NAME), "w", encoding="utf-8") as handle:
            handle.write(index_text)
        entries = [(os.path.join(merged, path), os.path.join("results", path)) for path in taken]
        entries += [(os.path.join(fda_root, path), os.path.join("run_records", path.replace(os.sep, "__")))
                    for path in records]
        target = os.path.join(package_folder, f"{PACKAGE_NAME}_{now.strftime(packager.TIME_FORMAT)}.zip")
        # one zip, or parts under the Workspace export's limit (package_run_outputs.write_zip_parts)
        parts = packager.write_package_zips(target, entries, index_text)
    for path, reason in left_out:
        print(f"[run insulin] left out of the package: {path} ({reason})")
    packager.print_download("run insulin", parts, len(taken))
    return {"zips": [path for path, _, _ in parts], "taken": taken, "left_out": left_out, "places": places}


def run_package(spark):
    """Step 5: the one zip to download."""
    package_insulin_results()
    return True


STEP_RUNNERS = {
    "test_catalog": run_test_catalog,
    "tests": run_tests,
    "staging": run_staging,
    "analyses": run_analyses,
    "package": run_package,
}


def run(spark, steps=None, stop_when_tests_fail=STOP_WHEN_TESTS_FAIL, runners=None):
    """Run the selected steps in order. Returns one record per step: its name, whether it passed
    (None when it did not run), and its seconds. `runners` replaces the step functions (the test
    passes stubs)."""
    runners = STEP_RUNNERS if runners is None else runners
    selected = list(STEP_NAMES) if steps is None else list(steps)
    unknown = [name for name in selected if name not in STEP_NAMES]
    if unknown:
        raise ValueError(f"unknown step(s) {unknown}; the steps are {STEP_NAMES}")
    selected = [name for name in STEP_NAMES if name in selected]
    print(f"[run insulin] {run_everything.forget_project_modules()} cached project module(s) forgotten")
    label = "run_insulin:" + ",".join(selected)
    history_rows = run_progress.read_history()
    earlier = run_progress.runs_by_label(history_rows).get(label, [])
    progress = run_progress.RunProgress(label, total=len(selected), estimates=earlier[-1]["steps"] if earlier else {})
    if earlier:
        print(f"[run insulin] estimated total: about {run_progress.format_duration(sum(earlier[-1]['steps'].values()))} "
              f"(the run of {earlier[-1]['started']})")
    else:
        print("[run insulin] no estimate of the total: no earlier run of these steps is recorded")
    # The same total with the build steps taken from what this run will build (run_forecast.py).
    run_forecast.announce_total(spark, _FDA_ROOT, progress, history_rows=history_rows, prefix="[run insulin] ")
    records, stopped = [], False
    for name in selected:
        if stopped:
            records.append({"step": name, "passed": None, "seconds": 0.0})
            continue
        print("#" * 72)
        progress.step(name, line=f"[run insulin] {name}")
        print("#" * 72)
        passed = bool(runners[name](spark))
        records.append({"step": name, "passed": passed, "seconds": round(progress.end_step(ok=passed), 1)})
        if name == TESTS_STEP and not passed and stop_when_tests_fail:
            stopped = True
    print("#" * 72)
    print("[run insulin] summary")
    for record in records:
        state = {True: "done", False: "TESTS FAILED", None: "not run: a test failed"}[record["passed"]]
        print(f"  {record['step']:<16}{state:<26}{run_progress.format_duration(record['seconds'])}")
    totals = progress.finish(announce=False)
    print(f"  {'total':<16}{'':<26}{run_progress.format_duration(totals['total_seconds'])}")
    if stopped:
        print("[run insulin] stopped before the production steps. The failed tests are listed above; "
              "set STOP_WHEN_TESTS_FAIL = False to run the production steps whatever the tests say.")
    print("#" * 72)
    return records


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841
    with run_log.recording(_FDA_ROOT, "run_insulin"):
        run(spark, steps=STEPS)
