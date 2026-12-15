"""The exercise presets pipeline on one click: the test catalog, the exercise tests, the
exercise staging, the three exercise analyses, and one zip of their results to download.

Steps:
  1. test_catalog   testing/integration/run_pipeline.py: the synthetic fixture and every staging
                    chain on it, rebuilt only when a staging script, the harness, a fixture
                    builder, or the Spark version changed since its build (the exercise users
                    int_user_52 to int_user_60 and the exercise tables are in it).
  2. tests          testing/run_all_tests.py on EXERCISE_TESTS: the exercise tests (the Spark
                    test of the staged tables on the catalog of step 1, the offline staging test,
                    the analysis tests) and the tests of the files this pipeline goes through
                    (the fixture's counts, the two drivers, the packager, this file).
  3. staging        production_runs/run_production_staging.py, the step `exercise` only. It reads
                    the insulin step's dosing_day_insulin_cohort, which the last full run built.
  4. analyses       production_runs/run_production_analyses.py, the three exercise analyses only,
                    with their own manifest (EXERCISE_MANIFEST_PATH), so the full run's manifest
                    is left as it is.
  5. package        the results of the three analyses (outputs/exercise/analysis_8_1, _8_2, _8_3,
                    wherever they changed last) and this run's manifest, in one zip:
                    FDA_real_world_data/outputs/exercise_package/exercise_results_<time>.zip,
                    THE ONE FILE TO DOWNLOAD (in parts over 45 MB, package_run_outputs.write_zip_parts). A CSV file with a column that looks like an
                    identifier is left out and named, by the full package's rule
                    (package_run_outputs.py).

A failing test stops the run before the production steps (STOP_WHEN_TESTS_FAIL): the
production tables are not rewritten by code the tests do not pass. STEPS selects a subset,
in the order above.

Step 3 reads dosing_day_insulin_cohort, which production_runs/run_insulin.py rewrites: do not run
this while that one is running. When both pipelines are being worked on, run
production_runs/run_insulin_and_exercise.py, which runs the two in their order on one click.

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
if __name__ == "__main__":
    # The click itself: the kernel may hold these modules from an earlier click, read before a
    # sync. They are dropped here so this run reads them as synced; run() forgets the rest.
    for _cached in ("run_everything", "run_log", "run_progress"):
        sys.modules.pop(_cached, None)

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
# one of these is run. "exercise" takes every exercise test, this file's included.
EXERCISE_TESTS = [
    "exercise",
    os.path.join("integration", "test_insulin_archetypes_offline"),
    os.path.join("production_runs", "test_run_production_staging"),
    os.path.join("production_runs", "test_run_production_analyses"),
    os.path.join("production_runs", "test_package_run_outputs"),
]
# The staging step of the exercise tables (run_production_staging.STEPS).
STAGING_STEP = "exercise"
# The manifest of the analyses of step 4, beside the results it describes; relative to the folder
# the driver runs from, as the driver's own MANIFEST_PATH is.
EXERCISE_MANIFEST_PATH = os.path.join("outputs", "exercise", "run_manifest.json")
# The run records the package takes, from FDA_real_world_data/, when they are there.
EXERCISE_RECORD_FILES = [
    os.path.join("production_runs", EXERCISE_MANIFEST_PATH),
    os.path.join("analysis", EXERCISE_MANIFEST_PATH),
    os.path.join("outputs", "run_times", "run_times.csv"),
]
# The folder of the package, owned and wiped by step 5.
PACKAGE_FOLDER = os.path.join(_FDA_ROOT, "outputs", "exercise_package")
PACKAGE_NAME = "exercise_results"
INDEX_NAME = "INDEX.md"


def run_test_catalog(spark):
    """Step 1: the test catalog, rebuilt when what it is generated from changed."""
    return run_everything.run_test_catalog(spark)


def run_tests(spark):
    """Step 2: the exercise tests and the tests of the files the pipeline goes through."""
    return run_everything.run_test_suite(only=EXERCISE_TESTS)


def run_staging(spark):
    """Step 3: the exercise staging step only."""
    driver = run_everything.load_step_module(os.path.join("production_runs", "run_production_staging.py"))
    driver.run(spark, steps=[STAGING_STEP])
    return True


def exercise_analysis_names(driver):
    """The names of the exercise analyses in the analysis driver."""
    return [name for name, _ in driver.EXERCISE_ANALYSES]


def run_analyses(spark):
    """Step 4: the three exercise analyses, with their own manifest."""
    driver = run_everything.load_step_module(os.path.join("production_runs", "run_production_analyses.py"))
    driver.run(spark, analyses=exercise_analysis_names(driver), manifest_path=EXERCISE_MANIFEST_PATH)
    return True


def package_index(taken, left_out, places, records, packaged_at):
    """The index of the package as text: each result folder with its file count and the place it
    was taken from, the run records, and every file left out."""
    by_folder = {}
    for path in taken:
        parts = path.split(os.sep)
        by_folder.setdefault(os.sep.join(parts[:2]), []).append(path)
    lines = [f"# Exercise presets results of {packaged_at}", "",
             "Gathered by `production_runs/run_exercise.py`, step package. "
             f"{len(taken)} files taken, {len(left_out)} left out.", "",
             "## Result folders", "", "| Folder | Files | Taken from |", "|---|---|---|"]
    for folder in sorted(by_folder):
        lines.append(f"| `{folder}` | {len(by_folder[folder])} | `{places.get(folder, '')}` |")
    lines += ["", "## Records of the run", ""]
    lines.extend([f"- `{path}`" for path in records] or ["- None found."])
    lines += ["", "## Files left out", ""]
    lines.extend([f"- `{path}`: {reason}" for path, reason in left_out] or ["- None."])
    return "\n".join(lines) + "\n"


def package_exercise_results(fda_root=_FDA_ROOT, package_folder=PACKAGE_FOLDER, now=None):
    """Step 5's work: the exercise result folders, taken where they changed last, and the run
    records, in one zip with its index. Returns the paths of the zip or its parts and the files taken."""
    packager = run_everything.load_step_module(os.path.join("production_runs", "package_run_outputs.py"))
    now = now or dt.datetime.now(dt.timezone.utc)
    with tempfile.TemporaryDirectory() as merged:
        places = packager.merge_results(fda_root, merged, only=(packager.EXERCISE_FOLDER,))
        taken, left_out, _ = packager.collect_results(merged)
        if not taken:
            raise FileNotFoundError("no exercise result under " + " or ".join(
                os.path.join(fda_root, place, packager.EXERCISE_FOLDER) for place in packager.RESULTS_FOLDERS))
        records = [path for path in EXERCISE_RECORD_FILES if os.path.isfile(os.path.join(fda_root, path))]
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
        print(f"[run exercise] left out of the package: {path} ({reason})")
    packager.print_download("run exercise", parts, len(taken))
    return {"zips": [path for path, _, _ in parts], "taken": taken, "left_out": left_out, "places": places}


def run_package(spark):
    """Step 5: the one zip to download."""
    package_exercise_results()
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
    print(f"[run exercise] {run_everything.forget_project_modules()} cached project module(s) forgotten")
    label = "run_exercise:" + ",".join(selected)
    history_rows = run_progress.read_history()
    earlier = run_progress.runs_by_label(history_rows).get(label, [])
    progress = run_progress.RunProgress(label, total=len(selected), estimates=earlier[-1]["steps"] if earlier else {})
    if earlier:
        print(f"[run exercise] estimated total: about {run_progress.format_duration(sum(earlier[-1]['steps'].values()))} "
              f"(the run of {earlier[-1]['started']})")
    else:
        print("[run exercise] no estimate of the total: no earlier run of these steps is recorded")
    # The same total with the build steps taken from what this run will build (run_forecast.py).
    run_forecast.announce_total(spark, _FDA_ROOT, progress, history_rows=history_rows, prefix="[run exercise] ")
    records, stopped = [], False
    for name in selected:
        if stopped:
            records.append({"step": name, "passed": None, "seconds": 0.0})
            continue
        print("#" * 72)
        progress.step(name, line=f"[run exercise] {name}")
        print("#" * 72)
        passed = bool(runners[name](spark))
        records.append({"step": name, "passed": passed, "seconds": round(progress.end_step(ok=passed), 1)})
        if name == TESTS_STEP and not passed and stop_when_tests_fail:
            stopped = True
    print("#" * 72)
    print("[run exercise] summary")
    for record in records:
        state = {True: "done", False: "TESTS FAILED", None: "not run: a test failed"}[record["passed"]]
        print(f"  {record['step']:<16}{state:<26}{run_progress.format_duration(record['seconds'])}")
    totals = progress.finish(announce=False)
    print(f"  {'total':<16}{'':<26}{run_progress.format_duration(totals['total_seconds'])}")
    if stopped:
        print("[run exercise] stopped before the production steps. The failed tests are listed above; "
              "set STOP_WHEN_TESTS_FAIL = False to run the production steps whatever the tests say.")
    print("#" * 72)
    return records


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841
    with run_log.recording(_FDA_ROOT, "run_exercise"):
        run(spark, steps=STEPS)
