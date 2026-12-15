"""The insulin class pipeline (PLN-RFAI-0001) and the exercise presets pipeline on one click: the
test catalog, the tests of both, the staging of both, the analyses of both, and one zip of all
their results to download.

Steps:
  1. test_catalog       testing/integration/run_pipeline.py: the synthetic fixture and every
                        staging chain on it, once for both pipelines, rebuilt only when a staging
                        script, the harness, a fixture builder, or the Spark version changed
                        since its build.
  2. tests              testing/run_all_tests.py on TESTS: run_insulin.INSULIN_TESTS and
                        run_exercise.EXERCISE_TESTS together (this file's test is in both).
  3. insulin_staging    production_runs/run_production_staging.py, the step `insulin`.
  4. exercise_staging   the step `exercise`. It reads dosing_day_insulin_cohort, which step 3
                        rewrites, so it runs after step 3 and is skipped when step 3 fails.
  5. insulin_analyses   production_runs/run_production_analyses.py, the insulin class analysis,
                        with run_insulin.py's manifest. Skipped when step 3 fails.
  6. exercise_analyses  the three exercise analyses, with run_exercise.py's manifest. Skipped when
                        step 4 fails.
  7. package            the results of both pipelines and the run records in one zip:
                        FDA_real_world_data/outputs/insulin_and_exercise_package/
                        insulin_and_exercise_results_<time>.zip, THE ONE FILE TO DOWNLOAD (in parts over 45 MB, package_run_outputs.write_zip_parts). A
                        pipeline whose analyses step ran in this click and failed is left out, so
                        the zip never holds an older run's results in place of this one's. A CSV
                        file with a column that looks like an identifier is left out and named, by
                        the full package's rule (package_run_outputs.py).

The two pipelines go as far as each can: a step that raises is reported with its traceback, the
steps that need it are skipped, and the other pipeline carries on. A failing test stops the run
before the production steps (STOP_WHEN_TESTS_FAIL). The run ends with an error when any step
failed, after the summary, so the cell shows red. STEPS selects a subset, in the order above;
["insulin_analyses", "exercise_analyses", "package"] redraws both on the tables already staged.

Run this in place of run_insulin.py and run_exercise.py when both are being worked on: either of
those run while this one runs would rewrite or read dosing_day_insulin_cohort under it.

Before the first step the run forgets every project module the kernel has cached, as
run_everything.py does, so each step imports the code as synced. Timing (run_progress.py): an
estimate of the total from the latest earlier run with the same steps, each step announced with
the time elapsed and left, and the time of each step at the end.

Run on Databricks (the Run button).
"""

import datetime as dt
import os
import shutil
import sys
import tempfile
import traceback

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
    for _cached in ("run_everything", "run_exercise", "run_insulin", "run_log", "run_progress"):
        sys.modules.pop(_cached, None)

import run_everything  # noqa: E402
import run_exercise  # noqa: E402
import run_insulin  # noqa: E402
import run_forecast  # noqa: E402
import run_log  # noqa: E402
import run_progress  # noqa: E402

STAGING_FILE = os.path.join("production_runs", "run_production_staging.py")
ANALYSES_FILE = os.path.join("production_runs", "run_production_analyses.py")
# The steps in run order: (name, file under FDA_real_world_data).
STEP_FILES = [
    ("test_catalog", os.path.join("testing", "integration", "run_pipeline.py")),
    ("tests", os.path.join("testing", "run_all_tests.py")),
    ("insulin_staging", STAGING_FILE),
    ("exercise_staging", STAGING_FILE),
    ("insulin_analyses", ANALYSES_FILE),
    ("exercise_analyses", ANALYSES_FILE),
    ("package", os.path.join("production_runs", "package_run_outputs.py")),
]
STEP_NAMES = [name for name, _ in STEP_FILES]
# The steps to run; None for every one.
STEPS = None
# Stop before the production steps when a test fails.
STOP_WHEN_TESTS_FAIL = True
TESTS_STEP = "tests"
PRODUCTION_STEPS = STEP_NAMES[STEP_NAMES.index(TESTS_STEP) + 1:]
# A step is skipped when a step it needs ran in this click and did not pass. A step that needs
# one not selected reads the tables the last run of that one built.
NEEDS = {
    "exercise_staging": ["insulin_staging"],
    "insulin_analyses": ["insulin_staging"],
    "exercise_analyses": ["exercise_staging"],
}
# The tests of step 2, as the test runner selects them, in order and once each.
TESTS = list(dict.fromkeys(run_insulin.INSULIN_TESTS + run_exercise.EXERCISE_TESTS))
# The top folder of the exercise results under each results folder of the packager
# (package_run_outputs.EXERCISE_FOLDER; the test holds the two equal).
EXERCISE_RESULT_FOLDER = "exercise"
# The pipelines in the package: (name, its analyses step, its top result folder under each
# results folder of the packager, its run records from FDA_real_world_data/).
PIPELINES = [
    ("insulin", "insulin_analyses", run_insulin.RESULT_FOLDER, run_insulin.INSULIN_RECORD_FILES),
    ("exercise", "exercise_analyses", EXERCISE_RESULT_FOLDER, run_exercise.EXERCISE_RECORD_FILES),
]
# The folder of the package, owned and wiped by step 7.
PACKAGE_FOLDER = os.path.join(_FDA_ROOT, "outputs", "insulin_and_exercise_package")
PACKAGE_NAME = "insulin_and_exercise_results"
INDEX_NAME = "INDEX.md"


def run_test_catalog(spark, outcomes):
    """Step 1: the test catalog, rebuilt when what it is generated from changed."""
    return run_everything.run_test_catalog(spark)


def run_tests(spark, outcomes):
    """Step 2: the tests of both pipelines and of the files they go through."""
    return run_everything.run_test_suite(only=TESTS)


def run_insulin_staging(spark, outcomes):
    """Step 3: the insulin staging step."""
    return run_insulin.run_staging(spark)


def run_exercise_staging(spark, outcomes):
    """Step 4: the exercise staging step, on the insulin tables of step 3."""
    return run_exercise.run_staging(spark)


def run_insulin_analyses(spark, outcomes):
    """Step 5: the insulin class analysis, with its own manifest."""
    return run_insulin.run_analyses(spark)


def run_exercise_analyses(spark, outcomes):
    """Step 6: the three exercise analyses, with their own manifest."""
    return run_exercise.run_analyses(spark)


def pipelines_to_package(outcomes):
    """The pipelines whose results go in the package: each whose analyses step did not run in
    this click (its last results are taken) or ran and passed."""
    return [name for name, analyses_step, _, _ in PIPELINES if outcomes.get(analyses_step, True) is True]


def package_index(taken, left_out, places, records, missing, packaged_at, nested=(EXERCISE_RESULT_FOLDER,)):
    """The index of the package as text: each result folder with its file count and the place it
    was taken from, the pipelines with no result, the run records, and every file left out.
    `nested` names the top folders whose result folders sit one level down."""
    by_folder = {}
    for path in taken:
        parts = path.split(os.sep)
        folder = os.sep.join(parts[:2]) if parts[0] in nested and len(parts) > 2 else parts[0]
        by_folder.setdefault(folder, []).append(path)
    lines = [f"# Insulin class and exercise presets results of {packaged_at}", "",
             "Gathered by `production_runs/run_insulin_and_exercise.py`, step package. "
             f"{len(taken)} files taken, {len(left_out)} left out.", "",
             "## Result folders", "", "| Folder | Files | Taken from |", "|---|---|---|"]
    for folder in sorted(by_folder):
        lines.append(f"| `{folder}` | {len(by_folder[folder])} | `{places.get(folder, '')}` |")
    lines += ["", "## Pipelines with no result in this package", ""]
    lines.extend([f"- {name}: {reason}" for name, reason in missing] or ["- None."])
    lines += ["", "## Records of the run", ""]
    lines.extend([f"- `{path}`" for path in records] or ["- None found."])
    lines += ["", "## Files left out", ""]
    lines.extend([f"- `{path}`: {reason}" for path, reason in left_out] or ["- None."])
    return "\n".join(lines) + "\n"


def package_results(pipelines, fda_root=_FDA_ROOT, package_folder=PACKAGE_FOLDER, now=None):
    """Step 7's work: the result folders of the named pipelines, each taken where it changed last,
    and their run records, in one zip with its index. Returns the paths of the zip or its parts, the files taken
    and left out, and the pipelines with no result."""
    packager = run_everything.load_step_module(os.path.join("production_runs", "package_run_outputs.py"))
    now = now or dt.datetime.now(dt.timezone.utc)
    chosen = [pipeline for pipeline in PIPELINES if pipeline[0] in pipelines]
    missing = [(name, "its analyses step failed or was skipped in this run")
               for name, _, _, _ in PIPELINES if name not in pipelines]
    with tempfile.TemporaryDirectory() as merged:
        places = packager.merge_results(fda_root, merged, only=tuple(folder for _, _, folder, _ in chosen))
        taken, left_out, _ = packager.collect_results(merged)
        for name, _, folder, _ in chosen:
            if not any(path.split(os.sep)[0] == folder for path in taken):
                missing.append((name, "no result under " + " or ".join(
                    os.path.join(place, folder) for place in packager.RESULTS_FOLDERS)))
        if not taken:
            raise FileNotFoundError("no result to package: " + "; ".join(f"{name}: {reason}" for name, reason in missing))
        records = [path for path in dict.fromkeys(record for _, _, _, files in chosen for record in files)
                   if os.path.isfile(os.path.join(fda_root, path))]
        index_text = package_index(taken, left_out, places, records, missing, now.strftime("%Y-%m-%d %H:%M UTC"),
                                   nested=packager.NESTED_RESULT_FOLDERS)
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
        print(f"[run insulin and exercise] left out of the package: {path} ({reason})")
    for name, reason in missing:
        print(f"[run insulin and exercise] NO {name.upper()} RESULT in the package: {reason}")
    packager.print_download("run insulin and exercise", parts, len(taken))
    return {"zips": [path for path, _, _ in parts], "taken": taken, "left_out": left_out, "places": places,
            "missing": missing}


def run_package(spark, outcomes):
    """Step 7: the one zip to download."""
    pipelines = pipelines_to_package(outcomes)
    if not pipelines:
        print("[run insulin and exercise] nothing to package: the analyses of both pipelines failed or were skipped")
        return False
    package_results(pipelines)
    return True


STEP_RUNNERS = {
    "test_catalog": run_test_catalog,
    "tests": run_tests,
    "insulin_staging": run_insulin_staging,
    "exercise_staging": run_exercise_staging,
    "insulin_analyses": run_insulin_analyses,
    "exercise_analyses": run_exercise_analyses,
    "package": run_package,
}

STATES = {True: "done", False: "FAILED", None: "not run"}


def run(spark, steps=None, stop_when_tests_fail=STOP_WHEN_TESTS_FAIL, runners=None):
    """Run the selected steps in order. Returns one record per step: its name, whether it passed
    (None when it did not run), its seconds, and why it did not run. `runners` replaces the step
    functions (the test passes stubs); each takes spark and the outcomes of the steps so far."""
    runners = STEP_RUNNERS if runners is None else runners
    selected = list(STEP_NAMES) if steps is None else list(steps)
    unknown = [name for name in selected if name not in STEP_NAMES]
    if unknown:
        raise ValueError(f"unknown step(s) {unknown}; the steps are {STEP_NAMES}")
    selected = [name for name in STEP_NAMES if name in selected]
    print(f"[run insulin and exercise] {run_everything.forget_project_modules()} cached project module(s) forgotten")
    label = "run_insulin_and_exercise:" + ",".join(selected)
    history_rows = run_progress.read_history()
    earlier = run_progress.runs_by_label(history_rows).get(label, [])
    progress = run_progress.RunProgress(label, total=len(selected), estimates=earlier[-1]["steps"] if earlier else {})
    if earlier:
        print(f"[run insulin and exercise] estimated total: about "
              f"{run_progress.format_duration(sum(earlier[-1]['steps'].values()))} (the run of {earlier[-1]['started']})")
    else:
        print("[run insulin and exercise] no estimate of the total: no earlier run of these steps is recorded")
    # The same total with the build steps taken from what this run will build (run_forecast.py).
    run_forecast.announce_total(spark, _FDA_ROOT, progress, history_rows=history_rows, prefix="[run insulin and exercise] ")
    records, outcomes, tests_failed = [], {}, False
    for name in selected:
        blocked = [need for need in NEEDS.get(name, []) if need in outcomes and outcomes[need] is not True]
        if tests_failed and name in PRODUCTION_STEPS:
            why = "a test failed"
        elif blocked:
            why = f"needs {', '.join(blocked)}"
        else:
            why = None
        if why:
            outcomes[name] = None
            records.append({"step": name, "passed": None, "seconds": 0.0, "why": why})
            print(f"[run insulin and exercise] {name} not run: {why}")
            continue
        print("#" * 72)
        progress.step(name, line=f"[run insulin and exercise] {name}")
        print("#" * 72)
        try:
            passed = bool(runners[name](spark, outcomes))
        except Exception:  # noqa: BLE001 - reported in full; the other pipeline carries on
            traceback.print_exc()
            print(f"[run insulin and exercise] {name} FAILED; the steps that need it are skipped")
            passed = False
        outcomes[name] = passed
        records.append({"step": name, "passed": passed, "seconds": round(progress.end_step(ok=passed), 1), "why": None})
        if name == TESTS_STEP and not passed and stop_when_tests_fail:
            tests_failed = True
    print("#" * 72)
    print("[run insulin and exercise] summary")
    for record in records:
        state = STATES[record["passed"]] + (f": {record['why']}" if record["why"] else "")
        print(f"  {record['step']:<20}{state:<34}{run_progress.format_duration(record['seconds'])}")
    totals = progress.finish(announce=False)
    print(f"  {'total':<20}{'':<34}{run_progress.format_duration(totals['total_seconds'])}")
    if tests_failed:
        print("[run insulin and exercise] stopped before the production steps. The failed tests are listed above; "
              "set STOP_WHEN_TESTS_FAIL = False to run the production steps whatever the tests say.")
    print("#" * 72)
    return records


def raise_when_a_step_failed(records):
    """After the summary: an error naming the failed steps, so the cell shows red."""
    failed = [record["step"] for record in records if record["passed"] is False]
    if failed:
        raise RuntimeError(f"[run insulin and exercise] failed: {', '.join(failed)} (the summary above has the rest)")


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841
    with run_log.recording(_FDA_ROOT, "run_insulin_and_exercise"):
        raise_when_a_step_failed(run(spark, steps=STEPS))
