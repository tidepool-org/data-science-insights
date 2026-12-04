"""The whole run on one click: the test catalog, the test suite, the production
staging, and the production analyses, in that order.

Steps:
  1. test_catalog          testing/integration/run_pipeline.py: the synthetic fixture and every
                           staging chain on it, a forced rebuild.
  2. tests                 testing/run_all_tests.py: every test, read from the catalog of step 1.
  3. production_staging    production_runs/run_production_staging.py: every step, the default builds.
  4. production_analyses   production_runs/run_production_analyses.py: every analysis, the default builds.

A failing test stops the run before the production steps (STOP_WHEN_TESTS_FAIL):
the production tables are not rewritten by code the tests do not pass. Set it to
False to run the production steps whatever the tests say; the summary then says
that the tests failed. STEPS selects a subset, in the order above.

Before the first step the run forgets every project module the kernel has cached,
as the test runner does, so each step imports the code as synced.

Each step is the file MC would otherwise run by itself, called through its own
entry point with its defaults; this file adds the order, the stop, and a summary
of the time each step took.

Run on Databricks (the Run button).
"""

import importlib.util
import os
import runpy
import sys
import time

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _HERE = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/production_runs"
_FDA_ROOT = os.path.dirname(_HERE)

# The steps in run order: (name, file under FDA_real_world_data).
STEP_FILES = [
    ("test_catalog", os.path.join("testing", "integration", "run_pipeline.py")),
    ("tests", os.path.join("testing", "run_all_tests.py")),
    ("production_staging", os.path.join("production_runs", "run_production_staging.py")),
    ("production_analyses", os.path.join("production_runs", "run_production_analyses.py")),
]
STEP_NAMES = [name for name, _ in STEP_FILES]
# The steps to run; None for every one.
STEPS = None
# Stop before the production steps when a test fails.
STOP_WHEN_TESTS_FAIL = True
TESTS_STEP = "tests"


def forget_project_modules(root=_FDA_ROOT):
    """Drop every cached module whose file is under the project, so each step imports
    the code as it is on disk and not as the kernel first saw it. Returns the number dropped."""
    stale = [name for name, module in list(sys.modules.items())
             if (getattr(module, "__file__", None) or "").startswith(root) and name != __name__]
    for name in stale:
        del sys.modules[name]
    return len(stale)


def load_step_module(relative_path):
    """A step's file as a module, without running its `__main__` block."""
    path = os.path.join(_FDA_ROOT, relative_path)
    folder = os.path.dirname(path)
    if folder not in sys.path:
        sys.path.insert(0, folder)
    name = "run_everything_" + os.path.basename(path)[:-3]
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run_test_catalog(spark):
    """Step 1: the forced rebuild of the test catalog. The module is loaded by its own name,
    as the tests import it, so its tables and the tests' agree."""
    folder = os.path.join(_FDA_ROOT, "testing", "integration")
    if folder not in sys.path:
        sys.path.insert(0, folder)
    import run_pipeline
    run_pipeline.main(spark, force=True)
    return True


def run_tests(spark):
    """Step 2: the test suite, as its own file runs it. True when every test passed.
    The runner ends with a non-zero exit when a test failed and returns otherwise."""
    try:
        runpy.run_path(os.path.join(_FDA_ROOT, "testing", "run_all_tests.py"), run_name="__main__")
    except SystemExit as stop:
        return stop.code in (None, 0)
    return True


def run_production_staging(spark):
    """Step 3: every staging step on the default builds."""
    load_step_module(os.path.join("production_runs", "run_production_staging.py")).run(spark)
    return True


def run_production_analyses(spark):
    """Step 4: every analysis on the default builds."""
    load_step_module(os.path.join("production_runs", "run_production_analyses.py")).run(spark)
    return True


STEP_RUNNERS = {
    "test_catalog": run_test_catalog,
    "tests": run_tests,
    "production_staging": run_production_staging,
    "production_analyses": run_production_analyses,
}


def format_minutes(seconds):
    return f"{seconds / 60:.1f} min"


def run(spark, steps=None, stop_when_tests_fail=STOP_WHEN_TESTS_FAIL, runners=None):
    """Run the selected steps in order. Returns one record per step: its name, whether it
    passed (None when it did not run), and its seconds. `runners` replaces the step
    functions (the test passes stubs)."""
    runners = STEP_RUNNERS if runners is None else runners
    selected = list(STEP_NAMES) if steps is None else list(steps)
    unknown = [name for name in selected if name not in STEP_NAMES]
    if unknown:
        raise ValueError(f"unknown step(s) {unknown}; the steps are {STEP_NAMES}")
    selected = [name for name in STEP_NAMES if name in selected]
    print(f"[run everything] {forget_project_modules()} cached project module(s) forgotten")
    records, stopped = [], False
    for name in selected:
        if stopped:
            records.append({"step": name, "passed": None, "seconds": 0.0})
            continue
        print("#" * 72)
        print(f"[run everything] step {selected.index(name) + 1} of {len(selected)}: {name}")
        print("#" * 72)
        start = time.time()
        passed = bool(runners[name](spark))
        records.append({"step": name, "passed": passed, "seconds": round(time.time() - start, 1)})
        if name == TESTS_STEP and not passed and stop_when_tests_fail:
            stopped = True
    print("#" * 72)
    print("[run everything] summary")
    for record in records:
        state = {True: "done", False: "TESTS FAILED", None: "not run: a test failed"}[record["passed"]]
        print(f"  {record['step']:<22}{state:<26}{format_minutes(record['seconds'])}")
    if stopped:
        print("[run everything] stopped before the production steps. The failed tests are listed above; "
              "set STOP_WHEN_TESTS_FAIL = False to run the production steps whatever the tests say.")
    print("#" * 72)
    return records


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841
    run(spark, steps=STEPS)
