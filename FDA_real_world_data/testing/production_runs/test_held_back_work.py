"""The holds on the insulin class analysis agree with one another (no Spark).

MC, 2026-12-05: "the insulin class analysis is ignored until it is done". Five places hold it back,
and a run breaks when one of them lets it through while the others do not (a test that runs on
tables no step built, a fixture user whose terminal tables a harness never stages):

- the staging driver's HELD_BACK_STEPS holds back the `insulin` step;
- the analysis driver's HELD_BACK_ANALYSES holds back `rfai-insulin`;
- the test runner's HELD_BACK_TESTS holds back every insulin test file;
- the synthetic fixture's INSULIN_USERS_HELD_BACK leaves the nine insulin users out, so the
  integration harness neither rebuilds the catalog for them nor stages their tables;
- fda_analysis_pipeline.yml has its six insulin tasks commented out.

This test checks that all five say the same thing, so lifting the hold means changing all five,
that every insulin test file is named by HELD_BACK_TESTS while the hold is on, and that a broad
--only (integration, analysis) does not run the held-back tests; --only insulin does. Its own name
must not match any entry of HELD_BACK_TESTS: it runs in every run.
"""

import ast
import os
import re
import sys

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _here = ("/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/"
             "FDA_real_world_data/testing/production_runs")
_testing = os.path.normpath(os.path.join(_here, ".."))
_project = os.path.normpath(os.path.join(_here, "..", ".."))
sys.path.insert(0, os.path.join(_project, "production_runs"))
sys.path.insert(0, os.path.join(_project, "data_staging"))
sys.path.insert(0, os.path.join(_testing, "integration"))

import build_synthetic_bddp as fixture  # type: ignore # noqa: E402
import run_production_analyses as analysis_driver  # type: ignore # noqa: E402
import run_production_staging as staging_driver  # type: ignore # noqa: E402

# A test file belongs to the insulin class analysis when its path names insulin or dosing days.
INSULIN_TEST_NAME = re.compile(r"insulin|dosing_day")
# The pipeline's insulin tasks, by their task keys.
INSULIN_TASK_KEY = re.compile(r"Insulin|Dosing_Day")


def held_back_tests():
    """HELD_BACK_TESTS read from the runner's source: importing the runner would parse argv."""
    with open(os.path.join(_testing, "run_all_tests.py")) as handle:
        tree = ast.parse(handle.read())
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == "HELD_BACK_TESTS" for t in node.targets):
            return ast.literal_eval(node.value)
    raise AssertionError("run_all_tests.py defines no HELD_BACK_TESTS")


def insulin_test_files():
    found = []
    for folder, _, files in os.walk(_testing):
        for name in files:
            relative = os.path.relpath(os.path.join(folder, name), _testing)
            if name.startswith("test_") and name.endswith(".py") and INSULIN_TEST_NAME.search(relative):
                found.append(relative)
    return sorted(found)


def live_pipeline_task_keys():
    """The task keys of fda_analysis_pipeline.yml that are not commented out."""
    keys = []
    with open(os.path.join(_project, "fda_analysis_pipeline.yml")) as handle:
        for line in handle:
            match = re.match(r"^\s*- task_key:\s*(\S+)", line)
            if match:
                keys.append(match.group(1))
    return keys


def test_this_test_is_never_held_back():
    held = held_back_tests()
    me = os.path.relpath(os.path.join(_here, "test_held_back_work.py"), _testing)
    assert not any(entry in me for entry in held), f"{me} must run in every run; HELD_BACK_TESTS matches it"
    print("PASS: the check of the holds is never held back")


def test_the_five_holds_agree():
    held = held_back_tests()
    files = insulin_test_files()
    tests_held = [f for f in files if any(entry in f for entry in held)]
    insulin_tasks = [k for k in live_pipeline_task_keys() if INSULIN_TASK_KEY.search(k)]
    holds = {
        "staging driver HELD_BACK_STEPS has 'insulin'": "insulin" in staging_driver.HELD_BACK_STEPS,
        "analysis driver HELD_BACK_ANALYSES has 'rfai-insulin'": "rfai-insulin" in analysis_driver.HELD_BACK_ANALYSES,
        "fixture INSULIN_USERS_HELD_BACK": bool(fixture.INSULIN_USERS_HELD_BACK),
        "every insulin test file in HELD_BACK_TESTS": len(tests_held) == len(files),
        "no insulin task live in fda_analysis_pipeline.yml": not insulin_tasks,
    }
    assert len(set(holds.values())) == 1, (
        "the holds on the insulin class analysis disagree; lift or keep all five together:\n  "
        + "\n  ".join(f"{'held' if v else 'not held'}: {k}" for k, v in holds.items())
        + (f"\n  insulin test files not held back: {sorted(set(files) - set(tests_held))}" if tests_held != files else "")
        + (f"\n  live insulin tasks: {insulin_tasks}" if insulin_tasks else ""))
    if not next(iter(holds.values())):
        assert not tests_held, f"the hold is lifted but HELD_BACK_TESTS still holds back {tests_held}"
    print("PASS: the five holds on the insulin class analysis agree")


def test_every_held_back_test_entry_names_a_file():
    files = []
    for folder, _, names in os.walk(_testing):
        files += [os.path.relpath(os.path.join(folder, n), _testing) for n in names
                  if n.startswith("test_") and n.endswith(".py")]
    stale = [entry for entry in held_back_tests() if not any(entry in f for f in files)]
    assert not stale, f"HELD_BACK_TESTS entries that name no test file: {stale}"
    print("PASS: every HELD_BACK_TESTS entry names a test file")


def _runner_function(name):
    """One function of the runner, compiled alone: importing the runner would run the suite."""
    with open(os.path.join(_testing, "run_all_tests.py")) as handle:
        tree = ast.parse(handle.read())
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    namespace = {}
    exec(compile(ast.Module(body=[node], type_ignores=[]), "run_all_tests.py", "exec"), namespace)
    return namespace[name]


def test_only_lifts_the_hold_when_it_names_held_back_work():
    held_back_files = _runner_function("held_back_files")
    every = ["integration/test_insulin_staging_tables.py", "integration/test_transition_cohort.py",
             "analysis/test_cohort_flow_insulin.py", "analysis/test_cohort_flow.py",
             "data_staging/test_export_cbg_from_dosing_days.py", "data_staging/test_export_cbg_from_loop.py"]
    held = ["insulin_staging_tables", "cohort_flow_insulin", "cbg_from_dosing_days"]

    def left_out(only):
        selected = [p for p in every if not only or any(o in p for o in only)]
        return held_back_files(selected, every, only, held)

    assert left_out([]) == [every[0], every[2], every[4]], "no --only: every held-back test is left out"
    assert left_out(["integration"]) == [every[0]], "--only integration leaves the held-back integration test out"
    assert left_out(["cohort_flow"]) == [every[2]], "a broad name leaves the held-back test out"
    assert left_out(["insulin"]) == [], "--only insulin matches nothing but held-back tests and runs them"
    assert left_out(["dosing_day"]) == [], "--only dosing_day runs them"
    assert left_out(["cohort_flow_insulin", "integration"]) == [every[0]], "a named entry runs only its own tests"
    assert left_out(["test_insulin_staging_tables.py"]) == [], "a file's own name runs it"
    print("PASS: --only lifts the hold only when it names held-back work")


def test_the_held_back_users_are_out_of_the_fixture():
    if not fixture.INSULIN_USERS_HELD_BACK:
        print("SKIP: the insulin users are in the fixture (hold lifted)")
        return
    present = sorted(set(fixture.INSULIN_ARCHETYPES) & set(fixture.ARCHETYPES))
    assert not present, f"held-back insulin users still in the fixture: {present}"
    print("PASS: the held-back insulin users are out of the fixture")


if __name__ == "__main__":
    test_this_test_is_never_held_back()
    test_the_five_holds_agree()
    test_every_held_back_test_entry_names_a_file()
    test_only_lifts_the_hold_when_it_names_held_back_work()
    test_the_held_back_users_are_out_of_the_fixture()
    print("test_held_back_work: all checks passed")
