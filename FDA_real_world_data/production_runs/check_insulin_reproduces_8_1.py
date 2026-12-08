"""A quick check of the insulin class analysis's hard check against analysis 8-1, without the
whole run (2026-12-07).

The run_everything run of 2026-12-07 stopped at the insulin class analysis: its all-users block
did not reproduce analysis 8-1's Table 8.1a. The likeliest cause is the endpoint reorder
(STYLE.md order, MC, 2026-12-07) reaching the Workspace mid-run, so that 8-1 wrote its table
in the old row order and the insulin class analysis, run last, built it in the new order.

This file reads the same tables the insulin class analysis reads and makes the same check, in
a few minutes. It prints, for each of 8-1's two Table 8.1a files in the folder the production
run writes to:
  1. the time the file was written, and whether its rows are in the order of 8-1's ENDPOINTS
     as the code now stands;
  2. whether the table built on the transition population (the insulin class analysis's path:
     every diagnosis group loaded, the insulin types attached, the primary groups kept) equals
     the written file as text, and, when it does not, whether it equals it once both are put
     in the same row order. Equal values in a different order mean 8-1's file came from the
     older code; different values mean different windows, which is a real fault.

With RERUN_8_1 True it first reruns analysis 8-1 on the primary build (its tables and figures,
a few minutes more) and then makes the check, which should then pass. It writes nothing else.

Run (Databricks Run button, in its own tab):
  production_runs/check_insulin_reproduces_8_1.py
"""

import importlib.util
import io
import os
import sys
import time

import pandas as pd

# True reruns analysis 8-1 on the primary build before the check; False only reads.
RERUN_8_1 = False

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _HERE = os.path.join(
        os.environ.get(
            "FDA_RWD_ROOT",
            "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data",
        ),
        "production_runs",
    )
_FDA_ROOT = os.path.dirname(_HERE)
_ANALYSIS_DIR = os.path.join(_FDA_ROOT, "analysis")
for path in (_HERE, _ANALYSIS_DIR):
    if path not in sys.path:
        sys.path.insert(0, path)

INSULIN_ANALYSIS_FILE = "analysis_rfai_insulin_class_outcomes.py"
# The production run writes under the folder it is run from (production_runs/), as this file is.
FOLDER_8_1 = os.path.join(_HERE, "outputs", "analysis_8_1")


def load_module(filename, name):
    """An analysis file as a module; the file names carry hyphens."""
    spec = importlib.util.spec_from_file_location(name, os.path.join(_ANALYSIS_DIR, filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def as_text(frame):
    buffer = io.StringIO()
    frame.to_csv(buffer, index=False)
    return buffer.getvalue()


def main(spark):
    # Read: the two analysis modules as the code now stands.
    insulin = load_module(INSULIN_ANALYSIS_FILE, "check_insulin_analysis")
    paired = insulin.load_paired_analysis()
    current_order = [name for name, _, _, _ in paired.ENDPOINTS]
    print("8-1's endpoint order in the code now:")
    for name in current_order:
        print(f"  {name}")

    if RERUN_8_1:
        print("\nRerunning analysis 8-1 on the primary build...")
        started = time.time()
        previous = os.getcwd()
        os.chdir(_HERE)
        try:
            paired.run_in_databricks(spark)
        finally:
            os.chdir(previous)
        print(f"  done in {time.time() - started:.0f} s")

    # Read: the transition population, the way the insulin class analysis reads it.
    print("\nLoading the transition population as the insulin class analysis does...")
    started = time.time()
    windows = insulin.load_transition_insulin_cohort(spark, diagnosis_groups=None, predicate=None)
    transition_all_groups = insulin.load_transition_endpoints(spark, diagnosis_groups=None)
    attached = insulin.attach_window_insulin(transition_all_groups, windows)
    transition = attached[attached["diagnosis_group"].isin(insulin.PRIMARY_DIAGNOSIS_GROUPS)]
    print(f"  loaded in {time.time() - started:.0f} s")

    # Do: build 8-1's two tables on it and compare each with the written file.
    all_pass = True
    for built, filename in zip(paired.create_table_8_1a(transition), insulin.TABLE_8_1A_FILES):
        path = os.path.join(FOLDER_8_1, filename)
        print(f"\n{path}")
        if not os.path.exists(path):
            print("  MISSING")
            all_pass = False
            continue
        written_at = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(os.path.getmtime(path)))
        written = pd.read_csv(path, dtype=str, keep_default_na=False)
        written_order = list(written["Endpoint"])
        print(f"  written {written_at}")
        print(f"  rows in the code's order: {'yes' if written_order == current_order else 'NO'}")
        if written_order != current_order:
            print(f"    the file's order: {written_order}")
        with open(path) as handle:
            written_text = handle.read()
        if as_text(built) == written_text:
            print("  built table equals the file as text: PASS")
            continue
        all_pass = False
        built_sorted = built.astype(str).set_index("Endpoint").sort_index()
        written_sorted = written.set_index("Endpoint").sort_index()
        same_values = (built_sorted.index.equals(written_sorted.index)
                       and list(built_sorted.columns) == list(written_sorted.columns)
                       and (built_sorted.values == written_sorted.values).all())
        if same_values:
            print("  built table equals the file in values, not in row order: 8-1's file came from "
                  "the older code; rerun 8-1 (set RERUN_8_1 = True)")
        else:
            print("  built table DIFFERS from the file in values:")
            for endpoint in built_sorted.index.union(written_sorted.index):
                built_row = built_sorted.loc[endpoint].to_dict() if endpoint in built_sorted.index else None
                written_row = written_sorted.loc[endpoint].to_dict() if endpoint in written_sorted.index else None
                if built_row != written_row:
                    print(f"    {endpoint}\n      8-1 wrote: {written_row}\n      built:     {built_row}")

    print("\nRESULT:", "PASS, the insulin class analysis's check will hold" if all_pass else "FAIL, see above")


if __name__ == "__main__":
    main(spark)  # type: ignore[name-defined]  # Databricks notebook global
