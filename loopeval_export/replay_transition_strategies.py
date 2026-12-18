"""Replay one period of every person through LoopEval under each dosing strategy (local).

Read:     an export bundle (one LoopEval input folder per person, as written by
          export/export_loopeval_transition_cohort.py and, for a shared bundle,
          shift_export_dates.py). Each person's manifest gives the dates of the first
          period (temporary basal) and the second period (automatic bolus).
Do:       for each person, run LoopEval's counterfactual replay of the stock algorithm over
          one period twice: once with every cycle forced to temporary basal and once
          with every cycle forced to automatic bolus. The period is the first one (temporary
          basal) unless --period seg2 asks for the second (automatic bolus), which gives the
          reverse question: the automatic-bolus days replayed with temporary basal. The forcing is a copy of the person's
          `decision_times.csv` whose `mode` column is set uniformly; the copy is written to
          the output folder, never into the bundle.

          A person whose data reached Tidepool through HealthKit only has no recorded Loop
          decisions, and their `decision_times.csv` has a header and no rows. LoopEval steps
          only at the listed times, so such a file gives a replay that never doses and the
          two strategies come out identical. For these people the forced file lists one
          decision at each CGM sample the person's Loop had at the time, which is LoopEval's
          own cadence when there is no decision file. The status table marks them
          (`decision_times_source`).
Produce:  in the output folder
            traces/<alias>__temp.json, traces/<alias>__bolus.json   LoopEval traces
            traces/<alias>__<strategy>.log                          LoopEval's own log
            replay_status.csv                                       one row per replay

The traces are per-person data and are several megabytes each: keep the output folder off
the repository. A replay whose trace already exists is skipped, so an interrupted run can be
started again.

Run (house interpreter):
    /Users/mconn/miniconda3/envs/tidepool-data-science-simulator-dev/bin/python \\
        loopeval_export/replay_transition_strategies.py <bundle folder> --output-folder <folder> [--processes 6] [--period seg2]
"""

import argparse
import concurrent.futures
import csv
import glob
import json
import os
import subprocess
import time

import pandas as pd

# =============================================================================
# Constants
# =============================================================================
REPOSITORIES_FOLDER = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
LOOP_EVAL_BINARY = os.path.join(REPOSITORIES_FOLDER, "LoopEval", ".build", "release", "loop-eval")

# The replay command of the hand-over note, section 8 (docs/export_hand_over.md): LoopEval's
# cohort-runner flags, with the bounds given as UTC instants so a date-shifted bundle is
# replayed over the same window as the original.
SIMULATE_FLAGS = [
    "--local-timezone", "UTC",
    "--candidate-counterfactual", "--candidate-infer-sensitivity",
    "--counter-reg-onset", "54", "--counter-reg-gain", "0.4", "--counter-reg-max", "8.0",
    "--cgm-stale-guard-min", "5", "--glucose-lookback-hours", "24",
    "--baseline-label", "S", "--candidate-label", "stock",
]

# The two forced strategies, by the value LoopEval's decision-times file uses for each.
STRATEGIES = ["temp", "bolus"]   # temporary basal, automatic bolus

# The periods of the transition window by their manifest names: the first (temporary basal)
# and the second (automatic bolus). The first is replayed unless --period says otherwise.
PERIODS = ["seg1", "seg2"]
DEFAULT_REPLAYED_PERIOD = "seg1"

# Where a person's decision times came from (the status table's decision_times_source).
DECISIONS_FROM_RECORD = "recorded Loop decisions"
DECISIONS_FROM_CGM = "CGM sample times (no recorded decisions)"

DEFAULT_PROCESSES = 6


def list_person_folders(bundle_folder):
    """The person folders of a bundle: every folder that holds a manifest."""
    manifest_paths = sorted(glob.glob(os.path.join(bundle_folder, "*", "_export_manifest.json")))
    return [os.path.dirname(manifest_path) for manifest_path in manifest_paths]


def period_bounds(manifest, period):
    """The UTC instants that bound one period: its first day at 00:00 to the day after its last at 00:00."""
    dates = manifest["segment_dates"]
    start = pd.Timestamp(dates[f"{period}_start"])
    end_exclusive = pd.Timestamp(dates[f"{period}_end"]) + pd.Timedelta(days=1)
    return start.strftime("%Y-%m-%dT00:00:00Z"), end_exclusive.strftime("%Y-%m-%dT00:00:00Z")


def write_forced_decision_times(person_folder, strategy, forced_path):
    """Write the person's decision times with every cycle's strategy set to `strategy`.

    Returns where the times came from: DECISIONS_FROM_RECORD when the person has recorded
    Loop decisions, DECISIONS_FROM_CGM when the file is empty and the CGM sample times
    stand in for them.
    """
    # Read the recorded decisions.
    source_path = os.path.join(person_folder, "decision_times.csv")
    with open(source_path, newline="") as source_file:
        reader = csv.DictReader(source_file)
        field_names = reader.fieldnames
        recorded_rows = list(reader)

    # With no recorded decisions, one decision at each CGM sample Loop had at the time. A
    # sample with a receivedDate arrived later than it was taken and is left out.
    if len(recorded_rows) > 0:
        rows = recorded_rows
        source = DECISIONS_FROM_RECORD
    else:
        with open(os.path.join(person_folder, "glucose.json")) as glucose_file:
            samples = json.load(glucose_file)
        sample_times = sorted(sample["startDate"] for sample in samples if not sample.get("receivedDate"))
        rows = []
        for sample_time in sample_times:
            row = {field_name: "" for field_name in field_names}
            row["t"] = sample_time
            row["no_dose_guard"] = "0"
            row["bolus_in_progress"] = "0"
            rows.append(row)
        source = DECISIONS_FROM_CGM

    # Force the strategy of every cycle and write the file.
    with open(forced_path, "w", newline="") as forced_file:
        writer = csv.DictWriter(forced_file, fieldnames=field_names, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            row["mode"] = strategy
            writer.writerow(row)
    return source


def replay_one(person_folder, strategy, output_folder, replayed_period):
    """Run one replay. Returns a status row; never raises, so one failure does not stop the rest."""
    alias = os.path.basename(person_folder)
    trace_path = os.path.join(output_folder, "traces", f"{alias}__{strategy}.json")
    status = {"alias": alias, "strategy": strategy, "status": "ok", "decision_times_source": "", "seconds": 0.0, "message": ""}
    started = time.time()
    try:
        # The forced file is written every time, so the status table always says where the
        # decision times came from, also for a replay that is skipped.
        forced_path = os.path.join(output_folder, "forced_decision_times", f"{alias}__{strategy}.csv")
        status["decision_times_source"] = write_forced_decision_times(person_folder, strategy, forced_path)
        if os.path.exists(trace_path):
            status["status"] = "already there"
            return status

        with open(os.path.join(person_folder, "_export_manifest.json")) as manifest_file:
            manifest = json.load(manifest_file)
        start, end = period_bounds(manifest, replayed_period)

        # LoopEval writes the trace under a temporary name, so an interrupted replay leaves
        # no file that looks finished.
        unfinished_trace_path = trace_path + ".unfinished"
        command = [LOOP_EVAL_BINARY, "simulate", "--data-dir", person_folder, "--start", start, "--end", end,
                   *SIMULATE_FLAGS, "--decision-times-csv", forced_path, "--trace-out", unfinished_trace_path]
        result = subprocess.run(command, capture_output=True, text=True)
        with open(trace_path.replace(".json", ".log"), "w") as log_file:
            log_file.write(result.stdout + result.stderr)
        if result.returncode != 0 or not os.path.exists(unfinished_trace_path):
            status["status"] = "failed"
            status["message"] = result.stderr.strip().splitlines()[-1][:300] if result.stderr.strip() else f"exit code {result.returncode}"
        else:
            os.replace(unfinished_trace_path, trace_path)
    except Exception as error:   # a person with a missing file is reported, not fatal
        status["status"] = "failed"
        status["message"] = f"{type(error).__name__}: {error}"[:300]
    status["seconds"] = round(time.time() - started, 1)
    return status


def run_replays(bundle_folder, output_folder, number_of_processes, replayed_period=DEFAULT_REPLAYED_PERIOD):
    """Replay every person under every strategy and write the status table."""
    started = time.time()
    os.makedirs(os.path.join(output_folder, "traces"), exist_ok=True)
    os.makedirs(os.path.join(output_folder, "forced_decision_times"), exist_ok=True)

    # Step 1: list the replays.
    person_folders = list_person_folders(bundle_folder)
    jobs = [(person_folder, strategy) for person_folder in person_folders for strategy in STRATEGIES]
    print(f"[1/2] {len(person_folders)} people, {len(jobs)} replays of period {replayed_period}, {number_of_processes} at a time", flush=True)

    # Step 2: run them. Each replay is its own LoopEval process, so threads are enough here.
    status_rows = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=number_of_processes) as executor:
        futures = [executor.submit(replay_one, person_folder, strategy, output_folder, replayed_period) for person_folder, strategy in jobs]
        for number_done, future in enumerate(concurrent.futures.as_completed(futures), start=1):
            status_rows.append(future.result())
            if number_done % 10 == 0 or number_done == len(jobs):
                print(f"[2/2] {number_done} of {len(jobs)} replays done ({time.time() - started:.0f} s)", flush=True)

    status_table = pd.DataFrame(status_rows).sort_values(["alias", "strategy"])
    status_table.to_csv(os.path.join(output_folder, "replay_status.csv"), index=False)
    print(status_table["status"].value_counts().to_string())
    return status_table


def main(argv=None):
    parser = argparse.ArgumentParser(description="Replay one period of every person under each dosing strategy.")
    parser.add_argument("bundle_folder", help="folder holding one LoopEval input folder per person")
    parser.add_argument("--output-folder", required=True, help="where traces and the status table are written (off the repository)")
    parser.add_argument("--processes", type=int, default=DEFAULT_PROCESSES, help="number of replays run at once")
    parser.add_argument("--period", choices=PERIODS, default=DEFAULT_REPLAYED_PERIOD,
                        help="the period replayed: seg1 (temporary basal, the default) or seg2 (automatic bolus)")
    arguments = parser.parse_args(argv)
    run_replays(arguments.bundle_folder, arguments.output_folder, arguments.processes, arguments.period)


if __name__ == "__main__":
    main()
