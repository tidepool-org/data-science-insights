"""Replay every person of a PLN-1008 export through LoopEval with and without the meal announcement (local).

Read:     a PLN-1008 export bundle (one LoopEval input folder per person, as written by
          export/export_loopeval_nma_cohort.py). Each person's manifest gives the two halves of
          the window (seg1 and seg2); together they are the window replayed.
Do:       for each person, run LoopEval's counterfactual replay of the stock algorithm over the
          whole window twice, both with the dosing strategy the person's Loop recorded at each
          cycle (the bundle's own decision_times.csv):
            announced     the carb entries and the person's own boluses as recorded
            unannounced   the carb entries hidden from the algorithm and the person's own boluses
                          dropped (LoopEval's --no-carb-entries --no-user-boluses), so the
                          algorithm alone answers the meals, which still raise glucose
Produce:  in the output folder
            traces/<alias>__announced.json, traces/<alias>__unannounced.json   LoopEval traces
            traces/<alias>__<arm>.log                                          LoopEval's own log
            replay_status.csv                                                  one row per replay

The traces are per-person data and are tens of megabytes each: keep the output folder off the
repository. A replay whose trace already exists is skipped, so an interrupted run can be started
again.

Run (house interpreter):
    /Users/mconn/miniconda3/envs/tidepool-data-science-simulator-dev/bin/python \\
        loopeval_export/replay_meal_announcement.py <bundle folder> --output-folder <folder> [--processes 6]
"""

import argparse
import concurrent.futures
import json
import os
import subprocess
import time

import pandas as pd

import replay_transition_strategies as transition_replay   # the binary, the shared flags, the folder listing

# =============================================================================
# Constants
# =============================================================================
# The two arms and the LoopEval flags each adds to the shared replay command.
ANNOUNCED = "announced"
UNANNOUNCED = "unannounced"
FLAGS_OF_ARM = {
    ANNOUNCED: [],
    UNANNOUNCED: ["--no-carb-entries", "--no-user-boluses"],
}
DEFAULT_PROCESSES = 6


def window_bounds(manifest):
    """The UTC instants that bound the window: the first day of the first half at 00:00 to the day after the last day of the second half at 00:00."""
    dates = manifest["segment_dates"]
    start = pd.Timestamp(dates["seg1_start"])
    end_exclusive = pd.Timestamp(dates["seg2_end"]) + pd.Timedelta(days=1)
    return start.strftime("%Y-%m-%dT%H:%M:%SZ"), end_exclusive.strftime("%Y-%m-%dT%H:%M:%SZ")


def replay_one(person_folder, arm, output_folder):
    """Run one replay. Returns a status row; never raises, so one failure does not stop the rest."""
    alias = os.path.basename(person_folder)
    trace_path = os.path.join(output_folder, "traces", f"{alias}__{arm}.json")
    status = {"alias": alias, "arm": arm, "status": "ok", "seconds": 0.0, "message": ""}
    started = time.time()
    try:
        if os.path.exists(trace_path):
            status["status"] = "already there"
            return status
        with open(os.path.join(person_folder, "_export_manifest.json")) as manifest_file:
            manifest = json.load(manifest_file)
        start, end = window_bounds(manifest)

        # LoopEval writes the trace under a temporary name, so an interrupted replay leaves no
        # file that looks finished. The person's own decision_times.csv is read from the folder.
        unfinished_trace_path = trace_path + ".unfinished"
        command = [transition_replay.LOOP_EVAL_BINARY, "simulate", "--data-dir", person_folder, "--start", start, "--end", end,
                   *transition_replay.SIMULATE_FLAGS, *FLAGS_OF_ARM[arm], "--trace-out", unfinished_trace_path]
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


def run_replays(bundle_folder, output_folder, number_of_processes, people_limit=None):
    """Replay every person under both arms and write the status table."""
    started = time.time()
    os.makedirs(os.path.join(output_folder, "traces"), exist_ok=True)

    # Step 1: list the replays.
    person_folders = transition_replay.list_person_folders(bundle_folder)
    if people_limit is not None:
        person_folders = person_folders[:people_limit]
    jobs = [(person_folder, arm) for person_folder in person_folders for arm in FLAGS_OF_ARM]
    print(f"[1/2] {len(person_folders)} people, {len(jobs)} replays of the whole window, {number_of_processes} at a time", flush=True)

    # Step 2: run them. Each replay is its own LoopEval process, so threads are enough here.
    status_rows = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=number_of_processes) as executor:
        futures = [executor.submit(replay_one, person_folder, arm, output_folder) for person_folder, arm in jobs]
        for number_done, future in enumerate(concurrent.futures.as_completed(futures), start=1):
            status_rows.append(future.result())
            if number_done % 10 == 0 or number_done == len(jobs):
                print(f"[2/2] {number_done} of {len(jobs)} replays done ({time.time() - started:.0f} s)", flush=True)

    status_table = pd.DataFrame(status_rows).sort_values(["alias", "arm"])
    status_table.to_csv(os.path.join(output_folder, "replay_status.csv"), index=False)
    print(status_table["status"].value_counts().to_string())
    return status_table


def main(argv=None):
    parser = argparse.ArgumentParser(description="Replay every person of a PLN-1008 export with and without the meal announcement.")
    parser.add_argument("bundle_folder", help="folder holding one LoopEval input folder per person")
    parser.add_argument("--output-folder", required=True, help="where traces and the status table are written (off the repository)")
    parser.add_argument("--processes", type=int, default=DEFAULT_PROCESSES, help="number of replays run at once")
    parser.add_argument("--people-limit", type=int, default=None, help="replay only the first N people (a trial)")
    arguments = parser.parse_args(argv)
    run_replays(arguments.bundle_folder, arguments.output_folder, arguments.processes, arguments.people_limit)


if __name__ == "__main__":
    main()
