"""Replay several controllers on the same people and compare them, person by person.

Read:     an export bundle of LoopEval input folders (one per person), or an invented
          person when --synthetic is given.
Do:       replay every arm in --arms on every person, score each arm, and take each
          arm's outcomes minus the reference arm's outcomes within each person.
Produce:  in the output folder
            traces/<alias>__<arm>.csv            one row per 5-minute step
            outcomes_by_person/<alias>.csv       one row per arm, written when a person is done
            outcomes.csv                         one row per person and arm
            people_failed.csv                    the people whose replay did not finish
            paired_differences__<arm>.csv        one row per person (arm minus reference)
            paired_summary__<arm>.csv            mean difference and bootstrap interval
            figures/                             one figure per person, one of differences

Each person of a bundle is replayed in a process of their own. The Swift library stops the
whole process when it meets an input it rejects, so this way a crash costs one person and
the others carry on. A person whose outcomes file already exists is skipped, so an
interrupted run can be started again.

Run:
    python run_comparison.py --synthetic --output-folder <folder>
    python run_comparison.py --bundle <bundle folder> --output-folder <folder> --processes 6
    python run_comparison.py --bundle <bundle folder> --output-folder <folder> --days-skipped 14   (second period only)

The output folder holds per-person data. Keep it out of the repository.
"""

import argparse
import concurrent.futures
import os
import subprocess
import sys
import time

import pandas as pd

from pyloopeval import loop_controller
from pyloopeval import person_data
from pyloopeval import plots
from pyloopeval import scoring
from pyloopeval import synthetic_person
from pyloopeval import toy_controllers
from pyloopeval.simulate import simulate_arm

# ---------------------------------------------------------------------------
# The arms. Each name maps to a function that builds the controller. To try a new
# algorithm, write a controller (see toy_controllers.py) and add a line here.
# ---------------------------------------------------------------------------
ARM_BUILDERS = {
    "loop_temp_basal": lambda: loop_controller.make_loop_controller("tempBasal"),
    "loop_automatic_bolus": lambda: loop_controller.make_loop_controller("automaticBolus"),
    "loop_automatic_bolus_sensitivity_x0.8": lambda: toy_controllers.make_loop_controller_with_scaled_sensitivity("automaticBolus", 0.8),
    "loop_automatic_bolus_sensitivity_x0.5": lambda: toy_controllers.make_loop_controller_with_scaled_sensitivity("automaticBolus", 0.5),
    "loop_automatic_bolus_half_bolus": lambda: toy_controllers.make_loop_controller_with_scaled_automatic_bolus("automaticBolus", 0.5),
    "proportional_basal": lambda: toy_controllers.make_proportional_basal_controller(0.01),
}

# The arms replayed when --arms is not given, and the arm the others are compared with.
DEFAULT_ARMS = ["loop_temp_basal", "loop_automatic_bolus"]
DEFAULT_REFERENCE_ARM = "loop_temp_basal"

# The figure of each person shows this many days from the start of the window.
DAYS_SHOWN_IN_PERSON_FIGURE = 2

# The outcome drawn in the figure of paired differences.
OUTCOME_SHOWN_IN_DIFFERENCE_FIGURE = "difference_percent_time_in_range_70_180"


def replay_one_person(person, arm_names, maximum_days, output_folder, days_skipped=None):
    """Replay every arm on one person. Writes the traces, a figure, and the person's outcomes file."""
    # The window can start later than the person's own (to replay the second period only) and
    # can be cut short. The days skipped stay in the record, so they warm up the replay.
    if days_skipped is not None:
        person.window_start = person.window_start + pd.Timedelta(days=days_skipped)
    if maximum_days is not None:
        person.window_end = min(person.window_end, person.window_start + pd.Timedelta(days=maximum_days))

    # Replay each arm and score it.
    outcome_rows = []
    traces_by_arm = {}
    for arm_name in arm_names:
        controller = ARM_BUILDERS[arm_name]()
        trace = simulate_arm(person, controller)
        trace.to_csv(os.path.join(output_folder, "traces", f"{person.alias}__{arm_name}.csv"), index=False)
        outcome_rows.append(scoring.score_arm(trace, person.alias, arm_name))
        traces_by_arm[arm_name] = trace

    # The record itself is scored beside the arms, from any one trace.
    first_trace = traces_by_arm[arm_names[0]]
    outcome_rows.append(scoring.score_recorded(first_trace, person.alias))

    # One figure of the first days of the window.
    figure_start = person.window_start
    figure_end = min(person.window_end, figure_start + pd.Timedelta(days=DAYS_SHOWN_IN_PERSON_FIGURE))
    plots.plot_person_arms(
        traces_by_arm,
        figure_start,
        figure_end,
        f"{person.alias}: first {DAYS_SHOWN_IN_PERSON_FIGURE} days of the window",
        os.path.join(output_folder, "figures", f"person__{person.alias}.png"),
    )

    # The outcomes file is written last: its presence says the person is finished.
    pd.DataFrame(outcome_rows).to_csv(person_outcomes_path(output_folder, person.alias), index=False)


def person_outcomes_path(output_folder, alias):
    return os.path.join(output_folder, "outcomes_by_person", f"{alias}.csv")


def replay_one_person_in_a_new_process(person_folder, arm_names, maximum_days, output_folder, days_skipped=None):
    """Start this script again for one person and wait for it. Returns a status row."""
    alias = os.path.basename(person_folder.rstrip("/"))
    if os.path.exists(person_outcomes_path(output_folder, alias)):
        return {"alias": alias, "status": "already there", "message": ""}
    command = [sys.executable, os.path.abspath(__file__), "--one-person-folder", person_folder,
               "--output-folder", output_folder, "--arms", ",".join(arm_names)]
    if maximum_days is not None:
        command += ["--maximum-days", str(maximum_days)]
    if days_skipped is not None:
        command += ["--days-skipped", str(days_skipped)]
    result = subprocess.run(command, capture_output=True, text=True, cwd=os.path.dirname(os.path.abspath(__file__)))
    if result.returncode == 0 and os.path.exists(person_outcomes_path(output_folder, alias)):
        return {"alias": alias, "status": "ok", "message": ""}
    error_lines = result.stderr.strip().splitlines()
    last_error_line = error_lines[-1][:300] if error_lines else ""
    return {"alias": alias, "status": "failed", "message": f"exit code {result.returncode}: {last_error_line}"}


def make_output_folders(output_folder):
    for folder_name in ["traces", "figures", "outcomes_by_person"]:
        os.makedirs(os.path.join(output_folder, folder_name), exist_ok=True)


def run_comparison(bundle_folder, use_synthetic_person, arm_names, reference_arm_name, output_folder, maximum_days, people_limit, number_of_processes,
                   days_skipped=None):
    """Replay the arms on every person and write the comparison tables and figures."""
    started = time.time()
    for arm_name in arm_names:
        if arm_name not in ARM_BUILDERS:
            raise ValueError(f"Unknown arm {arm_name!r}. Known arms: {sorted(ARM_BUILDERS)}")
    if reference_arm_name not in arm_names:
        raise ValueError(f"The reference arm {reference_arm_name!r} must be one of the arms replayed.")
    make_output_folders(output_folder)

    # Step 1 and 2: list the people and replay them.
    status_rows = []
    if use_synthetic_person:
        print(f"[1/4] one invented person, arms: {', '.join(arm_names)}", flush=True)
        replay_one_person(synthetic_person.make_synthetic_person(), arm_names, maximum_days, output_folder, days_skipped)
        print(f"[2/4] replayed the invented person ({time.time() - started:.0f} s)", flush=True)
    else:
        person_folders = person_data.list_person_folders(bundle_folder)
        if people_limit is not None:
            person_folders = person_folders[:people_limit]
        print(f"[1/4] {len(person_folders)} people, arms: {', '.join(arm_names)}, {number_of_processes} at a time", flush=True)

        # Each person is a process of their own, started from a thread that waits for it.
        with concurrent.futures.ThreadPoolExecutor(max_workers=number_of_processes) as executor:
            futures = [executor.submit(replay_one_person_in_a_new_process, person_folder, arm_names, maximum_days, output_folder, days_skipped)
                       for person_folder in person_folders]
            for person_number, future in enumerate(concurrent.futures.as_completed(futures), start=1):
                status_rows.append(future.result())
                print(f"[2/4] {person_number} of {len(person_folders)} people done ({time.time() - started:.0f} s)", flush=True)

    status = pd.DataFrame(status_rows, columns=["alias", "status", "message"])
    failed = status[status["status"] == "failed"]
    failed.to_csv(os.path.join(output_folder, "people_failed.csv"), index=False)
    if len(failed) > 0:
        print(f"      {len(failed)} people failed; see people_failed.csv")

    # Step 3: the outcome table, and each arm against the reference within each person.
    outcome_files = sorted(os.listdir(os.path.join(output_folder, "outcomes_by_person")))
    outcome_tables = [pd.read_csv(os.path.join(output_folder, "outcomes_by_person", name)) for name in outcome_files]
    outcomes = pd.concat(outcome_tables, ignore_index=True).sort_values(["alias", "arm"]).reset_index(drop=True)
    outcomes.to_csv(os.path.join(output_folder, "outcomes.csv"), index=False)
    print(f"[3/4] wrote outcomes.csv ({len(outcomes)} rows)")

    for arm_name in list(arm_names) + ["recorded"]:
        if arm_name == reference_arm_name:
            continue
        differences = scoring.paired_differences(outcomes, arm_name, reference_arm_name)
        differences.to_csv(os.path.join(output_folder, f"paired_differences__{arm_name}.csv"), index=False)
        summary = scoring.summarize_paired_differences(differences)
        summary.to_csv(os.path.join(output_folder, f"paired_summary__{arm_name}.csv"), index=False)
        plots.plot_paired_differences(
            differences,
            OUTCOME_SHOWN_IN_DIFFERENCE_FIGURE,
            f"{arm_name} minus {reference_arm_name}: time in range 70-180 mg/dL (percentage points)",
            os.path.join(output_folder, "figures", f"paired_differences__{arm_name}.png"),
        )
        print(f"\n{arm_name} minus {reference_arm_name}:")
        print(summary.to_string(index=False))

    print(f"\n[4/4] done in {time.time() - started:.0f} s. Output: {output_folder}")
    return outcomes


def main():
    parser = argparse.ArgumentParser(description="Replay controllers on recorded data and compare them within each person.")
    parser.add_argument("--bundle", help="folder holding one LoopEval input folder per person")
    parser.add_argument("--synthetic", action="store_true", help="use one invented person instead of a bundle")
    parser.add_argument("--one-person-folder", help="replay this one person only and stop (how the bundle run starts each person)")
    parser.add_argument("--output-folder", required=True, help="where traces, tables, and figures are written (keep it out of the repository)")
    parser.add_argument("--arms", default=",".join(DEFAULT_ARMS), help=f"comma-separated arm names from: {', '.join(ARM_BUILDERS)}")
    parser.add_argument("--reference-arm", default=DEFAULT_REFERENCE_ARM, help="the arm the others are compared with")
    parser.add_argument("--maximum-days", type=float, default=None, help="replay only this many days from the start of each window")
    parser.add_argument("--days-skipped", type=float, default=None,
                        help="start each replay this many days after the start of the window (14 replays the second period of a transition bundle)")
    parser.add_argument("--people-limit", type=int, default=None, help="replay only the first N people of the bundle")
    parser.add_argument("--processes", type=int, default=1, help="number of people replayed at once")
    arguments = parser.parse_args()
    arm_names = arguments.arms.split(",")

    # One person only: the mode each person of a bundle run is started in.
    if arguments.one_person_folder:
        make_output_folders(arguments.output_folder)
        person = person_data.load_person(arguments.one_person_folder)
        replay_one_person(person, arm_names, arguments.maximum_days, arguments.output_folder, arguments.days_skipped)
        return

    if not arguments.synthetic and not arguments.bundle:
        parser.error("Give --bundle <folder> or --synthetic.")

    run_comparison(
        bundle_folder=arguments.bundle,
        use_synthetic_person=arguments.synthetic,
        arm_names=arm_names,
        reference_arm_name=arguments.reference_arm,
        output_folder=arguments.output_folder,
        maximum_days=arguments.maximum_days,
        people_limit=arguments.people_limit,
        number_of_processes=arguments.processes,
        days_skipped=arguments.days_skipped,
    )


if __name__ == "__main__":
    main()
