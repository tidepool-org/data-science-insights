"""Where the time goes in the PLN-1008 analysis 8.1 on Databricks: a stage timer.

The production run of 2026-11-17 spent tens of minutes per cohort in a stretch of
analysis 8.1 that takes under two minutes on a laptop with a frame of the same size, and
the analysis prints nothing between its first table and its last line, so the run's own
log cannot say which stage is slow. This file runs the same stages on the same rows, one
at a time, and prints each stage's seconds as it ends.

It reads the cohort table and calls the analysis's own functions. It writes nothing into
analysis/outputs/, so it can run in a second tab while a production run is going. Its
only files are one small table and one figure, each written twice (to the driver's
temporary folder and to outputs/run_times/stage_probe/ in the Workspace) to time a
Workspace write against a local one.

Four things are printed:
  1. the machine: processors granted, memory limit, library versions, numerical threads,
     whether a debugger or profiler is tracing Python, and three fixed benchmarks whose
     laptop times are given beside them;
  2. the rows: the pull, the cohort selection, the frame's size in memory, and each column's
     type with the Python type of its values where pandas holds them as objects;
  3. the stages of analysis 8.1 for one cohort, in the analysis's order;
  4. the table stages again on the same rows after a round trip through a CSV file, the
     form the laptop reads (2026-12-07). The column types that the round trip changes are
     printed. When the second pass is fast and the first slow, the cause is the column types
     Spark hands to pandas; when both are slow, it is the machine, and section 1 says how.

Without a Spark session (on the laptop) the rows come from the snapshot, so the same file
gives the laptop's times on the same code:
  python production_runs/time_nma_8_1_stages.py

Run (Databricks Run button, in its own tab; about the time of one cohort of analysis 8.1,
which was 20 to 30 minutes in the runs of 2026-11-17 and 2026-12-05):
  production_runs/time_nma_8_1_stages.py
"""

import importlib.util
import os
import platform
import resource
import sys
import tempfile
import threading
import time

COHORT = "adult"
# True runs the machine description, the benchmarks, and section 5 only (the windowed match timed
# step by step), about the time of one windowed table on Databricks; False runs every section.
# 2026-12-07: True, since sections 3 and 4 have been run on Databricks.
RUN_ONLY_THE_WINDOWED_MATCH_STEPS = True
ANALYSIS_FILENAME = "analysis_nma_8-1_glycemic_outcomes_vs_carb_entry.py"
PROBE_FOLDER_NAME = "stage_probe"

# The three benchmarks' sizes, and the seconds each took on the laptop that timed the
# stages locally (2026-11-17), so a Databricks figure reads as a multiple of a known one.
PYTHON_LOOP_ITERATIONS = 50_000_000
ARRAY_SORT_LENGTH = 30_000_000
SMALL_SOLVE_REPEATS = 300_000
SMALL_SOLVE_SIZE = 4
LAPTOP_SECONDS = {"python_loop": 1.2, "array_sort": 2.3, "small_solves": 1.2}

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


def say(line=""):
    """Print at once, so a slow stage is preceded by everything that came before it."""
    print(line, flush=True)


def timed(label, call):
    """Run one stage, print its seconds and the process's peak memory, and return its result."""
    start = time.monotonic()
    try:
        result, note = call(), ""
    except Exception as error:  # noqa: BLE001  (a failed stage must not hide the stages after it)
        result, note = None, f"   FAILED: {type(error).__name__}: {str(error)[:160]}"
    say(f"{time.monotonic() - start:9.1f} s   {label}   [peak memory {peak_memory_gigabytes():.1f} GB]{note}")
    return result


def peak_memory_gigabytes():
    """The process's peak resident memory (Linux reports kilobytes, macOS bytes)."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (1024 ** 3 if platform.system() == "Darwin" else 1024 ** 2)


def read_first_line(path):
    try:
        with open(path) as handle:
            return handle.readline().strip()
    except OSError:
        return None


def describe_machine():
    """Processors, memory limit, versions, numerical threads, and tracing."""
    import matplotlib
    import numpy
    import pandas
    import scipy

    say("--- the machine ---")
    say(f"python {platform.python_version()}, pandas {pandas.__version__}, numpy {numpy.__version__}, "
        f"scipy {scipy.__version__}, matplotlib {matplotlib.__version__} (backend {matplotlib.get_backend()})")
    granted = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
    say(f"processors: {os.cpu_count()} visible, {granted} this process may use")
    say(f"container processor limit (cpu.max): {read_first_line('/sys/fs/cgroup/cpu.max')}; "
        f"memory limit (memory.max): {read_first_line('/sys/fs/cgroup/memory.max')}")
    say("thread settings: " + ", ".join(
        f"{name}={os.environ.get(name)}" for name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS")))
    try:
        from threadpoolctl import threadpool_info
        for pool in threadpool_info():
            say(f"numerical library: {pool.get('user_api')} / {pool.get('internal_api')}, "
                f"{pool.get('num_threads')} thread(s), {pool.get('threading_layer', '')}")
    except Exception as error:  # noqa: BLE001
        say(f"numerical library threads: not readable ({type(error).__name__})")
    tools = []
    if hasattr(sys, "monitoring"):
        tools = [f"{tool_id}:{sys.monitoring.get_tool(tool_id)}" for tool_id in range(6) if sys.monitoring.get_tool(tool_id)]
    say(f"tracing: sys.gettrace()={sys.gettrace()!r}, threading.gettrace()={threading.gettrace()!r}, "
        f"sys.getprofile()={sys.getprofile()!r}, monitoring tools={tools or 'none'}")
    say(f"debugger modules loaded: {sorted(name for name in sys.modules if name.split('.')[0] in ('pydevd', 'debugpy', '_pydevd_bundle'))[:4] or 'none'}")


def run_benchmarks():
    """Three fixed pieces of work: a Python loop, one large array sort, many small solves."""
    import numpy

    say("--- three fixed benchmarks (laptop seconds in brackets) ---")

    def python_loop():
        total = 0
        for value in range(PYTHON_LOOP_ITERATIONS):
            total += value % 7
        return total

    def array_sort():
        return numpy.sort(numpy.random.default_rng(0).random(ARRAY_SORT_LENGTH))

    def small_solves():
        generator = numpy.random.default_rng(0)
        matrix = generator.random((SMALL_SOLVE_SIZE, SMALL_SOLVE_SIZE)) + SMALL_SOLVE_SIZE * numpy.eye(SMALL_SOLVE_SIZE)
        vector = generator.random(SMALL_SOLVE_SIZE)
        for _ in range(SMALL_SOLVE_REPEATS):
            numpy.linalg.solve(matrix, vector)
            numpy.linalg.slogdet(matrix)

    for name, call in (("python_loop", python_loop), ("array_sort", array_sort), ("small_solves", small_solves)):
        timed(f"{name} [laptop: {LAPTOP_SECONDS[name]} s]", call)


def load_analysis():
    """The analysis module, loaded by path (its file name carries hyphens)."""
    spec = importlib.util.spec_from_file_location(
        "stage_probe_analysis_8_1", os.path.join(_ANALYSIS_DIR, ANALYSIS_FILENAME))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def describe_columns(frame, heading):
    """Each column's pandas type; for an object column, the Python types of its values."""
    say(heading)
    for column in frame.columns:
        dtype = str(frame[column].dtype)
        if dtype == "object":
            kinds = sorted({type(value).__name__ for value in frame[column].dropna().head(1000)})
            dtype += f" of {'/'.join(kinds) or 'nothing'}"
        say(f"    {column}: {dtype}")


def table_stages(analysis, statistics, data_loading, cohort_days):
    """The analysis's table stages, in its order. Returns the contrasts table."""
    high_announcement = [(data_loading.HIGH_MA_FLAG, data_loading.HIGH_MA_LABEL)]
    contrasts = timed("contrasts_table (the table the analysis prints)",
                      lambda: analysis.contrasts_table(cohort_days, statistics))
    for label, call in (
        ("create_sample_information", lambda: analysis.create_sample_information(cohort_days)),
        ("create_sex_missingness_sensitivity", lambda: analysis.create_sex_missingness_sensitivity(cohort_days)),
        ("create_nma_day_frequency", lambda: analysis.create_nma_day_frequency(cohort_days)),
        ("create_table_8_1a", lambda: analysis.create_table_8_1a(cohort_days)),
        ("create_table_8_1b (the mixed models and their bootstrap companion)",
         lambda: analysis.create_table_8_1b(cohort_days, statistics)),
        ("create_table_8_1c", lambda: analysis.create_table_8_1c(cohort_days)),
        ("create_windowed_contrast_table", lambda: analysis.create_windowed_contrast_table(cohort_days, statistics)),
        ("create_windowed_match_feasibility", lambda: analysis.create_windowed_match_feasibility(cohort_days)),
        ("create_table_8_1b, high-announcement arm",
         lambda: analysis.create_table_8_1b(cohort_days, statistics, classifications=high_announcement)),
        ("create_windowed_contrast_table, high-announcement arm",
         lambda: analysis.create_windowed_contrast_table(cohort_days, statistics, classifications=high_announcement)),
    ):
        timed(label, call)
    return contrasts


def load_day_level(spark, data_loading):
    """The prepared cohort table: pulled from Spark, or read from the snapshot without a session."""
    if spark is not None:
        return data_loading.load_nma_day_level(spark)
    import pandas as pd
    path = data_loading.nma_snapshot_csv()
    say(f"no Spark session: the rows are read from the snapshot {path}")
    return data_loading.prepare_nma_day_level(pd.read_csv(path, low_memory=False), label=os.path.basename(path))


def round_trip_through_csv(frame):
    """The frame written to a CSV file and read back, as the laptop reads the snapshot."""
    import pandas as pd
    with tempfile.TemporaryDirectory() as folder:
        path = os.path.join(folder, "round_trip.csv")
        frame.to_csv(path, index=False)
        return pd.read_csv(path, low_memory=False)


def time_stages(spark):
    """The pull, the cohort selection, each stage of analysis 8.1 for COHORT, and the table
    stages again after a round trip through a CSV file."""
    import matplotlib.pyplot as plt
    from utils import data_loading, statistics

    analysis = load_analysis()
    say(f"--- the rows (cohort {COHORT!r}) ---")
    day_level = timed("pull the cohort table and prepare it (load_nma_day_level, or the snapshot)",
                      lambda: load_day_level(spark, data_loading))
    cohort_days = timed("select the cohort and restrict the comparator",
                        lambda: data_loading.restrict_nma_comparator(
                            data_loading.select_nma_cohort(day_level, cohort=COHORT)))
    say(f"frame: {len(cohort_days)} rows x {cohort_days.shape[1]} columns, index {type(cohort_days.index).__name__}")
    timed("measure the frame's memory",
          lambda: say(f"frame memory: {cohort_days.memory_usage(deep=True).sum() / 1024 ** 3:.2f} GB"))
    describe_columns(cohort_days, "column types as the analysis receives them:")

    say("--- the stages of analysis 8.1, in its order (laptop total: about 100 s) ---")
    contrasts = table_stages(analysis, statistics, data_loading, cohort_days)

    say("--- the figures, built and not saved ---")
    stacked_bar = timed("make_stacked_bar", lambda: analysis.make_stacked_bar(cohort_days))
    for label, call in (
        ("make_violin_grids", lambda: analysis.make_violin_grids(cohort_days)),
        ("make_paired_delta_grids", lambda: analysis.make_paired_delta_grids(cohort_days)),
        ("make_windowed_stacked_bar", lambda: analysis.make_windowed_stacked_bar(cohort_days)),
        ("make_windowed_violin_grids", lambda: analysis.make_windowed_violin_grids(cohort_days)),
        ("make_windowed_delta_grids", lambda: analysis.make_windowed_delta_grids(cohort_days)),
    ):
        timed(label, call)
        for number in plt.get_fignums():
            if stacked_bar is None or number != stacked_bar.number:
                plt.close(number)

    say("--- one table and one figure written twice: a local folder, then the Workspace ---")
    workspace_folder = os.path.join(_FDA_ROOT, "outputs", "run_times", PROBE_FOLDER_NAME)
    os.makedirs(workspace_folder, exist_ok=True)
    for place, folder in (("local temporary folder", tempfile.mkdtemp()), ("Workspace folder", workspace_folder)):
        if contrasts is not None:
            timed(f"write the table as CSV to the {place}",
                  lambda: contrasts.to_csv(os.path.join(folder, "probe_table.csv"), index=False))
        if stacked_bar is not None:
            timed(f"save the figure as PNG to the {place}",
                  lambda: stacked_bar.savefig(os.path.join(folder, "probe_figure.png"), dpi=150))
    plt.close("all")

    say("--- the table stages again, on the same rows after a round trip through a CSV file ---")
    read_back = timed("write the rows to a CSV file and read them back", lambda: round_trip_through_csv(cohort_days))
    if read_back is None:
        return
    changed = [column for column in cohort_days.columns
               if column in read_back.columns and str(cohort_days[column].dtype) != str(read_back[column].dtype)]
    say(f"column types the round trip changes: {len(changed)}")
    for column in changed:
        say(f"    {column}: {cohort_days[column].dtype} -> {read_back[column].dtype}")
    table_stages(analysis, statistics, data_loading, read_back)


def describe_frame(frame, heading):
    """What pandas holds beneath the frame: the index, the storage blocks, and the options that
    change how a selection copies (2026-12-07)."""
    import pandas as pd
    index = frame.index
    say(heading)
    say(f"    index: {type(index).__name__} of {index.dtype}, unique {index.is_unique}, "
        f"increasing {index.is_monotonic_increasing}")
    say(f"    storage blocks: {frame._mgr.nblocks}")
    # Spark Connect's toPandas puts its metrics here; utils.spark_frames.to_pandas empties it (2026-12-07)
    say(f"    attrs keys: {sorted(frame.attrs) if frame.attrs else 'none'}")
    for option in ("mode.copy_on_write", "future.infer_string"):
        try:
            say(f"    pandas option {option}: {pd.get_option(option)}")
        except Exception as error:  # an option this pandas does not have
            say(f"    pandas option {option}: not available ({type(error).__name__})")


def time_inside_windowed_match(data_loading, frame, nma_flag, comparator_flag, endpoints, label):
    """The steps of data_loading.windowed_matched_means, one at a time, with each step's seconds
    summed over the users (2026-12-07). The windowed stages were about 100 times slower on
    Databricks than on the laptop while every other stage was 1.5 to 3 times slower; this says
    which step holds the time. The copy below is the function's own code with timers around its
    steps, and its result is checked against the function's. One variant is timed beside it: the
    index lookup done by position, from the group's row numbers, in place of by label."""
    import numpy as np
    import pandas as pd
    half = data_loading.NMA_WINDOW_HALF
    columns = [entry[0] if isinstance(entry, (tuple, list)) else entry for entry in endpoints]
    seconds = {name: 0.0 for name in ("group the rows by user, and take each user's rows",
                                      "flag tests on the user's rows",
                                      "look up the user's day numbers by index label",
                                      "the same lookup by position (variant, not used)",
                                      "window search (searchsorted)",
                                      "endpoint values and window means")}

    def clock(name, start):
        seconds[name] += time.perf_counter() - start

    start = time.perf_counter()
    day_numbers = (pd.to_datetime(frame["local_day"]) - pd.Timestamp("2000-01-01")).dt.days
    say(f"{time.perf_counter() - start:9.1f} s   {label}: day numbers from local_day (once)")
    day_number_array = day_numbers.to_numpy()
    rows, users = [], 0
    start = time.perf_counter()
    groups = frame.groupby("_userId")
    positions_of = groups.indices                    # the row numbers of each user's rows
    clock("group the rows by user, and take each user's rows", start)
    iterator = iter(groups)
    while True:
        start = time.perf_counter()
        try:
            user, sub = next(iterator)
        except StopIteration:
            clock("group the rows by user, and take each user's rows", start)
            break
        clock("group the rows by user, and take each user's rows", start)
        users += 1
        start = time.perf_counter()
        nma = (sub[nma_flag] == True).to_numpy()   # noqa: E712
        comparator = ((sub[comparator_flag] == True) & (sub[nma_flag] == False)).to_numpy()   # noqa: E712
        clock("flag tests on the user's rows", start)
        if nma.sum() == 0 or comparator.sum() == 0:
            continue
        start = time.perf_counter()
        by_label = day_numbers.loc[sub.index].to_numpy()
        clock("look up the user's day numbers by index label", start)
        start = time.perf_counter()
        by_position = day_number_array[positions_of[user]]
        clock("the same lookup by position (variant, not used)", start)
        assert np.array_equal(by_label, by_position), f"{label}: the two lookups differ for one user"
        start = time.perf_counter()
        nma_positions, comparator_positions = np.where(nma)[0], np.where(comparator)[0]
        nma_days, comparator_days = by_label[nma_positions], by_label[comparator_positions]
        order = np.argsort(comparator_days)
        sorted_days = comparator_days[order]
        low = np.searchsorted(sorted_days, nma_days - half, side="left")
        high = np.searchsorted(sorted_days, nma_days + half, side="right")
        count = high - low
        keep = count > 0
        clock("window search (searchsorted)", start)
        if not keep.any():
            continue
        start = time.perf_counter()
        record = {"_userId": sub["_userId"].iloc[0]}
        for column in columns:
            values = sub[column].to_numpy()[comparator_positions][order].astype(float)
            prefix = np.concatenate([[0.0], np.cumsum(values)])
            local = (prefix[high] - prefix[low]) / np.where(count > 0, count, 1)
            nma_values = sub[column].to_numpy()[nma_positions].astype(float)
            record[f"{column}__nma"] = np.nanmean(nma_values[keep])
            record[f"{column}__cmp"] = np.nanmean(local[keep])
        rows.append(record)
        clock("endpoint values and window means", start)
    for name, value in seconds.items():
        say(f"{value:9.1f} s   {label}: {name}, summed over {users} users")
    reference, _ = data_loading.windowed_matched_means(frame, nma_flag, comparator_flag, endpoints)
    copy = pd.DataFrame(rows)
    same = (len(copy) == len(reference)
            and np.allclose(copy.drop(columns="_userId").to_numpy(dtype=float),
                            reference[copy.columns].drop(columns="_userId").to_numpy(dtype=float),
                            equal_nan=True))
    say(f"    the timed copy gives the function's result: {same}")


def time_windowed_match_steps(spark):
    """Section 5: the frame described, and the windowed match timed step by step on the rows the
    analysis receives (the pull, the cohort selection, the comparator restriction)."""
    from utils import data_loading
    analysis = load_analysis()
    say(f"--- inside the windowed match (cohort {COHORT!r}, the headline classification) ---")
    day_level = load_day_level(spark, data_loading)
    cohort_days = data_loading.restrict_nma_comparator(data_loading.select_nma_cohort(day_level, cohort=COHORT))
    describe_frame(cohort_days, "the frame the analysis receives:")
    time_inside_windowed_match(data_loading, cohort_days, analysis.CLASSIFICATIONS[1][0],
                               data_loading.COMPARATOR_FLAG, analysis.NMA_ENDPOINTS, "as received")
    # The same rows after a round trip through a CSV file: fast here and slow above means the
    # frame Spark hands over is the cause; slow in both means the machine is.
    read_back = timed("write the rows to a CSV file and read them back", lambda: round_trip_through_csv(cohort_days))
    if read_back is not None:
        describe_frame(read_back, "the frame after the round trip:")
        time_inside_windowed_match(data_loading, read_back, analysis.CLASSIFICATIONS[1][0],
                                   data_loading.COMPARATOR_FLAG, analysis.NMA_ENDPOINTS, "after the round trip")


def main(spark=None):
    started = time.monotonic()
    describe_machine()
    run_benchmarks()
    if RUN_ONLY_THE_WINDOWED_MATCH_STEPS:
        time_windowed_match_steps(spark)
        say(f"--- done in {time.monotonic() - started:.0f} s ---")
        return
    time_stages(spark)
    time_windowed_match_steps(spark)
    say(f"--- done in {time.monotonic() - started:.0f} s ---")


if __name__ == "__main__":
    main(globals().get("spark"))
