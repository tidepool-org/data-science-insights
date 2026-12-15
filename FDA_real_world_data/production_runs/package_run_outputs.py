"""One folder and one download for the results of a production run.

The analysis results sit beside folders that are not results of the run at hand
(the previous run, earlier stagings, exploratory exports), and in two places:
an analysis writes to `outputs/` under the folder it is run from, which is
production_runs/ for the production driver on Databricks and analysis/ for a
local run or an analysis run by itself, and the no-meal-announcement analyses
always write under analysis/outputs/nma/. This script gathers the results into
one folder, FDA_real_world_data/outputs/run_package/, as zip files to download.

What is read, from each folder of RESULTS_FOLDERS:
  analysis_*/ and cohort_*/        the PLN-1001 and interactive-review results,
                                   every window build and durability build
  nma/analysis_*/                  the no-meal-announcement results
  exercise/analysis_*/             the exercise presets results (2026-12-08)
  nma/csv_to_figure_map.csv        when present
and the run manifests, outputs/run_times/run_times.csv, and the run log (outputs/run_log/). Where a result folder
is in more than one place, the copy with the latest change is taken, and the
index says where each folder came from and when it last changed.

What is done:
  1. Every file of those folders with a results extension (RESULT_EXTENSIONS) is
     taken. A CSV file whose header has a column that looks like an identifier
     (IDENTIFIER_COLUMN) is left out and named in the index: a user id or a
     partner's participant id does not leave Databricks in this package.
  2. The files of each sensitivity analysis of the Test Methods are found by the
     patterns in SENSITIVITY_ANALYSES.
  3. An index is written: each folder with its file count and latest change, each
     sensitivity analysis with the files found for it, and every file left out.
  4. Each zip is written in parts when it would be larger than PART_LIMIT_BYTES
     (2026-12-14, MC: "do the split"). The Workspace export, the way a run's zips are
     downloaded from a laptop, refuses a file over 50 MiB. Each part is a zip of its
     own: it holds INDEX.md and whole files under the paths one zip would give them,
     so the parts unzipped into one folder give the folder one zip would. A zip that
     fits in one part keeps its single name.

What is produced, in outputs/run_package/ (owned and wiped by this script):
  analysis_results_<time>.zip      THE FILE TO DOWNLOAD FOR THE REPORTS: every result
                                   file, in its folder, with INDEX.md; in parts
                                   analysis_results_<time>_partNNofMM.zip when large
  sensitivity_results_<time>.zip   the files of the sensitivity analyses only, one
                                   folder per sensitivity analysis, with INDEX.md;
                                   in parts the same way
  analysis_bundle_<time>.zip       the analysis bundle (the staged tables with ids
                                   as aliases, export_analysis_bundle.py), when it
                                   has been written; in parts the same way
  INDEX.md                         the index, to read without opening a zip, closed by
                                   a table of every zip and part with its files and size

The three snapshots of the meal-announcement cohort table (outputs/nma/*.csv.gz)
are compressed already and are large; the index names them and they are
downloaded as they are.

Run on Databricks (the Run button) after the production analyses, or locally:
  python production_runs/package_run_outputs.py
"""

import csv
import datetime as dt
import fnmatch
import os
import re
import shutil
import sys
import tempfile
import zipfile
import zlib

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _HERE = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/production_runs"
_FDA_ROOT = os.path.dirname(_HERE)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import run_log  # noqa: E402

# Where results are written, by path from FDA_real_world_data (see the docstring).
RESULTS_FOLDERS = [os.path.join("production_runs", "outputs"), os.path.join("analysis", "outputs")]
PACKAGE_FOLDER = os.path.join(_FDA_ROOT, "outputs", "run_package")
BUNDLE_FOLDER = os.path.join(_FDA_ROOT, "outputs", "analysis_bundle")
SNAPSHOT_FOLDER = os.path.join(_FDA_ROOT, "outputs", "nma")
NMA_FOLDER = "nma"
EXERCISE_FOLDER = "exercise"
# Folders whose result folders sit one level down: nma/analysis_*/ and exercise/analysis_*/.
NESTED_RESULT_FOLDERS = (NMA_FOLDER, EXERCISE_FOLDER)
# A folder of results: an analysis or a cohort flow, with any build suffix.
RESULT_FOLDER_NAME = re.compile(r"^(analysis|cohort)_")
RESULT_EXTENSIONS = (".csv", ".png", ".json", ".md", ".txt")
# Single files taken beside the result folders, by path from RESULTS_FOLDER.
SINGLE_RESULT_FILES = [os.path.join(NMA_FOLDER, "csv_to_figure_map.csv")]
# The records of the run, by path from FDA_real_world_data; each is taken when present.
RUN_RECORD_FILES = [
    os.path.join("outputs", "run_manifest.json"),
    os.path.join("production_runs", "outputs", "run_manifest.json"),
    os.path.join("analysis", "outputs", "run_manifest_local_bundle.json"),
    os.path.join("analysis", "outputs", "run_manifest_local_nma.json"),
    os.path.join("outputs", "run_times", "run_times.csv"),
    # the console text and the warnings of the run in progress (run_log.py)
] + run_log.LOG_FILES
# A column that names a person: a user id, a partner's participant id, or an alias of either.
IDENTIFIER_COLUMN = re.compile(r"(^|_)(user_?id|userid|pt_?id|ptid|participant_?id|alias)($|_)", re.IGNORECASE)
SNAPSHOT_PATTERN = "*.csv.gz"
INDEX_NAME = "INDEX.md"
SENSITIVITY_FOLDER = "sensitivity"
TIME_FORMAT = "%Y-%m-%dT%H%M%SZ"

# The largest file the Workspace export (`databricks workspace export`) takes: 50 MiB, seen on
# 2026-12-14 when it refused the 385 MB results zip ("exceeded max size (52428800 bytes)").
WORKSPACE_EXPORT_LIMIT_BYTES = 50 * 1024 * 1024
# The size a part of a zip is kept under, with room below the export's limit.
PART_LIMIT_BYTES = 45 * 1024 * 1024
# The bytes a zip spends on one entry beyond its compressed data and its name, counted twice for
# the name: the local header (30) and the central directory record (46), rounded up for extras.
ENTRY_OVERHEAD_BYTES = 160
# The bytes that close a zip (the end of central directory records, zip64 ones included).
END_OF_ZIP_BYTES = 100

# The sensitivity analyses of the Test Methods, in its order: (folder name in the
# sensitivity zip, title, patterns of paths from RESULTS_FOLDER).
SENSITIVITY_ANALYSES = [
    ("01_segment_quality_filter", "Segment Quality Filter",
     ["cohort_6_3*/*", "analysis_8_1/*", "analysis_8_1_box*/*", "analysis_8_1_across_segment_quality_filters_comparison/*"]),
    ("02_durability_dosing_coverage", "Dosing Data Coverage in the Durability Analysis",
     ["analysis_8_7/*", "analysis_8_7_cov*/*"]),
    ("03_temporally_matched_comparator", "Temporally Matched Comparator",
     ["nma/analysis_8_1/*/*12_1*"]),
    ("04_total_daily_insulin_reference", "Reference for Total Daily Insulin",
     ["nma/analysis_8_3/*/*"]),
    ("05_missing_biological_sex", "Missing Biological Sex",
     ["analysis_8_5/*8_5d*", "nma/analysis_8_1/*/sex_missingness_sensitivity.csv"]),
    ("06_day_boundary", "Day Boundary",
     ["nma/analysis_11_6/*/*"]),
    ("07_daily_glucose_coverage", "Glucose Data Coverage on Each Day of the Window",
     ["analysis_8_1_daily_coverage/*", "analysis_8_1_daily_glucose_coverage_comparison/*",
      "analysis_8_1/table_8_1a_*parametric.csv"]),
    ("08_durability_loop_version", "Loop Version in the Durability Analysis",
     ["analysis_8_7_allversions/*", "analysis_8_7/table_8_7a_*"]),
    ("09_presets_matched_on_name_and_parameters", "Presets Matched on Name and Parameters",
     ["analysis_8_2/*by_config*", "analysis_8_2/table_8_2[bc]_*parametric.csv"]),
    ("10_time_zone_in_the_mitigation_check", "Time Zone in the Mitigation Check",
     ["analysis_ir_2/table_ir2[bcd]*"]),
    ("11_pump_settings_criterion", "Pump Settings Criterion of the Transition Window",
     ["analysis_8_1_no_settings_criterion/*", "analysis_8_1_settings_record_required/*", "analysis_8_1_pump_settings_comparison/*",
      "analysis_8_1/table_8_1a_*parametric.csv", "analysis_8_1/table_8_1_settings_status.csv"]),
]


def identifier_columns(csv_path):
    """The header columns of a CSV file that look like an identifier; an unreadable header counts as one."""
    try:
        with open(csv_path, encoding="utf-8-sig", errors="replace", newline="") as handle:
            header = next(csv.reader(handle), [])
    except OSError as error:
        return [f"unreadable header ({type(error).__name__})"]
    return [column for column in header if IDENTIFIER_COLUMN.search(column.strip())]


def result_folders(results_folder):
    """The folders of results, by path from `results_folder`, and the other folders found there."""
    taken, others = [], []
    for name in sorted(os.listdir(results_folder)):
        if not os.path.isdir(os.path.join(results_folder, name)):
            continue
        if RESULT_FOLDER_NAME.match(name):
            taken.append(name)
        elif name in NESTED_RESULT_FOLDERS:
            for inner in sorted(os.listdir(os.path.join(results_folder, name))):
                if os.path.isdir(os.path.join(results_folder, name, inner)):
                    (taken if RESULT_FOLDER_NAME.match(inner) else others).append(os.path.join(name, inner))
        else:
            others.append(name)
    return taken, others


def merge_results(fda_root, scratch_folder, results_folders=None, only=None):
    """Stage 0: copy each result folder from the place where it changed last into `scratch_folder`,
    keeping the files' times. `only` keeps the result folders under those top folders (for
    example (EXERCISE_FOLDER,)) and the single result files under them. Returns {result folder:
    the place it was taken from}."""
    # the log of the run in progress is saved first, so that the package holds it up to this step
    run_log.save_active()
    results_folders = RESULTS_FOLDERS if results_folders is None else results_folders
    kept = (lambda path: True) if only is None else (lambda path: path.split(os.sep)[0] in only)
    newest = {}
    for place in results_folders:
        root = os.path.join(fda_root, place)
        if not os.path.isdir(root):
            continue
        folders, _ = result_folders(root)
        for folder in filter(kept, folders):
            times = [os.path.getmtime(os.path.join(walked, name))
                     for walked, _, names in os.walk(os.path.join(root, folder)) for name in names]
            if times and (folder not in newest or max(times) > newest[folder][0]):
                newest[folder] = (max(times), place)
        for single in filter(kept, SINGLE_RESULT_FILES):
            if os.path.isfile(os.path.join(root, single)):
                changed = os.path.getmtime(os.path.join(root, single))
                if single not in newest or changed > newest[single][0]:
                    newest[single] = (changed, place)
    for item, (_, place) in newest.items():
        source, target = os.path.join(fda_root, place, item), os.path.join(scratch_folder, item)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        if os.path.isdir(source):
            shutil.copytree(source, target)
        else:
            shutil.copy2(source, target)
    return {item: place for item, (_, place) in newest.items()}


def folders_not_taken(fda_root, results_folders=None):
    """The folders beside the results that are no result folder, with the place of each."""
    results_folders = RESULTS_FOLDERS if results_folders is None else results_folders
    others = []
    for place in results_folders:
        root = os.path.join(fda_root, place)
        if os.path.isdir(root):
            others += [os.path.join(place, other) for other in result_folders(root)[1]]
    return others


def collect_results(results_folder):
    """Stage 1: (files taken, files left out, folders not taken). A file is its path from
    `results_folder`; a file left out comes with the reason."""
    folders, others = result_folders(results_folder)
    taken, left_out = [], []
    candidates = [path for path in SINGLE_RESULT_FILES if os.path.isfile(os.path.join(results_folder, path))]
    for folder in folders:
        for root, _, names in os.walk(os.path.join(results_folder, folder)):
            for name in sorted(names):
                candidates.append(os.path.relpath(os.path.join(root, name), results_folder))
    for path in sorted(candidates):
        if not path.lower().endswith(RESULT_EXTENSIONS):
            left_out.append((path, "the extension is no result extension"))
            continue
        if path.lower().endswith(".csv"):
            identifiers = identifier_columns(os.path.join(results_folder, path))
            if identifiers:
                left_out.append((path, "identifier column(s): " + ", ".join(identifiers)))
                continue
        taken.append(path)
    return taken, left_out, others


def sensitivity_files(taken):
    """Stage 2: {folder name: (title, [files])} for the sensitivity analyses, from the files taken."""
    found = {}
    for folder, title, patterns in SENSITIVITY_ANALYSES:
        files = sorted({path for path in taken for pattern in patterns
                        if fnmatch.fnmatch(path.replace(os.sep, "/"), pattern)})
        found[folder] = (title, files)
    return found


def latest_change(results_folder, files):
    """The latest modification time of the files, in UTC, as text; blank for none."""
    times = [os.path.getmtime(os.path.join(results_folder, path)) for path in files]
    return dt.datetime.fromtimestamp(max(times), dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC") if times else ""


def build_index(results_folder, taken, left_out, others, sensitivity, records, snapshots, packaged_at, places=None):
    """Stage 3: the index as text."""
    places = places or {}
    lines = [f"# Results package of {packaged_at}", "",
             f"Gathered by `production_runs/package_run_outputs.py` from "
             + " and ".join(f"`FDA_real_world_data/{place}/`" for place in RESULTS_FOLDERS) + ". "
             f"{len(taken)} files taken, {len(left_out)} left out.", "",
             "A folder whose latest change is older than the run was not rewritten by it.", "",
             "## Sensitivity analyses of the Test Methods", ""]
    for folder, (title, files) in sensitivity.items():
        lines.append(f"### {title} (`{SENSITIVITY_FOLDER}/{folder}/`)")
        lines.append("")
        if not files:
            lines.append("- **Not found:** no file of this analysis is in the results.")
        else:
            lines.append(f"- **Latest change:** {latest_change(results_folder, files)}")
            lines.extend(f"- `{path}`" for path in files)
        lines.append("")
    lines += ["## Result folders", "", "| Folder | Files | Latest change | Taken from |", "|---|---|---|---|"]
    by_folder = {}
    for path in taken:
        parts = path.split(os.sep)
        folder = os.sep.join(parts[:2]) if parts[0] in NESTED_RESULT_FOLDERS and len(parts) > 2 else parts[0]
        by_folder.setdefault(folder, []).append(path)
    for folder in sorted(by_folder):
        lines.append(f"| `{folder}` | {len(by_folder[folder])} | {latest_change(results_folder, by_folder[folder])} "
                     f"| `{places.get(folder, '')}` |")
    lines += ["", "## Records of the run", ""]
    lines.extend([f"- `{path}`" for path in records] or ["- None found."])
    lines += ["", "## Snapshots of the meal-announcement cohort table (downloaded as they are)", ""]
    lines.extend([f"- `{path}`" for path in snapshots] or ["- None found."])
    lines += ["", "## Files left out", ""]
    lines.extend([f"- `{path}`: {reason}" for path, reason in left_out] or ["- None."])
    lines += ["", "## Folders not taken (no result of this run)", ""]
    lines.extend([f"- `{path}`" for path in others] or ["- None."])
    return "\n".join(lines) + "\n"


def write_zip(target, entries, index_text):
    """Write a zip of (source path, name in the zip) entries with the index at its top. The zip is
    built in a temporary folder and copied, because the Workspace does not allow the seeks a zip needs."""
    with tempfile.TemporaryDirectory() as scratch:
        scratch_zip = os.path.join(scratch, os.path.basename(target))
        with zipfile.ZipFile(scratch_zip, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr(INDEX_NAME, index_text)
            for source, name in entries:
                archive.write(source, name.replace(os.sep, "/"))
        shutil.copyfile(scratch_zip, target)
    return os.path.getsize(target)


def compressed_size(source):
    """The bytes the file `source` takes in a zip once deflated, compressed the way
    zipfile.ZIP_DEFLATED compresses it (zlib's default level, a raw deflate stream)."""
    compressor = zlib.compressobj(zlib.Z_DEFAULT_COMPRESSION, zlib.DEFLATED, -zlib.MAX_WBITS)
    size = 0
    with open(source, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            size += len(compressor.compress(block))
    return size + len(compressor.flush())


def plan_parts(entries, index_text, part_limit=None):
    """Stage 4: the (source path, name in the zip) entries split into parts, in their order, so
    that each part's zip stays under `part_limit` bytes (PART_LIMIT_BYTES when None). A file is
    never split: one too large for any part is given a part of its own.

    A file's room in a part is first taken as its size on disk plus a margin, which deflate
    never passes. Only a file that would not fit on that reckoning is compressed once here to
    learn its exact size, so most files are compressed once, when the zip is written."""
    part_limit = PART_LIMIT_BYTES if part_limit is None else part_limit
    index_bytes = len(index_text.encode("utf-8"))
    empty_part = (index_bytes + index_bytes // 1000 + 64 + 2 * len(INDEX_NAME) + ENTRY_OVERHEAD_BYTES
                  + END_OF_ZIP_BYTES)
    parts, current, used = [], [], empty_part
    for source, name in entries:
        entry_bytes = 2 * len(name.replace(os.sep, "/").encode("utf-8")) + ENTRY_OVERHEAD_BYTES
        on_disk = os.path.getsize(source)
        room = on_disk + on_disk // 1000 + 64
        if used + room + entry_bytes > part_limit:
            room = compressed_size(source)
        if current and used + room + entry_bytes > part_limit:
            parts.append(current)
            current, used = [], empty_part
        current.append((source, name))
        used += room + entry_bytes
    parts.append(current)
    return parts


def part_path(target, number, count):
    """The path of part `number` of `count` of the zip `target`: `target` itself when there is one part."""
    if count == 1:
        return target
    stem, extension = os.path.splitext(target)
    return f"{stem}_part{number:02d}of{count:02d}{extension}"


def write_zip_parts(target, entries, index_text, part_limit=None):
    """Write the entries as the zip `target`, or in parts when one zip would pass `part_limit`
    bytes (plan_parts). Every part holds the index and its files under the names one zip would
    give them. Returns [(path, bytes, files)] for each zip written, in order."""
    parts = plan_parts(entries, index_text, part_limit)
    written = []
    for number, part in enumerate(parts, start=1):
        path = part_path(target, number, len(parts))
        size = write_zip(path, part, index_text)
        written.append((path, size, len(part)))
        if size > WORKSPACE_EXPORT_LIMIT_BYTES:
            print(f"[package] WARNING: {os.path.basename(path)} is {megabytes(size)}, over the "
                  f"{megabytes(WORKSPACE_EXPORT_LIMIT_BYTES)} the Workspace export takes: one file in it "
                  f"is that large; download it from the browser")
    return written


def zip_table(written):
    """The index's closing table: each zip or part written, with its files and size."""
    lines = ["", "## Zips in this folder", "",
             "A zip written in parts (`_partNNofMM`) is complete only with every part: unzip them all into "
             "one folder. Each part holds this index and no file of another part.", "",
             "| Zip | Files | Size |", "|---|---|---|"]
    lines += [f"| `{os.path.basename(path)}` | {files} | {megabytes(size)} |" for path, size, files in written]
    return "\n".join(lines) + "\n"


def write_package_zips(target, entries, index_text):
    """The one-click drivers' package (run_insulin, run_exercise, run_insulin_and_exercise): the
    zip `target`, whole or in parts, and the table of its zips added to the INDEX.md beside it.
    Returns write_zip_parts's [(path, bytes, files)]."""
    parts = write_zip_parts(target, entries, index_text)
    with open(os.path.join(os.path.dirname(target), INDEX_NAME), "a", encoding="utf-8") as handle:
        handle.write(zip_table(parts))
    return parts


def print_download(label, parts, result_count):
    """The closing lines of a one-click driver's package: the size, and the file or files to download."""
    print(f"[{label}] {result_count} result files, {megabytes(sum(size for _, size, _ in parts))}")
    if len(parts) == 1:
        print(f"[{label}] DOWNLOAD THIS ONE FILE: {parts[0][0]}")
    else:
        print(f"[{label}] DOWNLOAD THESE {len(parts)} FILES and unzip them all into one folder: "
              + ", ".join(os.path.basename(path) for path, _, _ in parts))


def megabytes(size):
    return f"{size / 1e6:.1f} MB"


def run(package_folder=PACKAGE_FOLDER, bundle_folder=BUNDLE_FOLDER, snapshot_folder=SNAPSHOT_FOLDER,
        fda_root=_FDA_ROOT, now=None):
    """Gather, index, and zip. Returns the paths written and the counts."""
    with tempfile.TemporaryDirectory() as merged:
        return _package(merged, merge_results(fda_root, merged), package_folder, bundle_folder, snapshot_folder,
                        fda_root, now or dt.datetime.now(dt.timezone.utc))


def _package(results_folder, places, package_folder, bundle_folder, snapshot_folder, fda_root, now):
    stamp = now.strftime(TIME_FORMAT)
    taken, left_out, _ = collect_results(results_folder)
    others = folders_not_taken(fda_root)
    if not taken:
        raise FileNotFoundError("no result file under " + " or ".join(os.path.join(fda_root, place) for place in RESULTS_FOLDERS))
    sensitivity = sensitivity_files(taken)
    records = [path for path in RUN_RECORD_FILES if os.path.isfile(os.path.join(fda_root, path))]
    snapshots = ([os.path.join("outputs", "nma", name) for name in sorted(os.listdir(snapshot_folder))
                  if fnmatch.fnmatch(name, SNAPSHOT_PATTERN)] if os.path.isdir(snapshot_folder) else [])
    index_text = build_index(results_folder, taken, left_out, others, sensitivity, records, snapshots,
                             now.strftime("%Y-%m-%d %H:%M UTC"), places)

    shutil.rmtree(package_folder, ignore_errors=True)
    os.makedirs(package_folder)
    written = {}
    with open(os.path.join(package_folder, INDEX_NAME), "w", encoding="utf-8") as handle:
        handle.write(index_text)

    result_entries = [(os.path.join(results_folder, path), os.path.join("results", path)) for path in taken]
    result_entries += [(os.path.join(fda_root, path), os.path.join("run_records", path.replace(os.sep, "__"))) for path in records]
    # each zip is written whole or in parts; `written` names the paths of each, `zips` every zip with its size
    zips = []

    def write(key, name, entries, what):
        parts = write_zip_parts(os.path.join(package_folder, f"{name}_{stamp}.zip"), entries, index_text)
        written[key] = [path for path, _, _ in parts]
        zips.extend(parts)
        print(f"[package] {name}_{stamp}: {len(entries)} {what}, {megabytes(sum(size for _, size, _ in parts))}"
              + (f", in {len(parts)} parts" if len(parts) > 1 else ""))

    write("analysis_results", "analysis_results", result_entries, "result files and records")

    sensitivity_entries = [(os.path.join(results_folder, path), os.path.join(SENSITIVITY_FOLDER, folder, path))
                           for folder, (_, files) in sensitivity.items() for path in files]
    write("sensitivity_results", "sensitivity_results", sensitivity_entries, "files")
    for folder, (title, files) in sensitivity.items():
        print(f"    {title}: " + (f"{len(files)} file(s), latest change {latest_change(results_folder, files)}"
                                 if files else "NOT FOUND"))

    if os.path.isdir(bundle_folder) and os.listdir(bundle_folder):
        bundle_entries = [(os.path.join(root, name), os.path.join("analysis_bundle", os.path.relpath(os.path.join(root, name), bundle_folder)))
                          for root, _, names in os.walk(bundle_folder) for name in sorted(names)]
        write("analysis_bundle", "analysis_bundle", bundle_entries, "files")
    else:
        print(f"[package] no analysis bundle at {bundle_folder}; run production_runs/export_analysis_bundle.py for one")

    # the index beside the zips closes with the table of every zip and part
    with open(os.path.join(package_folder, INDEX_NAME), "a", encoding="utf-8") as handle:
        handle.write(zip_table(zips))

    for path, reason in left_out:
        print(f"[package] left out: {path} ({reason})")
    print(f"[package] snapshots to download as they are: {', '.join(snapshots) if snapshots else 'none found'}")
    print(f"[package] everything is in {package_folder}")
    missing = [title for title, files in sensitivity.values() if not files]
    results_zips = written["analysis_results"]
    if len(results_zips) == 1:
        print(f"[package] DOWNLOAD THIS ONE FILE FOR THE REPORTS: {results_zips[0]}")
    else:
        print(f"[package] DOWNLOAD THESE {len(results_zips)} FILES FOR THE REPORTS and unzip them all into one folder: "
              + ", ".join(os.path.basename(path) for path in results_zips))
    print("[package] they hold every result file, the sensitivity analyses included; the other zips repeat part of them "
          "or hold staged data, and the reports do not need them"
          + (f". NOT IN THEM, never run: {', '.join(missing)}" if missing else ""))
    return {"written": written, "zips": zips, "taken": taken, "left_out": left_out, "sensitivity": sensitivity,
            "places": places}


if __name__ == "__main__":
    run()
