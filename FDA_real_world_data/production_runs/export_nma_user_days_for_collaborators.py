"""A de-identified copy of the meal announcement user-day table, for collaborators (local).

    python production_runs/export_nma_user_days_for_collaborators.py --out <folder on Drive>

MC's ask of 2026-12-16: "generate and download a DE-ID csv with the information necessary
to replicate the NMA analysis for transfer to UCSB - basically a row per day".

Reads the snapshot of the PLN-1008 cohort table (outputs/nma/nma_user_day_analysis_ready.csv.gz,
whose user id is already the export's alias) and writes, under --out:

    for_transfer/nma_user_days_deidentified_<date>.zip      one CSV inside, one row per person-day
    for_transfer/README.md                                  what the file is and every column
    for_transfer/manifest.json                              name, size, checksum, counts, columns
    tidepool_only/user_crosswalk.csv                        alias -> the file's id and day zero
    tidepool_only/manifest.json                             the source, its checksum, the code

Only for_transfer/ leaves Tidepool. The crosswalk stays, so a question about a person in
the file can be traced, and so a later export gives the same person the same id and the
same day zero (--crosswalk <the earlier file>).

What the file holds: the rows every result table of the analysis is computed from (the
analysis population, type 1 diabetes), and the columns the analyses read.

What is removed or changed, and why:
  - the user id becomes a random id (drawn from the operating system's randomness, no seed),
    so the file's id cannot be recomputed from the alias or the code;
  - the date becomes study_day, the number of days since the person's first day in the
    file, so no calendar date, weekday, season, or year is in the file, while the order of
    a person's days and the gaps between them are kept (the 90-day window of the
    comparison and the within-person rank of total daily insulin need them);
  - age is given once per person, at the first day, capped at AGE_TOP_CODE;
  - sex is female, male, or other_or_unknown (the report's own three categories), so the
    few persons with another recorded value are not a group of their own;
  - the Loop version and build string, the per-marker dose counts, and the diagnosis label
    are left out; the criterion columns are left out because every row passes them.

The run fails when a left-out column carries something the kept columns do not, and after
writing it reads the file back from disk and checks that every kept value equals the
source's, that no alias and no date is anywhere in the file, and that the columns are
exactly the listed ones.

Counts are printed and written to the Drive manifests only; none belongs in the repo.
"""

import argparse
import datetime as dt
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import zipfile

import numpy as np
import pandas as pd

_HERE = os.path.dirname(os.path.abspath(__file__))
_FDA_ROOT = os.path.dirname(_HERE)
_ANALYSIS_DIR = os.path.join(_FDA_ROOT, "analysis")
for _path in (_HERE, _ANALYSIS_DIR):
    if _path not in sys.path:
        sys.path.insert(0, _path)

from utils import data_loading  # noqa: E402

# =============================================================================
# Constants
# =============================================================================
AGE_TOP_CODE = 90                 # an age at or above this is written as this (HIPAA Safe Harbor's age rule)
MINIMUM_DAYS_FOR_INSULIN_RANK = 30   # analysis/utils/strata.MIN_REF_DAYS, quoted in the README
ZIP_MEMBER_TIME = (1980, 1, 1, 0, 0, 0)  # the CSV's time inside the zip: fixed, so no real date is written
TRANSFER_FOLDER = "for_transfer"
TIDEPOOL_ONLY_FOLDER = "tidepool_only"
CROSSWALK_FILE = "user_crosswalk.csv"

SOURCE_USER = "_userId"
SOURCE_DAY = "local_day"
OUTPUT_USER = "user_id"
OUTPUT_DAY = "study_day"
OUTPUT_AGE = "age_years_at_first_day"
OUTPUT_SEX = "sex"

# Rows kept: the analysis population (every criterion passed) with the primary diagnosis.
ROW_SELECTION_COLUMNS = ("in_analysis_cohort", "is_primary_diagnosis")

# Columns copied unchanged, in the file's order, each with the line the README prints for it.
CARRIED_COLUMNS = {
    "carb_entry_count": "Carbohydrate entries recorded in Loop on the day. An entry is a food record of 1 to 150 g.",
    "carb_grams_total": "Grams of carbohydrate in those entries.",
    "bolus_entry_count": "Manual boluses on the day (boluses the person delivered). Boluses Loop delivered automatically are not counted.",
    "automatic_bolus_count": "Boluses Loop delivered automatically on the day.",
    "in_ce0_be0": "Day type: no carbohydrate entry and no manual bolus.",
    "in_ce0_be_le1": "Day type: no carbohydrate entry and at most one manual bolus. The headline no-announcement day type.",
    "in_ce0_be_inf": "Day type: no carbohydrate entry, any number of manual boluses.",
    "in_ce_gt0": "Day type: at least one carbohydrate entry. The comparator.",
    "in_ce_ge3_be_ge3": "Day type: at least three carbohydrate entries and at least three manual boluses.",
    "delivery_strategy": "Dosing strategy of the day. `autobolus_on`: at least three automated boluses. `temp_basal_only`: fewer than three, a temporary basal rate set by Loop, and no unclassified bolus that could be automated. Empty: neither; the day is in the overall comparison and in no comparison by dosing strategy.",
    "cbg_count": "Valid glucose readings on the day, of 288 possible. Every day in the file has at least 201.",
    "tir": "Percent of readings from 70 to 180 mg/dL.",
    "tbr": "Percent of readings below 70 mg/dL.",
    "tbr_very_low": "Percent of readings below 54 mg/dL.",
    "tar": "Percent of readings above 180 mg/dL.",
    "tar_very_high": "Percent of readings above 250 mg/dL.",
    "mean_glucose": "Mean glucose of the day, mg/dL.",
    "cv": "Coefficient of variation of the day's glucose, percent (standard deviation divided by the mean, times 100).",
    "hypo_events": "Hypoglycemic events on the day. An event begins with three consecutive readings below 54 mg/dL and ends at the third of three consecutive readings at or above 70 mg/dL. Readings more than 15 minutes apart are not consecutive.",
    "basal_units": "Basal insulin delivered on the day, units. Empty when delivery could not be computed.",
    "bolus_units": "Bolus insulin delivered on the day, units. Empty when delivery could not be computed.",
    "tdd_units": "Total daily insulin delivered, units: basal plus bolus. Delivered amounts, not commanded ones.",
    "n_eligible_days_for_tdd": "The person's days in the file that have a total daily insulin. The same on every row of a person.",
    "mean_tdd_user": "Mean of the person's total daily insulin over those days.",
    "median_tdd_user": "Median of the person's total daily insulin over those days.",
    "tdd_ratio": "The day's total daily insulin divided by the person's mean.",
    "is_pediatric": "True when the person was younger than 18 on the day. Empty when the age is unknown.",
}

# Columns left out, each with the reason; the first two groups are checked against the data.
CONSTANT_COLUMNS = data_loading.NMA_CRITERION_COLUMNS + ROW_SELECTION_COLUMNS       # True on every kept row
DERIVABLE_COLUMNS = {                                                              # a kept column says the same
    "ce_eq_0": lambda frame: frame["carb_entry_count"] == 0,
    "be_eq_0": lambda frame: frame["bolus_entry_count"] == 0,
    "be_le_1": lambda frame: frame["bolus_entry_count"] <= 1,
    "in_strategy_contrast": lambda frame: frame["delivery_strategy"].notna(),
}
WITHHELD_COLUMNS = (                                                               # not read by any result table
    "loop_version", "loop_version_int",          # a build string can be particular to one person's build
    "diagnosis_group",                           # one value but for a label held by very few persons
    "total_bolus_count", "manual_bolus_count", "automated_boluses", "temp_basals",
    "is_autobolus_day", "is_temp_basal_day", "basal_source",
    "boluses_decision_match", "boluses_plugin_automated_id",
    "boluses_health_flag_named_loop", "boluses_health_flag_loop_app",
)

OUTPUT_COLUMNS = (OUTPUT_USER, OUTPUT_DAY) + tuple(CARRIED_COLUMNS) + (OUTPUT_AGE, OUTPUT_SEX)
OUTPUT_COLUMN_NOTES = {
    OUTPUT_USER: "The person. A random identifier made for this file; it is related to no Tidepool identifier.",
    OUTPUT_DAY: "Days since the person's first day in the file (0 on that day). A day is a UTC calendar date. Calendar dates are not given; a gap in the numbers is a day that is not in the file.",
    **CARRIED_COLUMNS,
    OUTPUT_AGE: f"Age in years on study day 0. Empty when unknown; {AGE_TOP_CODE} stands for {AGE_TOP_CODE} or older.",
    OUTPUT_SEX: "`female`, `male`, or `other_or_unknown`.",
}

ALIAS_PATTERN = re.compile(r"u[0-9a-f]{16}")          # the export's alias: 'u' and 16 hexadecimal digits
DATE_PATTERN = re.compile(r"\d{4}-\d{2}-\d{2}")


# =============================================================================
# Read and select
# =============================================================================
def read_user_days(path):
    """The snapshot as a frame, floats parsed so that writing them back gives the same number."""
    return pd.read_csv(path, float_precision="round_trip", low_memory=False)


def is_true(column):
    """A flag column as booleans, whether it was read as booleans or as the text True and False."""
    return column.astype(str).str.lower() == "true"


def select_population(frame):
    """The rows of the analysis population with the primary diagnosis, in person and date order."""
    kept = frame[is_true(frame["in_analysis_cohort"]) & is_true(frame["is_primary_diagnosis"])]
    assert len(kept), "no row of the snapshot is in the analysis population with the primary diagnosis"
    assert not kept.duplicated([SOURCE_USER, SOURCE_DAY]).any(), "a person has two rows for one day"
    return kept.sort_values([SOURCE_USER, SOURCE_DAY], kind="stable").reset_index(drop=True)


def check_left_out_columns_carry_nothing(kept):
    """Fail when a column left out as constant or derivable is not: the file would lose information."""
    for column in CONSTANT_COLUMNS:
        values = set(kept[column].astype(str).str.lower())
        assert values == {"true"}, f"{column} is left out as true on every row, but holds {sorted(values)}"
    for column, rule in DERIVABLE_COLUMNS.items():
        same = kept[column].astype(str).str.lower() == rule(kept).astype(str).str.lower()
        assert same.all(), f"{column} is left out as derivable, but {int((~same).sum())} row(s) disagree with the rule"
    listed = {SOURCE_USER, SOURCE_DAY, "age_years", "gender", *CARRIED_COLUMNS, *CONSTANT_COLUMNS, *DERIVABLE_COLUMNS, *WITHHELD_COLUMNS}
    unlisted = [column for column in kept.columns if column not in listed]
    assert not unlisted, f"the snapshot has column(s) this export neither keeps nor names as left out: {unlisted}"

    # The dictionary's statements about the insulin reference, checked on the data.
    with_insulin = kept[kept["tdd_units"].notna()]
    per_person = with_insulin.groupby(SOURCE_USER)["tdd_units"].agg(["size", "mean"])
    reference = kept.groupby(SOURCE_USER)[["n_eligible_days_for_tdd", "mean_tdd_user"]].first()
    days = per_person["size"].reindex(reference.index).fillna(0)
    assert (reference["n_eligible_days_for_tdd"] == days).all(), "n_eligible_days_for_tdd is not the person's days in the file with a total daily insulin"
    both = reference["mean_tdd_user"].notna()
    assert np.allclose(reference.loc[both, "mean_tdd_user"], per_person["mean"].reindex(reference.index)[both]), "mean_tdd_user is not the mean over the person's days in the file"
    parts = kept["basal_units"] + kept["bolus_units"]
    assert np.allclose(parts[parts.notna()], kept.loc[parts.notna(), "tdd_units"]), "tdd_units is not basal_units plus bolus_units"


# =============================================================================
# The crosswalk: alias -> the file's id and the person's day zero
# =============================================================================
def build_crosswalk(kept, earlier=None):
    """One row per person: the alias, the file's id, and day zero (the real date of study day 0).

    A person in `earlier` (the crosswalk of a previous export) keeps the id and day zero given
    then. Every other person gets the next ids in a random order and their first day in this
    file as day zero. The random order comes from the operating system, with no seed.
    """
    first_days = kept.groupby(SOURCE_USER)[SOURCE_DAY].min()
    known = earlier[earlier[SOURCE_USER].isin(first_days.index)] if earlier is not None else pd.DataFrame(columns=[SOURCE_USER, OUTPUT_USER, "day_zero"])
    new_aliases = np.array(sorted(set(first_days.index) - set(known[SOURCE_USER])))
    np.random.default_rng().shuffle(new_aliases)
    taken = [int(code[1:]) for code in (earlier[OUTPUT_USER] if earlier is not None else [])]
    start = max(taken, default=0) + 1
    width = max(5, len(str(start + len(new_aliases))))
    added = pd.DataFrame({
        SOURCE_USER: new_aliases,
        OUTPUT_USER: [f"P{number:0{width}d}" for number in range(start, start + len(new_aliases))],
        "day_zero": first_days.reindex(new_aliases).to_numpy(),
    })
    crosswalk = pd.concat([known, added], ignore_index=True)
    assert crosswalk[SOURCE_USER].is_unique and crosswalk[OUTPUT_USER].is_unique, "the crosswalk gives one person two ids or two persons one id"
    return crosswalk


# =============================================================================
# De-identify
# =============================================================================
def bin_sex(gender):
    """The report's three categories (analysis 8-1's _bin_sex), in lower case."""
    text = "" if pd.isna(gender) else str(gender).strip().lower()
    return {"male": "male", "m": "male", "female": "female", "f": "female"}.get(text, "other_or_unknown")


def deidentify(kept, crosswalk):
    """The file's frame: the new id, study_day, the carried columns, age at the first day, and sex."""
    joined = kept.merge(crosswalk, on=SOURCE_USER, how="left", validate="many_to_one")
    assert joined[OUTPUT_USER].notna().all(), "a person has no row in the crosswalk"
    study_day = (pd.to_datetime(joined[SOURCE_DAY]) - pd.to_datetime(joined["day_zero"])).dt.days

    # Age once per person: the age on the person's earliest day in the file, capped.
    first_rows = joined.sort_values([OUTPUT_USER, SOURCE_DAY], kind="stable").groupby(OUTPUT_USER).head(1)
    age_at_first_day = first_rows.set_index(OUTPUT_USER)["age_years"].clip(upper=AGE_TOP_CODE)

    out = pd.DataFrame({OUTPUT_USER: joined[OUTPUT_USER], OUTPUT_DAY: study_day.astype(int)})
    for column in CARRIED_COLUMNS:
        out[column] = joined[column]
    out[OUTPUT_AGE] = joined[OUTPUT_USER].map(age_at_first_day)
    out[OUTPUT_SEX] = joined["gender"].map(bin_sex)
    out = out[list(OUTPUT_COLUMNS)].sort_values([OUTPUT_USER, OUTPUT_DAY], kind="stable").reset_index(drop=True)
    assert not out.duplicated([OUTPUT_USER, OUTPUT_DAY]).any(), "two rows share a person and a study day"
    return out


# =============================================================================
# Write, then check what is on disk
# =============================================================================
def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def write_zipped_csv(frame, zip_path, csv_name):
    """Write the frame as one CSV inside a zip, streamed, with a fixed member time so the same rows give the same bytes."""
    member = zipfile.ZipInfo(csv_name, date_time=ZIP_MEMBER_TIME)
    member.compress_type = zipfile.ZIP_DEFLATED
    member.external_attr = 0o644 << 16      # a readable file once unzipped
    with zipfile.ZipFile(zip_path, "w") as archive:
        with archive.open(member, "w", force_zip64=True) as raw, io.TextIOWrapper(raw, encoding="utf-8", newline="") as text:
            frame.to_csv(text, index=False)


def check_written_file(path, kept, crosswalk):
    """Read the file back and compare it with the source; scan its text for an alias or a date."""
    written = read_user_days(path)
    assert tuple(written.columns) == OUTPUT_COLUMNS, f"the file's columns are not the listed ones: {list(written.columns)}"
    assert len(written) == len(kept), f"the file has {len(written)} rows, the source selection {len(kept)}"

    # Back through the crosswalk: every carried value must equal the source's, row for row.
    back = written.merge(crosswalk, on=OUTPUT_USER, how="left", validate="many_to_one")
    back[SOURCE_DAY] = (pd.to_datetime(back["day_zero"]) + pd.to_timedelta(back[OUTPUT_DAY], unit="D")).dt.strftime("%Y-%m-%d")
    back = back.sort_values([SOURCE_USER, SOURCE_DAY], kind="stable").reset_index(drop=True)
    assert (back[SOURCE_USER] == kept[SOURCE_USER]).all() and (back[SOURCE_DAY] == kept[SOURCE_DAY]).all(), "the file's person-days are not the source's"
    for column in CARRIED_COLUMNS:
        source, copy = kept[column], back[column]
        same = (source == copy) | (source.isna() & copy.isna())
        if source.dtype == object or copy.dtype == object:      # True / False / empty read back as text or mixed
            same = source.astype(str).str.lower().replace("nan", "") == copy.astype(str).str.lower().replace("nan", "")
        assert same.all(), f"{column}: {int((~same).sum())} value(s) in the file differ from the source"
    assert written[OUTPUT_AGE].dropna().le(AGE_TOP_CODE).all(), f"an age above {AGE_TOP_CODE} is in the file"
    assert set(written[OUTPUT_SEX]) <= {"female", "male", "other_or_unknown"}

    # The text itself: no alias, no date, and no id of the source among the file's ids.
    assert not set(written[OUTPUT_USER]) & set(kept[SOURCE_USER]), "an alias is used as an id in the file"
    with zipfile.ZipFile(path) as archive:
        assert len(archive.namelist()) == 1, f"the zip holds {archive.namelist()}, not one CSV"
        handle = io.TextIOWrapper(archive.open(archive.namelist()[0]), encoding="utf-8")
        for line_number, line in enumerate(handle, start=1):
            assert not ALIAS_PATTERN.search(line), f"line {line_number} of the file holds something shaped like an alias"
            assert not DATE_PATTERN.search(line), f"line {line_number} of the file holds something shaped like a date"
    return written


def readme_text(file_name, csv_name, written):
    """The note that travels with the file. Every number in it is read from the written file."""
    persons = written[OUTPUT_USER].nunique()
    rows = "\n".join(f"| `{column}` | {note} |" for column, note in OUTPUT_COLUMN_NOTES.items())
    return f"""# Days with and without meal announcement: de-identified person-day table

**File:** `{file_name}`, a zip archive holding one CSV (`{csv_name}`) with one row per person per day: {len(written):,} days of {persons:,} persons.

**Source:** real-world data of people using DIY Loop who donated their data to Tidepool. It is the table behind Tidepool's analysis of glycemic outcomes on days with and without carbohydrate entries (analysis plan PLN-1008). The analysis plan is the authority on methods; this note describes the file.

## Who and which days are in the file

- **Persons:** people with type 1 diabetes, aged 6 or older or of unknown age, with at least 10 days that pass the day criteria.
- **Days:** days on a Loop version before 3.4.0 (a day with no recorded version is judged by its date), with at least 201 of 288 valid glucose readings.
- **Not in the file:** a person's days that fail a criterion. They appear as gaps in `study_day`.

## Columns

| Column | Meaning |
|---|---|
{rows}

## Notes for analysis

- **Day types:** the three no-entry types are nested (`in_ce0_be0` within `in_ce0_be_le1` within `in_ce0_be_inf`), and `in_ce_ge3_be_ge3` lies within `in_ce_gt0`.
- **Per-person comparison:** each endpoint is averaged over a person's days of each type, and persons with days of both types are compared by the difference of those means, so each person counts once.
- **Rank of total daily insulin:** for persons with `n_eligible_days_for_tdd` of at least {MINIMUM_DAYS_FOR_INSULIN_RANK}, each day with a total daily insulin is ranked among all of that person's such days in the file, a tie going to the earlier `study_day`; the percentile is the rank divided by the number of days.
- **Missing values:** an empty cell is a missing value. True and False are written as text.

## What was removed for de-identification

- **Identifiers:** `user_id` is random and made for this file. Tidepool's identifiers are not in it.
- **Dates:** no calendar date, weekday, season, or year. Each person's days are numbered from that person's own first day, so two persons' day numbers do not refer to the same calendar day.
- **Age:** given once per person, at study day 0, with {AGE_TOP_CODE} standing for {AGE_TOP_CODE} or older.
- **Sex:** three categories.
- **Left out:** the Loop version and build, the diagnosis label, and the counts by type of dose record. The source table never held names, contact details, dates of birth, device identifiers, time zones, or locations.
"""


def code_state():
    """The commit this ran at, and whether the working tree differs from it."""
    try:
        commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=_HERE, capture_output=True, text=True, check=True).stdout.strip()
        dirty = bool(subprocess.run(["git", "status", "--porcelain", "--", _HERE], cwd=_HERE, capture_output=True, text=True, check=True).stdout.strip())
        return {"commit": commit, "uncommitted_changes_in_production_runs": dirty}
    except (OSError, subprocess.CalledProcessError):
        return {"commit": None}


def run(snapshot_path, out_folder, earlier_crosswalk_path=None, source_note="", date_label=None):
    date_label = date_label or dt.date.today().isoformat()
    transfer_folder = os.path.join(out_folder, TRANSFER_FOLDER)
    private_folder = os.path.join(out_folder, TIDEPOOL_ONLY_FOLDER)
    csv_name = f"nma_user_days_deidentified_{date_label}.csv"
    file_name = f"nma_user_days_deidentified_{date_label}.zip"      # a zip opens with a double click (MC, 2026-12-17)
    file_path = os.path.join(transfer_folder, file_name)
    crosswalk_path = os.path.join(private_folder, CROSSWALK_FILE)
    for existing in (file_path, crosswalk_path):
        assert not os.path.exists(existing), f"{existing} exists; this export never overwrites a file (give another --out or --date-label)"

    # Read the snapshot, keep the analysis population, and check that nothing kept depends on what is left out.
    kept = select_population(read_user_days(snapshot_path))
    check_left_out_columns_carry_nothing(kept)

    # Give every person an id and a day zero, then make the file's frame.
    earlier = pd.read_csv(earlier_crosswalk_path) if earlier_crosswalk_path else None
    crosswalk = build_crosswalk(kept, earlier)
    out = deidentify(kept, crosswalk)

    # Write the file under a working name, check the copy on disk against the source, then move it into place.
    os.makedirs(transfer_folder, exist_ok=True)
    os.makedirs(private_folder, exist_ok=True)
    unchecked_path = os.path.join(private_folder, "unchecked_" + file_name)     # moved to for_transfer/ only once it passes
    write_zipped_csv(out, unchecked_path, csv_name)
    written = check_written_file(unchecked_path, kept, crosswalk)
    os.replace(unchecked_path, file_path)

    # The note and the manifest that travel with the file; the crosswalk and the source record that stay.
    with open(os.path.join(transfer_folder, "README.md"), "w") as handle:
        handle.write(readme_text(file_name, csv_name, written))
    transfer_manifest = {
        "file": file_name, "csv_inside": csv_name, "sha256": sha256_of(file_path), "bytes": os.path.getsize(file_path),
        "rows": int(len(written)), "persons": int(written[OUTPUT_USER].nunique()),
        "columns": list(OUTPUT_COLUMNS), "written": date_label,
    }
    with open(os.path.join(transfer_folder, "manifest.json"), "w") as handle:
        json.dump(transfer_manifest, handle, indent=1)
    crosswalk.to_csv(crosswalk_path, index=False)
    private_manifest = {
        "transfer_file": transfer_manifest,
        "source_snapshot": os.path.relpath(snapshot_path, _FDA_ROOT), "source_sha256": sha256_of(snapshot_path),
        "source_note": source_note, "earlier_crosswalk": earlier_crosswalk_path,
        "script": os.path.relpath(os.path.abspath(__file__), _FDA_ROOT), "code": code_state(),
        "checks_passed": ["left-out columns are constant or derivable", "every carried value equals the source's, read back from disk",
                          "no alias and no date in the file's text", "columns are the listed ones"],
    }
    with open(os.path.join(private_folder, "manifest.json"), "w") as handle:
        json.dump(private_manifest, handle, indent=1)

    print(f"Wrote {file_path}\n  {transfer_manifest['rows']:,} rows, {transfer_manifest['persons']:,} persons, "
          f"{len(OUTPUT_COLUMNS)} columns, {transfer_manifest['bytes'] / 1e6:.1f} MB; every check passed.")
    print(f"Crosswalk (stays at Tidepool): {crosswalk_path}")
    return transfer_manifest


if __name__ == "__main__":
    _parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    _parser.add_argument("--out", required=True, help="folder to write for_transfer/ and tidepool_only/ under (on Drive, never in the repo)")
    _parser.add_argument("--snapshot", default=data_loading.nma_snapshot_csv(), help="the analysis-ready snapshot (default: outputs/nma/)")
    _parser.add_argument("--crosswalk", default=None, help="the user_crosswalk.csv of an earlier export, to keep its ids and day zeros")
    _parser.add_argument("--source-note", default="", help="what the snapshot is a copy of (table, version, date), for the Tidepool-only manifest")
    _parser.add_argument("--date-label", default=None, help="the date in the file's name (default: today)")
    _args = _parser.parse_args()
    run(_args.snapshot, _args.out, _args.crosswalk, _args.source_note, _args.date_label)
