"""Export PLN-1008 (no meal announcement) users as LoopEval simulator inputs (Databricks).

Purpose:  a LoopEval model-credibility analysis on the meal-announcement question. Each exported
          person has days with no meal announcement and days with carb entries inside one
          window, so the replay of the announced days with the announcement removed can be
          compared with the person's own recorded days without one.

Read:     the PLN-1008 analysis-ready table (NMA_TABLE, one row per user-day, pseudonymized
          with the PLN-1008 salt); the raw ids of the FDA day table (RAW_ID_TABLE), hashed here
          with that salt to find each person's rows; the Loop users' raw records (RECORDS_TABLE)
          for the recorded Loop decisions and the pump settings records of each day; and, through
          the transition export's own steps, the donated extract.

Do:       1. Flag every user-day of the type-1 group. A day is REPLAYABLE when it is an eligible
             day (CGM coverage and the age gate; the Loop version rule is not applied, as in the
             transition export), the day before is eligible too (the replay's run-up), both days
             hold at least MINIMUM_DECISIONS_PER_DAY recorded Loop decisions, and a complete pump
             settings record exists at most LONGEST_SETTINGS_AGE_DAYS before the day.
          2. Choose one window of WINDOW_DAYS days per person: the window, starting on a replayable
             day without a meal announcement, that holds the most replayable days of the scarcer
             kind. Keep the people whose window holds at least MINIMUM_DAYS_OF_EACH_KIND replayable
             days of each kind.
          3. Hand those windows to the transition export's machinery unchanged
             (export_loopeval_transition_cohort.py, imported): the stage table, the settings tier
             rule, the bridge re-encoding and its decode check, LoopEval's own ETL per person, the
             CGM reconciliation, the privacy scans, and the zip.

Produce:  a run folder export_nma_<UTC time> (and its zip) in the export volume, with the same
          file set per person as a transition export, plus
            <alias>/nma_days.csv   the person's PLN-1008 day rows over the export window: the
                                   meal-announcement arm of each day, carb entries, manual boluses,
                                   total daily insulin, the day's strategy, the glycemic endpoints,
                                   and whether the day is replayable
            nma_windows.csv        one row per cohort person: the window and its day counts

Naming:   the transition export's steps name the two halves of a window seg1 and seg2 (columns
          tb_to_ab_seg1_start .. tb_to_ab_seg2_end, and segment_dates in each person's manifest).
          Those names are kept so that its functions and the local replay tools run unchanged.
          Here the halves are the first and second HALF_WINDOW_DAYS days of the window and carry
          no dosing-strategy meaning.

Privacy:  as in the transition export. Folder names and every written row carry the export's
          salted alias (the RFAI salt), never the raw id and never the PLN-1008 alias, so a bundle
          cannot be joined to the PLN-1008 user-day file by id.

Run on Databricks: open this file in the Workspace and press Run (constants below), or submit it
as a Python file task. Databricks only.
"""

import argparse
import contextlib
import datetime as dt
import os
import shutil
import sys
import tempfile

import pandas as pd

# =============================================================================
# Constants
# =============================================================================
# Workspace paths (the Run button executes a Workspace file as a notebook command, so there is
# no __file__ to derive them from; a Python file task and a local test have one).
REPO_DIR = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights"
EXPORT_DIR = os.path.join(REPO_DIR, "loopeval_export", "export")
try:
    folder_of_this_file = os.path.dirname(os.path.abspath(__file__))
except NameError:
    folder_of_this_file = None
if folder_of_this_file and os.path.exists(os.path.join(folder_of_this_file, "export_loopeval_transition_cohort.py")):
    EXPORT_DIR = folder_of_this_file
    REPO_DIR = os.path.dirname(os.path.dirname(EXPORT_DIR))
sys.path.insert(0, EXPORT_DIR)
sys.path.insert(0, os.path.join(REPO_DIR, "FDA_real_world_data", "data_staging"))

import export_loopeval_transition_cohort as transition  # noqa: E402  (the export machinery, reused by import)
from cohort_constants import USERID_SALT as NMA_SALT    # noqa: E402  (the PLN-1008 pseudonym salt, read only)

# Tables (all read only here; the transition export's steps write and drop its two scratch tables).
FDA_CATALOG = "dev.fda_510k_rwd"
NMA_TABLE = f"{FDA_CATALOG}.nma_user_day_analysis_ready"   # PLN-1008's cohort table, one row per user-day
RAW_ID_TABLE = f"{FDA_CATALOG}.loop_recommendations"      # the day table the PLN-1008 universe is built on (raw ids)
RECORDS_TABLE = f"{FDA_CATALOG}.loop_user_records"        # the Loop users' raw records, clustered by type and user

# The two kinds of day, by the PLN-1008 arm flags. The strict definition of no meal announcement
# (no carb entry and no manual bolus) matches the replay that hides carb entries and drops the
# person's own boluses.
NO_ANNOUNCEMENT_ARM = "in_ce0_be0"
ANNOUNCEMENT_ARM = "in_ce_gt0"

# The window and who is kept.
WINDOW_DAYS = 56
HALF_WINDOW_DAYS = WINDOW_DAYS // 2
MINIMUM_DAYS_OF_EACH_KIND = 5

# What makes a day replayable.
MINIMUM_DECISIONS_PER_DAY = 200       # of 288 five-minute cycles (the hand-off's clean-set check)
LONGEST_SETTINGS_AGE_DAYS = 365       # the transition export's tier rule (EXTENDED_TIER_MAX_STALENESS_DAYS)

# Trial first when wanted: export only the first TRIAL_LIMIT tier users (by alias). None = everyone.
TRIAL_LIMIT = None
RUN_FOLDER_PREFIX = "export_nma_"

# The PLN-1008 columns written to each person's nma_days.csv, in order.
ARM_COLUMNS = ["in_ce0_be0", "in_ce0_be_le1", "in_ce0_be_inf", "in_ce_gt0"]
COUNT_COLUMNS = ["carb_entry_count", "bolus_entry_count", "manual_bolus_count", "automatic_bolus_count", "cbg_count"]
NUMBER_COLUMNS = ["carb_grams_total", "tdd_units", "tdd_ratio", "mean_tdd_user",
                  "tir", "tbr", "tbr_very_low", "tar", "tar_very_high", "mean_glucose", "cv"]
DAY_FILE_COLUMNS = (["day", "is_eligible", "is_replayable", "loop_decisions", "settings_age_days"] + ARM_COLUMNS
                    + ["is_autobolus_day", "is_temp_basal_day", "passes_loop_version_gate"] + COUNT_COLUMNS + NUMBER_COLUMNS)

# =============================================================================
# SQL
# =============================================================================
# A record's time in epoch milliseconds (the transition export's tolerant parse) and its UTC date.
# PLN-1008 keys every day table on the UTC date.
RECORD_MILLISECONDS = transition._ms_expr("`time`", "time_string")
UTC_DAY_OF_MILLISECONDS = "DATE_FROM_UNIX_DATE(CAST(FLOOR(record_milliseconds / 86400000) AS INT))"

# Step 1. Every PLN-1008 user-day of the type-1 group with its raw id and the replayable flag.
NMA_DAYS_SELECT = f"""
WITH raw_people AS (
  SELECT DISTINCT _userId FROM {RAW_ID_TABLE}
),
both_ids AS (
  SELECT _userId AS raw_id,
         concat('u', substr(sha2(concat(_userId, '{NMA_SALT}'), 256), 1, 16)) AS nma_alias
  FROM raw_people
),
nma_rows AS (
  SELECT b.raw_id, d.local_day AS day,
         COALESCE(d.day_eligible AND d.passes_age_gate, FALSE) AS is_eligible,
         COALESCE(d.{NO_ANNOUNCEMENT_ARM}, FALSE) AS no_announcement,
         COALESCE(d.{ANNOUNCEMENT_ARM}, FALSE) AS announcement,
         {", ".join(f"COALESCE(d.{column}, FALSE) AS {column}" for column in ARM_COLUMNS)},
         d.is_autobolus_day, d.is_temp_basal_day,
         COALESCE(d.passes_loop_version_gate, FALSE) AS passes_loop_version_gate,
         d.loop_version_int, d.diagnosis_group,
         {", ".join(f"CAST(d.{column} AS BIGINT) AS {column}" for column in COUNT_COLUMNS)},
         {", ".join(f"CAST(d.{column} AS DOUBLE) AS {column}" for column in NUMBER_COLUMNS)}
  FROM {NMA_TABLE} d
  JOIN both_ids b ON b.nma_alias = d._userId
  WHERE d.is_primary_diagnosis
),
cohort_people AS (
  SELECT DISTINCT raw_id FROM nma_rows
),
decision_days AS (
  SELECT r._userId AS raw_id, {UTC_DAY_OF_MILLISECONDS} AS day,
         COUNT(DISTINCT FLOOR(record_milliseconds / 1000)) AS loop_decisions
  FROM (SELECT _userId, {RECORD_MILLISECONDS} AS record_milliseconds
        FROM {RECORDS_TABLE}
        WHERE type = 'dosingDecision' AND reason = 'loop') r
  JOIN cohort_people p ON p.raw_id = r._userId
  WHERE record_milliseconds IS NOT NULL
  GROUP BY 1, 2
),
settings_days AS (
  SELECT DISTINCT r._userId AS raw_id, {UTC_DAY_OF_MILLISECONDS} AS day
  FROM (SELECT _userId, {RECORD_MILLISECONDS} AS record_milliseconds
        FROM {RECORDS_TABLE}
        WHERE type = 'pumpSettings' AND insulinSensitivities IS NOT NULL AND carbRatios IS NOT NULL
          AND bgTargets IS NOT NULL AND basalSchedules IS NOT NULL) r
  JOIN cohort_people p ON p.raw_id = r._userId
  WHERE record_milliseconds IS NOT NULL
),
-- The latest complete settings record strictly before each day: days and settings records on one
-- timeline, a day's own row sorted before a settings record of the same date.
timeline AS (
  SELECT raw_id, day, 0 AS is_settings_record FROM nma_rows
  UNION ALL
  SELECT raw_id, day, 1 AS is_settings_record FROM settings_days
),
settings_before AS (
  SELECT raw_id, day, is_settings_record,
         MAX(CASE WHEN is_settings_record = 1 THEN day END)
           OVER (PARTITION BY raw_id ORDER BY day, is_settings_record
                 ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS last_settings_day
  FROM timeline
),
day_facts AS (
  SELECT n.*,
         COALESCE(today.loop_decisions, 0) AS loop_decisions,
         COALESCE(day_before_decisions.loop_decisions, 0) AS loop_decisions_day_before,
         COALESCE(day_before.is_eligible, FALSE) AS day_before_is_eligible,
         DATEDIFF(n.day, s.last_settings_day) AS settings_age_days
  FROM nma_rows n
  LEFT JOIN decision_days today ON today.raw_id = n.raw_id AND today.day = n.day
  LEFT JOIN decision_days day_before_decisions
         ON day_before_decisions.raw_id = n.raw_id AND day_before_decisions.day = DATE_SUB(n.day, 1)
  LEFT JOIN nma_rows day_before ON day_before.raw_id = n.raw_id AND day_before.day = DATE_SUB(n.day, 1)
  LEFT JOIN settings_before s ON s.raw_id = n.raw_id AND s.day = n.day AND s.is_settings_record = 0
)
SELECT *,
       (is_eligible AND day_before_is_eligible
        AND loop_decisions >= {MINIMUM_DECISIONS_PER_DAY} AND loop_decisions_day_before >= {MINIMUM_DECISIONS_PER_DAY}
        AND settings_age_days IS NOT NULL AND settings_age_days <= {LONGEST_SETTINGS_AGE_DAYS}) AS is_replayable
FROM day_facts
"""
NMA_DAYS_VIEW_SQL = f"CREATE OR REPLACE TEMP VIEW lex_nma_days AS {NMA_DAYS_SELECT}"

# Step 2. One window per person: every replayable day without an announcement is tried as a
# window start; the window with the most replayable days of the scarcer kind is kept (ties: more
# days without an announcement, then the earliest start). The window's own facts ride along: the
# highest Loop version, whether every eligible day passes the Loop version rule, and the PLN-1008
# CGM count over the window (the reference of the export's CGM reconciliation).
WINDOW_CHOICE_SELECT = f"""
WITH replayable AS (
  SELECT raw_id, day, no_announcement, announcement FROM lex_nma_days WHERE is_replayable
),
candidate_windows AS (
  SELECT s.raw_id, s.day AS window_start,
         SUM(CASE WHEN r.no_announcement THEN 1 ELSE 0 END) AS no_announcement_days,
         SUM(CASE WHEN r.announcement THEN 1 ELSE 0 END) AS announcement_days
  FROM replayable s
  JOIN replayable r ON r.raw_id = s.raw_id AND r.day >= s.day AND r.day < DATE_ADD(s.day, {WINDOW_DAYS})
  WHERE s.no_announcement
  GROUP BY s.raw_id, s.day
),
ranked AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY raw_id
                            ORDER BY LEAST(no_announcement_days, announcement_days) DESC,
                                     no_announcement_days DESC, window_start) AS window_rank
  FROM candidate_windows
),
chosen AS (
  SELECT * FROM ranked
  WHERE window_rank = 1 AND LEAST(no_announcement_days, announcement_days) >= {MINIMUM_DAYS_OF_EACH_KIND}
)
SELECT c.raw_id AS _userId,
       CAST(c.window_start AS STRING) AS window_start,
       c.no_announcement_days, c.announcement_days,
       MAX(d.diagnosis_group) AS diagnosis_group,
       CAST(MAX(d.loop_version_int) AS DOUBLE) AS loop_version_int,
       MIN(CASE WHEN d.is_eligible AND NOT d.passes_loop_version_gate THEN 0 ELSE 1 END) = 1 AS passes_loop_version_gate,
       CAST(SUM(d.cbg_count) AS DOUBLE) AS pipeline_cbg_count
FROM chosen c
JOIN lex_nma_days d ON d.raw_id = c.raw_id AND d.day >= c.window_start AND d.day < DATE_ADD(c.window_start, {WINDOW_DAYS})
GROUP BY c.raw_id, c.window_start, c.no_announcement_days, c.announcement_days
"""

# The cohort view the transition export's steps read, built from the chosen windows. The two
# halves of the window take the seg1 and seg2 names; the demographics the transition view carries
# for the RFAI age band are not needed here and stay empty.
COHORT_VIEW_SQL = f"""
CREATE OR REPLACE TEMP VIEW lex_transition_cohort AS
SELECT _userId,
       CAST(window_start AS DATE)                                 AS tb_to_ab_seg1_start,
       DATE_ADD(CAST(window_start AS DATE), {HALF_WINDOW_DAYS - 1}) AS tb_to_ab_seg1_end,
       DATE_ADD(CAST(window_start AS DATE), {HALF_WINDOW_DAYS})     AS tb_to_ab_seg2_start,
       DATE_ADD(CAST(window_start AS DATE), {WINDOW_DAYS - 1})      AS tb_to_ab_seg2_end,
       1                                                          AS segment_rank,
       CAST(NULL AS STRING)                                       AS gender,
       CAST(NULL AS DOUBLE)                                       AS tb_to_ab_age_years,
       CAST(NULL AS DOUBLE)                                       AS tb_to_ab_years_lwd,
       diagnosis_group, loop_version_int, passes_loop_version_gate, pipeline_cbg_count
FROM lex_nma_chosen_windows
"""

# Each cohort person's PLN-1008 day rows over the export window, for the nma_days.csv files.
DAY_FILE_SELECT = f"""
SELECT d.raw_id AS _userId, CAST(d.day AS STRING) AS day,
       {", ".join(f"d.{column}" for column in DAY_FILE_COLUMNS if column != "day")}
FROM lex_nma_days d
JOIN lex_cohort_windows w ON w._userId = d.raw_id AND d.day BETWEEN w.export_start AND w.export_end
"""

# The note that travels with the bundle as README.md.
BUNDLE_NOTE = f"""# LoopEval export of PLN-1008 (no meal announcement) users

A hand-over note for whoever runs LoopEval on this export.

## Who is in it

Type-1 Loop users of the PLN-1008 real-world-data analysis who have days of both kinds inside one {WINDOW_DAYS}-day window: days with no meal announcement (no carb entry and no manual bolus, the strictest PLN-1008 definition) and days with at least one carb entry. The Loop version rule of PLN-1008 is not applied, because the replay runs today's algorithm whatever the person ran.

A day counts toward the selection only when it is replayable: it has PLN-1008's CGM coverage, the day before has it too (the replay's run-up), both days hold at least {MINIMUM_DECISIONS_PER_DAY} recorded Loop decisions, and a complete pump settings record exists at most {LONGEST_SETTINGS_AGE_DAYS} days before the day. Each person's window is the one holding the most replayable days of the scarcer kind, and a person is kept when it holds at least {MINIMUM_DAYS_OF_EACH_KIND} of each.

## What you receive

One folder per person, named by an alias, with the file set LoopEval's `JSONFileDataSource` reads (`glucose.json`, `doses.json`, `carbs.json`, `therapy.json`) and the ETL's sidecars, exactly as in a transition-cohort export. The export window runs from two days before the {WINDOW_DAYS}-day window to one day after it.

Added for this cohort:

- `<alias>/nma_days.csv`: the person's PLN-1008 day rows over the export window. Each row is one UTC day with its meal-announcement arm flags, carb entries, manual and automatic bolus counts, total daily insulin, the day's dosing strategy, the glycemic endpoints, the count of recorded Loop decisions, and `is_replayable`.
- `nma_windows.csv`: one row per cohort person with the window dates and the counts of replayable days of each kind.

## Naming

The export machinery is the transition export's. It names the two halves of a window `seg1` and `seg2` (`segment_dates` in each `_export_manifest.json`, and the `tb_to_ab_*` columns of `cohort_windows.csv`). Here they are the first and second {HALF_WINDOW_DAYS} days of the window and carry no dosing-strategy meaning.

## Care

Every file is pseudonymous and the dates are the real dates. The alias is the export's own and differs from the alias of the PLN-1008 user-day file. `nma_days.csv` is not known to the date-shifting tool, so shift a copy of this bundle only after that tool is taught the file.
"""


# =============================================================================
# Databricks steps
# =============================================================================
def build_nma_cohort(spark):
    """Steps 1-2 of this export, then the transition export's own cohort steps on the chosen windows.

    Returns the chosen windows (one row per cohort person, raw ids, kept on the driver only) and the
    flags frame the transition export's later steps read.
    """
    print(f"1. PLN-1008 user-days from {NMA_TABLE} with the replayable flag "
          f"(decisions and settings from {RECORDS_TABLE}; Loop version rule not applied, type 1)")
    spark.sql(NMA_DAYS_VIEW_SQL)
    chosen = spark.sql(WINDOW_CHOICE_SELECT).toPandas()
    if chosen.empty:
        raise AssertionError("no person has a window with enough replayable days of each kind")
    print(f"   {len(chosen)} people with a {WINDOW_DAYS}-day window holding at least {MINIMUM_DAYS_OF_EACH_KIND} replayable days "
          f"of each kind; days without an announcement per window: median {int(chosen.no_announcement_days.median())}, "
          f"days with carb entries: median {int(chosen.announcement_days.median())}")
    chosen["loop_version_int"] = pd.to_numeric(chosen["loop_version_int"], errors="coerce")
    chosen["pipeline_cbg_count"] = pd.to_numeric(chosen["pipeline_cbg_count"], errors="coerce")
    chosen["passes_loop_version_gate"] = chosen["passes_loop_version_gate"].fillna(False).astype(bool)
    spark.createDataFrame(chosen).createOrReplaceTempView("lex_nma_chosen_windows")
    spark.sql(COHORT_VIEW_SQL)

    # From here on the transition export's cohort steps, on this cohort view.
    spark.sql(transition.COHORT_DAYS_SQL)
    for statement in transition._sql_statements(transition.BRAND_VIEWS_SQL):
        spark.sql(statement)
    spark.sql(transition.WINDOWS_SQL)

    print(f"2. stage table {transition.STAGE_TABLE} (every cohort person's rows)")
    spark.sql(f"DROP TABLE IF EXISTS {transition.STAGE_TABLE}")
    spark.sql(transition.STAGE_SQL)
    flags = transition.assign_tier(spark.sql(transition.FLAGS_SQL).toPandas())
    flags["user_alias"] = flags["_userId"].map(transition.user_alias)
    labels = spark.sql("SELECT _userId, insulin_type AS insulin_label_rfai FROM lex_transition_labelled").toPandas()
    flags = flags.merge(labels, on="_userId", how="left")
    flags["insulin_type_preset"] = flags["insulin_label_rfai"].map(transition.preset_for_label)
    print(f"   tiers: {flags['tier'].value_counts().to_dict()}; exclusions: "
          f"{flags.loc[flags.tier == 'excluded', 'exclusion_reason'].value_counts().to_dict()}")
    return chosen, flags


def window_table(chosen):
    """nma_windows.csv: one row per cohort person, alias only."""
    table = pd.DataFrame({
        "user_alias": chosen["_userId"].map(transition.user_alias),
        "window_start": chosen["window_start"],
        "window_end": [(dt.date.fromisoformat(start) + dt.timedelta(days=WINDOW_DAYS - 1)).isoformat() for start in chosen["window_start"]],
        "replayable_days_without_announcement": chosen["no_announcement_days"].astype(int),
        "replayable_days_with_carb_entries": chosen["announcement_days"].astype(int),
    })
    return table.sort_values("user_alias").reset_index(drop=True)


def write_day_files(day_rows, run_root):
    """Write each exported person's nma_days.csv from the day rows (raw ids in, alias folders out).

    Returns the number of files written. A person whose export failed has no folder and gets no file.
    """
    written = 0
    for raw_user_id, person_days in day_rows.groupby("_userId"):
        person_folder = os.path.join(run_root, transition.user_alias(raw_user_id))
        if not os.path.isdir(person_folder):
            continue
        person_days.sort_values("day")[DAY_FILE_COLUMNS].to_csv(os.path.join(person_folder, "nma_days.csv"), index=False)
        written += 1
    return written


@contextlib.contextmanager
def nma_provenance():
    """While the transition export writes its outputs, make them describe this cohort: the note
    copied into the bundle as README.md, and the cohort table and cohort SQL named in the run
    manifest. The transition module's own values are put back afterwards."""
    note_root = tempfile.mkdtemp(prefix="loopeval_nma_note_")
    os.makedirs(os.path.join(note_root, "docs"))
    with open(os.path.join(note_root, "docs", "export_hand_over.md"), "w", encoding="utf-8") as note_file:
        note_file.write(BUNDLE_NOTE)
    kept = (transition.PROJECT_DIR, transition.COHORT_TABLE, transition.COHORT_VIEW_SQL)
    transition.PROJECT_DIR = note_root
    transition.COHORT_TABLE = NMA_TABLE
    transition.COHORT_VIEW_SQL = NMA_DAYS_SELECT + WINDOW_CHOICE_SELECT + COHORT_VIEW_SQL
    try:
        yield
    finally:
        transition.PROJECT_DIR, transition.COHORT_TABLE, transition.COHORT_VIEW_SQL = kept
        shutil.rmtree(note_root, ignore_errors=True)


def run(spark, limit=None, workers=transition.WORKERS):
    started_at = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    sys.path.insert(0, transition.FDA_ANALYSIS_DIR)
    etl, provenance = transition._install_loopeval(spark)
    print(f"0. LoopEval ETL at DATA_VERSION {provenance['loopeval_data_version']} (etl.py sha256 {provenance['loopeval_etl_sha256'][:12]}…)")
    chosen, flags = build_nma_cohort(spark)
    tier_frame = flags[flags.tier.isin(transition.TIERS_TO_EXPORT)].sort_values("user_alias")
    if limit:
        tier_frame = tier_frame.head(int(limit))
        print(f"   --limit {limit}: exporting the first {len(tier_frame)} tier users by alias")
    coverage, bridge_stats = transition.build_bridge(spark, tier_frame)
    run_root = os.path.join(transition._output_root(spark), RUN_FOLDER_PREFIX + started_at.replace(":", "").replace("-", "")[:15])
    os.makedirs(run_root, exist_ok=True)
    try:
        results = transition.export_users(etl, tier_frame, run_root, provenance, workers=workers)
        day_files = write_day_files(spark.sql(DAY_FILE_SELECT).toPandas(), run_root)
        window_table(chosen).to_csv(os.path.join(run_root, "nma_windows.csv"), index=False)
        print(f"   nma_days.csv written for {day_files} people; nma_windows.csv written")
        merged = transition.reconcile(spark, tier_frame, results, run_root)
        with nma_provenance():
            zip_path = transition.write_outputs(flags, merged, coverage, bridge_stats, run_root, provenance, started_at)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {transition.BRIDGE_TABLE}")
        spark.sql(f"DROP TABLE IF EXISTS {transition.STAGE_TABLE}")
        print("   scratch tables dropped")
    print(f"done: {run_root} (download the zip beside it)")
    return run_root, zip_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=None, help="export only the first N tier users (trial run)")
    parser.add_argument("--workers", type=int, default=transition.WORKERS)
    arguments, _unknown = parser.parse_known_args()
    try:
        spark = spark  # type: ignore[name-defined]  # noqa: F841 - notebook global
    except NameError:
        sys.path.insert(0, transition.FDA_ANALYSIS_DIR)
        from export_sql_results_to_csv import get_spark
        spark = get_spark()
    run(spark, limit=arguments.limit if arguments.limit is not None else TRIAL_LIMIT, workers=arguments.workers)
