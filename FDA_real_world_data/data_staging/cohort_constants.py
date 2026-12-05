"""The cohort thresholds and the diagnosis-group rule, defined once.

Every staging script and every analysis loader that applies an inclusion
criterion imports its threshold from here, so no value is typed twice
(docs/pipeline_map.md section 8, item 2). The values are PLN-1001's, as the
loaders carried them until 2026-11-05; the comments say where each comes from.

Imported on Databricks by the staging scripts (the data_staging directory is
on sys.path when a script runs from the Run button or through a driver) and
locally by analysis/utils/data_loading.py, which adds this directory to the
path itself.
"""

import math

# --- The device data the staging reads (MC, 2026-12-04) -----------------------------
# The raw device-data table holds every donor's records. The analyses concern
# the users of Loop only, so export_loop_user_records.py copies every row and
# every column of every Loop user (loop_user_records_users_sql below) into one
# table, and the staging scripts read that table. READ_LOOP_USER_RECORDS is
# the one switch: True reads the copy, False reads the raw table as the staging
# did until 2026-12-04, which is how the two are compared table for table.
RAW_DEVICE_DATA_TABLE = "dev.default.bddp_sample_all_2"
LOOP_USER_RECORDS_TABLE = "dev.fda_510k_rwd.loop_user_records"
# One partner identifier per user (jaeb_link_sql below), built from the raw
# table by export_loop_user_records.py because its tie-break ranks across
# every donor; the stable-autobolus and durability cohort tables read it.
JAEB_USER_LINK_TABLE = "dev.fda_510k_rwd.jaeb_user_link"
READ_LOOP_USER_RECORDS = True
# The default input of every staging script that reads device data.
DEVICE_DATA_TABLE = LOOP_USER_RECORDS_TABLE if READ_LOOP_USER_RECORDS else RAW_DEVICE_DATA_TABLE

# --- Glucose units ----------------------------------------------------------------
# The extract stores glucose in mmol/L. Every staging script converts a glucose
# reading, a preset's target, a correction range, and a pump setting to mg/dL
# with this one factor, the molar mass of glucose in mg per mmol, divided by
# ten for the decilitre (MC, 2026-12-03). Until then the factor was 18.018
# (and 18.016 in the pump-settings guardrail check before that), which staged
# a device reading of exactly 180 or 250 mg/dL a few hundredths above the
# bound, on the wrong side of the time-in-range and time-above-250 tests
# (exploratory/glucose_boundary_readings.sql).
MMOL_TO_MGDL = 18.01559
# A glucose reading is rounded to the whole mg/dL, the unit the sensors report
# in, so a reading at a range bound is staged at the bound. A target, a
# correction range, and a pump setting are rounded to one decimal: a user who
# works in mmol/L enters values between whole mg/dL, and one decimal keeps
# them apart while removing the floating-point remainder of the conversion,
# so a value entered at a guardrail limit compares as equal to it.
READING_DECIMALS = 0
SETTING_DECIMALS = 1


def reading_mgdl_sql(mmol_expression):
    """SQL for a glucose reading in mg/dL from an expression in mmol/L."""
    return f"ROUND(({mmol_expression}) * {MMOL_TO_MGDL}, {READING_DECIMALS})"


def setting_mgdl_sql(mmol_expression):
    """SQL for a target, a correction range bound, or a pump setting in mg/dL
    from an expression in mmol/L."""
    return f"ROUND(({mmol_expression}) * {MMOL_TO_MGDL}, {SETTING_DECIMALS})"


def setting_mgdl(mmol_value):
    """The same conversion for a value already in Python; None stays None."""
    return round(mmol_value * MMOL_TO_MGDL, SETTING_DECIMALS) if mmol_value is not None else None

# --- A preset's insulin needs -------------------------------------------------------
# Loop records a preset's one "overall insulin needs" setting as three linked
# scale factors: the basal rate factor f, and the carbohydrate ratio and
# insulin sensitivity factors, both 1/f. The three move together, so one is
# read: the basal rate scale factor. A preset that records no factor changes
# the glucose target only and leaves insulin needs at 100%, so its needs are 1
# (MC, 2026-12-03: "It's really one scale factor for insulin needs"; "only one
# needs to be read they move together"). Until then the dose-response and
# extreme-preset stagings fell back to 1/CR, then 1/ISF, and left the needs
# missing when no factor was recorded, while the guardrail check read the
# basal factor alone.
PRESET_NEEDS_WITH_NO_FACTOR = 1.0


def preset_insulin_needs_sql(basal_rate_scale_factor_expression):
    """SQL for a preset's insulin needs as a fraction of scheduled therapy:
    the basal rate scale factor when one is recorded, PRESET_NEEDS_WITH_NO_FACTOR
    otherwise. A factor of zero or below is not a recorded factor and is ignored
    (MC, 2026-12-04; no such value was in the data when the rule was made)."""
    factor = basal_rate_scale_factor_expression
    return f"COALESCE(CASE WHEN {factor} > 0 THEN {factor} END, {PRESET_NEEDS_WITH_NO_FACTOR})"


# --- Glucose readings -------------------------------------------------------------
# A reading is plausible from 38 to 500 mg/dL (export_cbg_from_loop.py marks
# each reading, and keeps them all). Every population's endpoints, coverage
# count, and starting glucose read the plausible readings only (MC,
# 2026-12-03: "All analyses should update to leave those recordings out");
# until then the 14-day periods and the preset activations read every reading.

# --- The transition window ----------------------------------------------------
# A window is two 14-day periods (PLN-1001 §7, the temporary-basal period
# then the automated-bolus period).
SEGMENT_DAYS = 14
# CGM readings a 5-minute sensor produces in a day.
SAMPLES_PER_DAY = 288
# A period needs 70% of the readings a full 14 days would hold (PLN-1001
# §7.4; MC, 2026-10-30: "The only thing fixed at 70 is CGM coverage"). The
# count truncates, as the loader always did (2,822 readings). The readings
# counted are the plausible ones (2026-12-03).
MIN_CGM_COVERAGE = 0.70
MIN_CBG_COUNT = int(SEGMENT_DAYS * SAMPLES_PER_DAY * MIN_CGM_COVERAGE)
# The outcome window of a preset activation runs from the activation to this
# many hours after its end (export_cbg_from_overrides.py). Glycemic outcomes
# are computed for an activation only when the window holds MIN_CGM_COVERAGE
# of the readings its length would hold at one per five minutes (MC,
# 2026-12-03: "Glucose coverage also needs to be applied if we're doing
# glycemic outcomes"); until then an activation needed only a starting
# glucose, and its outcomes could rest on a few readings.
ACTIVATION_TAIL_HOURS = 2
CGM_SAMPLE_SECONDS = 300
# A single day's coverage floor, in readings, truncated the same way (201).
# The autobolus-day cohort table carries it for every Loop user's day, and
# PLN-1008 reads that table since 2026-11-17 (its own copy rounded up to
# 202; MC: one rule).
MIN_DAILY_CBG_COUNT = int(SAMPLES_PER_DAY * MIN_CGM_COVERAGE)

# --- The Loop version gate ------------------------------------------------------
# Loop 3.4.0 changed the algorithm under study, so a window must end on a
# build below it. `version_int` is major*1000000 + minor*1000 + patch.
MAX_LOOP_VERSION_INT = 3_004_000
# A window with no parsable Loop version is judged on its end date: Loop
# 3.4.0 was released on 2024-07-13 (GitHub LoopKit/Loop v3.4.0), so a window
# ending before that date can only have run an earlier build (MC,
# 2026-10-29: "It should be evaluated based on date if the version is
# missing").
MAX_SEG2_END_DATE = "2024-07-13"

# --- The age gate -----------------------------------------------------------------
# The Loop automated-bolus indication starts at 6 years; a user whose date of
# birth is unknown is kept (PLN-1001 §6; the loaders since 2026-07-30).
MIN_AGE_YEARS = 6
# An age is the years from the date of birth to the day in question, to one
# decimal. A date of birth that gives a negative age or one above this bound
# is corrupt, and the age is unknown (NULL) in every population (MC,
# 2026-11-17: "ages nulled when negative or implausible"); the age gate then
# keeps the user as it keeps an unknown date of birth. Until 2026-11-17 only
# PLN-1008 nulled, and a negative age failed the FDA gate.
MAX_PLAUSIBLE_AGE_YEARS = 120
# PLN-1008 §7.6 reports children and adults apart at this cutoff.
PEDIATRIC_AGE_CUTOFF_YEARS = 18
# PLN-1008 §7.1: a user contributes at least this many eligible days.
MIN_USER_ELIGIBLE_DAYS = 10

# Hypoglycemic-event detection (compute_glycemic_endpoints.py): two readings
# more than this many minutes apart are not consecutive, so a run of readings
# does not continue across a sensor dropout and an open event is closed at
# one. In every population since 2026-12-04 (MC: "The limit should apply
# everywhere"; NMA decision D43); until then only the outcomes by guardrail
# group and the dose-response episodes applied it.
HYPOGLYCEMIC_EVENT_MAX_GAP_MINUTES = 15

# The day boundary sensitivity analysis of the user-days with and without meal
# announcement (MC, 2026-12-04; NMA decision D45): a day is the UTC date
# (decision D29), and the analysis is repeated with the day beginning this
# many hours after midnight UTC. Each shift has its own tables, named with
# day_shift_suffix.
DAY_BOUNDARY_SHIFT_HOURS = (3, 6)

# A preset is matched across two periods when each holds at least this many of
# the user's covered activations of it: by name for the primary comparison of
# outcomes during activation (export_overrides_from_transitions.py), by name
# and parameters for its sensitivity (analysis/utils/data_loading.py).
MATCHED_PRESET_MINIMUM_ACTIVATIONS = 2

# --- Carbohydrate entries (analysis 8-8) ------------------------------------
# A food record is a carbohydrate entry when its net grams are plausible: at
# least 1 g and at most 150 g (analysis 8-8's per-entry filter, a literal
# there until 2026-11-05). Since 2026-11-17 the bounds apply where the entries
# are read from the extract (carb_entries_sql), for every plan: a 0 g record
# is not an entry (MC, 2026-11-17: "0 should not count as a carb entry, and a
# ceiling of 150"), so PLN-1008's carb-entry count and the transition cohort's
# carbohydrate data agree on what an entry is.
CARB_ENTRY_MIN_GRAMS = 1
CARB_ENTRY_MAX_GRAMS = 150

# --- Diagnosis groups (MC, 2026-10-29 and 2026-11-03) ---------------------------
# Every population carries its users' diagnosis group; the type-1 cohort is
# the primary result, and every group is reported beside it. A JAEB study
# member is type 1 by definition; one whose profile label reads LADA is
# "type1 with LADA label", kept in the primary cohort and drawn in the LADA
# series.
TYPE1_DX = "type1"
TYPE2_DX = "type2"
# The raw profile label that reads LADA (export_user_diagnosis_type.py).
LADA_PATTERN = "%lada%"
DIAGNOSIS_GROUPS = ("type1", "type1 with LADA label", "lada", "type2", "other", "unknown")
# Today's type-1 gate, diagnosis_type = 'type1', which admits the
# LADA-labelled JAEB members with the rest.
PRIMARY_DIAGNOSIS_GROUPS = ("type1", "type1 with LADA label")
# Every user whose profile label reads LADA, inside JAEB or outside it.
LADA_DIAGNOSIS_GROUPS = ("lada", "type1 with LADA label")


def diagnosis_group_sql(diagnosis_type, is_lada):
    """The diagnosis-group rule as one SQL CASE over two expressions.

    `diagnosis_type` is the lookup's resolved diagnosis (JAEB members are
    'type1'); `is_lada` is a boolean expression that is true when the raw
    profile label reads LADA. The CASE and the Python twin below are pinned
    to each other by testing/data_staging/test_cohort_constants_offline.py.
    """
    return (
        "CASE "
        f"WHEN {diagnosis_type} = '{TYPE1_DX}' AND {is_lada} THEN 'type1 with LADA label' "
        f"WHEN {diagnosis_type} = '{TYPE1_DX}' THEN 'type1' "
        f"WHEN {is_lada} THEN 'lada' "
        f"WHEN {diagnosis_type} = '{TYPE2_DX}' THEN 'type2' "
        f"WHEN {diagnosis_type} IS NULL THEN 'unknown' "
        "ELSE 'other' END"
    )


def is_lada_sql(diagnosis_patients, diagnosis_seagull):
    """True when the raw profile label, patients first then seagull, reads LADA.

    The same expression export_user_diagnosis_type.py writes as `is_lada`; a
    lookup staged before that column existed (a vintage copy) is read through
    this expression on its label columns.
    """
    return (
        f"COALESCE(LOWER(COALESCE({diagnosis_patients}, {diagnosis_seagull})) "
        f"LIKE '{LADA_PATTERN}', FALSE)"
    )


def diagnosis_group(diagnosis_type, is_lada):
    """The Python twin of diagnosis_group_sql, for frames already in pandas."""
    missing = diagnosis_type is None or (
        isinstance(diagnosis_type, float) and math.isnan(diagnosis_type)
    )
    if not missing and diagnosis_type == TYPE1_DX and is_lada:
        return "type1 with LADA label"
    if not missing and diagnosis_type == TYPE1_DX:
        return "type1"
    if is_lada:
        return "lada"
    if not missing and diagnosis_type == TYPE2_DX:
        return "type2"
    if missing:
        return "unknown"
    return "other"


def jaeb_link_sql(jaeb_table, bddp_table):
    """One partner identifier per Loop user, from the upload linkage.

    The JAEB study's `PtID` reaches a Tidepool user through `uploadID`
    (jaeb_upload_to_userid joined to the extract on uploadID), the linkage
    analyses 8-6 and 8-7 each wrote inline until 2026-11-05. Where a PtID
    maps to more than one user the lowest user id keeps it, and where a user
    carries more than one PtID the lowest PtID is kept, so the mapping is
    one to one and a re-run reproduces it. Yields `_userId`, `jaeb_pt_id`.
    """
    return f"""
      SELECT _userId, MIN(PtID) AS jaeb_pt_id
      FROM (
        SELECT PtID, _userId,
               ROW_NUMBER() OVER (PARTITION BY PtID ORDER BY _userId) AS user_rank
        FROM (
          SELECT DISTINCT j.PtID, b._userId
          FROM {jaeb_table} j
          INNER JOIN {bddp_table} b ON j.uploadID = b.uploadID
          WHERE j.PtID IS NOT NULL AND b._userId IS NOT NULL
        )
      )
      WHERE user_rank = 1
      GROUP BY _userId
    """


def loop_version_gate_sql(version_int, end_date, zero_version_is_missing=True):
    """The Loop version gate as a SQL predicate.

    A known version passes below MAX_LOOP_VERSION_INT. A missing version is
    judged on the date: the window must end before MAX_SEG2_END_DATE. Since
    2026-10-30 the staging writes NULL for a version it cannot parse and the
    gate also sends a 0 (the value the staging wrote before) to the date
    rule. The issued documents' vintage was gated with 0 passing as a known
    version (the loader before 2026-10-30), which `zero_version_is_missing
    = False` reproduces for the issued-vintage cohort tables.
    """
    if zero_version_is_missing:
        known = f"({version_int} IS NOT NULL AND {version_int} > 0)"
        missing = f"({version_int} IS NULL OR {version_int} = 0)"
    else:
        known = f"({version_int} IS NOT NULL)"
        missing = f"({version_int} IS NULL)"
    return (
        f"(({known} AND {version_int} < {MAX_LOOP_VERSION_INT}) "
        f"OR ({missing} AND {end_date} < DATE '{MAX_SEG2_END_DATE}'))"
    )


def age_gate_sql(age_years):
    """The age gate as a SQL predicate: at least MIN_AGE_YEARS, or unknown."""
    return f"({age_years} >= {MIN_AGE_YEARS} OR {age_years} IS NULL)"


def age_years_sql(day, dob):
    """The age in years on `day` from `dob` as a SQL expression, cut to one
    decimal (never rounded up); NULL when the date of birth is unknown or gives
    a negative age or one above MAX_PLAUSIBLE_AGE_YEARS. Every staging script
    that computes an age uses it.

    The age is cut and not rounded (2026-12-04, NMA decision D39) so that a
    comparison of the stored age with a whole number of years gives the answer
    the unrounded age gives: a user is at least MIN_AGE_YEARS on the stored age
    exactly when the user is on the unrounded age, and likewise below
    PEDIATRIC_AGE_CUTOFF_YEARS. Rounding passed a user up to 18 days short of
    the minimum age. The stored age keeps one decimal, so the date of birth
    cannot be recovered from it and the day."""
    raw = f"(DATEDIFF({day}, {dob}) / 365.25)"
    return (f"(CASE WHEN {dob} IS NULL THEN NULL "
            f"WHEN {raw} < 0 OR {raw} > {MAX_PLAUSIBLE_AGE_YEARS} THEN NULL "
            f"ELSE FLOOR({raw} * 10) / 10 END)")


def years_with_diabetes_sql(day, diagnosis_date):
    """The years from `diagnosis_date` to `day` as a SQL expression, cut to one
    decimal like the age (age_years_sql); NULL when the date of diagnosis is
    unknown or gives a negative duration or one above MAX_PLAUSIBLE_AGE_YEARS.
    Every staging script that computes years with diabetes uses it (MC,
    2026-12-04: "Add a plausibility rule"; NMA decision D41). Until then a
    date of diagnosis after the day gave a negative value, which the subgroup
    analysis placed in its lowest band."""
    raw = f"(DATEDIFF({day}, {diagnosis_date}) / 365.25)"
    return (f"(CASE WHEN {diagnosis_date} IS NULL THEN NULL "
            f"WHEN {raw} < 0 OR {raw} > {MAX_PLAUSIBLE_AGE_YEARS} THEN NULL "
            f"ELSE FLOOR({raw} * 10) / 10 END)")


def carb_entries_sql(bddp_table):
    """The carbohydrate entries of the extract as a SQL subquery: one row per
    food record whose net carbohydrate reading is in [CARB_ENTRY_MIN_GRAMS,
    CARB_ENTRY_MAX_GRAMS], duplicates (the same user, time, and grams) collapsed
    to the latest created. Columns: _userId, carb_timestamp, carb_grams. Both
    carbohydrate exports read entries through it, so the dedup and the bounds
    are written once."""
    return f"""(
      SELECT _userId, carb_timestamp, carb_grams
      FROM (
        SELECT _userId, carb_timestamp, carb_grams,
               ROW_NUMBER() OVER (
                 PARTITION BY _userId, carb_timestamp, carb_grams
                 ORDER BY created_timestamp DESC
               ) AS rn
        FROM (
          SELECT _userId,
                 TRY_CAST(time_string AS TIMESTAMP) AS carb_timestamp,
                 TRY_CAST(get_json_object(nutrition, '$.carbohydrate.net') AS DOUBLE) AS carb_grams,
                 created_timestamp
          FROM {bddp_table}
          WHERE type = 'food'
            AND nutrition IS NOT NULL
            AND TRY_CAST(time_string AS TIMESTAMP) IS NOT NULL
        )
        WHERE carb_grams BETWEEN {CARB_ENTRY_MIN_GRAMS} AND {CARB_ENTRY_MAX_GRAMS}
      )
      WHERE rn = 1
    )"""


# --- Source markers (docs/dose_markers_in_code_2026-10-30.md) -----------------
# Where a record came from, read from its origin JSON: the Apple Health source
# name (Loop writes its own name there) and the app identifier of a record Loop
# uploaded directly. The dose classifier and the PLN-1008 total-daily-dose
# export read the same two fields through these.
HEALTH_SOURCE_NAME_LOOP = "Loop"
LOOP_APP_IDENTIFIER = "com.loopkit.Loop"


def health_source_name_sql(origin):
    """The Apple Health source name of a record, from its origin JSON."""
    return f"get_json_object({origin}, '$.payload.sourceRevision.source.name')"


def app_identifier_sql(origin):
    """The app identifier of a record, from its origin JSON."""
    return f"get_json_object({origin}, '$.name')"


def loop_health_source_sql(origin):
    """True for a record whose Apple Health source is named Loop."""
    return f"{health_source_name_sql(origin)} = '{HEALTH_SOURCE_NAME_LOOP}'"


def loop_app_identifier_sql(origin):
    """True for a record Loop uploaded directly, under its own app identifier."""
    return f"{app_identifier_sql(origin)} = '{LOOP_APP_IDENTIFIER}'"


# --- Who is a Loop user ---------------------------------------------------------
def dose_classifier_users_sql(device_data_table):
    """The users the dose classifier reads, as a SQL query of `_userId`: a
    user with a Loop dosing decision, a bolus or basal uploaded by the Tidepool
    plugin (a record with an origin version that did not come through Apple
    Health), or an Apple Health bolus or basal carrying a LoopKit key.
    export_loop_dose_classification.py's `loop_users` is this query, word for
    word as the script carried it until 2026-12-04."""
    return f"""
      SELECT _userId FROM {device_data_table}
      WHERE type = 'dosingDecision' AND reason = 'loop'
      UNION
      SELECT _userId FROM {device_data_table}
      WHERE type IN ('bolus', 'basal')
        AND get_json_object(origin, '$.version') IS NOT NULL
        AND COALESCE(get_json_object(origin, '$.name'), '') <> 'com.apple.HealthKit'
      UNION
      SELECT _userId FROM {device_data_table}
      WHERE type IN ('bolus', 'basal')
        AND get_json_object(origin, '$.name') = 'com.apple.HealthKit'
        AND payload LIKE '%com.loopkit.InsulinKit.%'"""


def loop_user_records_users_sql(raw_device_data_table):
    """The users whose records export_loop_user_records.py copies, as a SQL
    query of `_userId`: the widest set any staging script reads. It is the
    dose classifier's three routes and the two source markers the total daily
    dose export reads on its own (a bolus or basal whose Apple Health source
    is named Loop, or one under Loop's app identifier), so that export finds
    every record it found in the raw table.
    Every other staging script but one reads device data only for users of
    the dose classification or the day table, who are inside the first three
    routes; the one, export_correction_range_history.py, says in its docstring
    which of its rows the copy leaves out and why nothing reads them.
    A user's membership depends on the user's own records alone, so the same
    query run on the copy returns the same users."""
    return f"""{dose_classifier_users_sql(raw_device_data_table)}
      UNION
      SELECT _userId FROM {raw_device_data_table}
      WHERE type IN ('bolus', 'basal')
        AND {loop_health_source_sql('origin')}
      UNION
      SELECT _userId FROM {raw_device_data_table}
      WHERE type IN ('bolus', 'basal')
        AND {loop_app_identifier_sql('origin')}"""


# --- Aliases at an export (NMA decision D16; the analysis bundle, 2026-11-19) ----
# A raw user id never leaves Databricks. Every export that a laptop reads replaces
# it with a salted SHA-256, truncated: the same user carries the same alias in every
# table and every report, so the files still join. The salt lives in source, which
# removes the identifier but is not secret against someone holding the raw ids; it
# moves to a Databricks secret scope before anything is shared outside (D16).
USERID_SALT = "pln1008-nma-v1"
ALIAS_HEX_LENGTH = 16


def alias_sql(column, prefix="u"):
    """A SQL expression for the alias of `column`: the prefix and the first hex characters
    of the salted hash, NULL for a NULL. 'u' marks a user, 'p' a partner's participant id."""
    return (f"CASE WHEN {column} IS NULL THEN NULL ELSE concat('{prefix}', substr(sha2(concat(CAST({column} AS STRING), "
            f"'{USERID_SALT}'), 256), 1, {ALIAS_HEX_LENGTH})) END")


# --- The day a record falls on ------------------------------------------------
def _checked_day_shift(day_shift_hours):
    """The shift as a whole number of hours from 0 to 23; anything else raises."""
    if isinstance(day_shift_hours, bool) or not isinstance(day_shift_hours, int) or not 0 <= day_shift_hours <= 23:
        raise ValueError(f"the day shift is a whole number of hours from 0 to 23, not {day_shift_hours!r}")
    return day_shift_hours


def day_shift_suffix(day_shift_hours):
    """The table-name suffix of a day-shifted build: '' for the primary (no
    shift), '_dayshift3h' for a day that begins 3 hours after midnight UTC."""
    hours = _checked_day_shift(day_shift_hours)
    return f"_dayshift{hours}h" if hours else ""


def day_of_time_sql(time, day_shift_hours=0):
    """The day a timestamp falls on, as a SQL expression: its UTC date, or with
    a shift the UTC date of the time less the shift, so that the day begins
    `day_shift_hours` after midnight UTC (a record at 02:00 UTC belongs to the
    previous day under a shift of 3)."""
    hours = _checked_day_shift(day_shift_hours)
    if hours == 0:
        return f"CAST({time} AS DATE)"
    return f"CAST({time} - INTERVAL {hours} HOURS AS DATE)"


def day_of_time_string_sql(time_string, day_shift_hours=0):
    """The day a record's time string falls on. With no shift it is the date
    the string begins with, as the staging has always taken it (a string in
    another format gives NULL). With a shift the string is parsed as a
    timestamp and day_of_time_sql applies; the scripts that use this keep only
    records whose string parses."""
    hours = _checked_day_shift(day_shift_hours)
    if hours == 0:
        return f"TRY_CAST(LEFT({time_string}, 10) AS DATE)"
    return day_of_time_sql(f"TRY_CAST({time_string} AS TIMESTAMP)", hours)
