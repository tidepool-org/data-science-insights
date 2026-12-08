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
# The first build of Loop 3, the first to record the insulin type on a dose. The
# insulin class analysis reports its days with no branded dose among the days of
# a known Loop 3 version, and the days with no version record on their own line
# (MC, 2026-12-07, on compiled report draft 9: "Is this among loop 3?").
LOOP_3_MIN_VERSION_INT = 3_000_000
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


# --- Insulin type, insulin class, and age band (the insulin class analysis) ------------
# PLN-RFAI-0001 §7.3 and §7.6; Test Methods, "Confirmed Insulin Class". Loop 3 stamps
# the insulin the user selected in the app on every dose it uploads, under two
# spellings: the plugin route writes "NovoLog", Apple Health "Novolog". A brand is
# compared after one normalisation (first letter upper case, the rest lower case).
#
# The brands that can be the insulin type of a day or of a transition window.
INSULIN_BRANDS = ("Novolog", "Humalog", "Fiasp", "Lyumjev", "Apidra")
# Inhaled insulin a user logs in the app. It is read and counted, and it is never
# the insulin type of a day or of a window.
INHALED_INSULIN_BRANDS = ("Afrezza",)

INSULIN_CLASS_RAPID_ACTING = "RAI"
INSULIN_CLASS_ULTRA_RAPID_ACTING = "URAI"
# Apidra is rapid-acting and not among the insulins of the proposed labeling: its
# days and users are reported apart and enter no comparison.
INSULIN_CLASS_NOT_ON_LABEL = "not on label"
INSULIN_CLASS_OF_BRAND = {
    "Novolog": INSULIN_CLASS_RAPID_ACTING,
    "Humalog": INSULIN_CLASS_RAPID_ACTING,
    "Fiasp": INSULIN_CLASS_ULTRA_RAPID_ACTING,
    "Lyumjev": INSULIN_CLASS_ULTRA_RAPID_ACTING,
    "Apidra": INSULIN_CLASS_NOT_ON_LABEL,
}

# What joins the brands of a day, or of a window, where more than one is listed
# (the separator the dose table uses for a dose's routes).
BRAND_SEPARATOR = "+"

# What a transition window carries in place of a brand when it has no confirmed
# insulin type: its single-brand days show more than one brand, or one of its two
# periods has no single-brand day.
WINDOW_INSULIN_MULTIPLE = "multiple"
WINDOW_INSULIN_NOT_CONFIRMED = "not confirmed"
# A window whose single-brand days carry both rapid-acting brands of the proposed labeling,
# and no other brand, is confirmed in the rapid-acting class and in neither brand's group
# (MC, 2026-12-08: "the rule that keeps a novolog to humalog in-group"). It carries this label
# in place of a brand. Any other pair of brands is "multiple": the categories a user may not
# change between are the rapid-acting class, Fiasp, and Lyumjev.
RAPID_ACTING_BRANDS = tuple(sorted(brand for brand, insulin_class_of_brand in INSULIN_CLASS_OF_BRAND.items()
                                   if insulin_class_of_brand == INSULIN_CLASS_RAPID_ACTING))
WINDOW_INSULIN_BOTH_RAPID_ACTING = "Novolog and Humalog"
# What `window_brands` holds for such a window: the brands in order, joined.
WINDOW_BRANDS_BOTH_RAPID_ACTING = BRAND_SEPARATOR.join(RAPID_ACTING_BRANDS)
# The class of every value a day's or a window's insulin type can take.
INSULIN_CLASS_OF_TYPE = {**INSULIN_CLASS_OF_BRAND, WINDOW_INSULIN_BOTH_RAPID_ACTING: INSULIN_CLASS_RAPID_ACTING}

# The two dosing strategies of a dosing day, as the tables of the insulin class
# analysis spell them.
DOSING_STRATEGY_AUTOBOLUS = "autobolus"
DOSING_STRATEGY_TEMP_BASAL = "temp_basal"

# Age bands of the insulin class analysis: (first year, year the band ends before,
# label); None for a band with no upper end. The first band starts at MIN_AGE_YEARS
# and the adult band at PEDIATRIC_AGE_CUTOFF_YEARS.
AGE_BAND_SPLIT_YEARS = 12
AGE_BANDS = (
    (MIN_AGE_YEARS, AGE_BAND_SPLIT_YEARS, "6-11"),
    (AGE_BAND_SPLIT_YEARS, PEDIATRIC_AGE_CUTOFF_YEARS, "12-17"),
    (PEDIATRIC_AGE_CUTOFF_YEARS, None, "18+"),
)
AGE_BAND_UNKNOWN = "unknown"      # no usable date of birth; such a day or window passes the age criterion
AGE_BAND_BELOW_MINIMUM = "under 6"  # fails the age criterion; labelled so that no age is left without a band
# The age groups a subgroup of the insulin class analysis can take besides one band:
# the pediatric bands together, and every age (an unknown age included).
AGE_GROUP_PEDIATRIC = "6-17"
AGE_GROUP_ALL = "all ages"
PEDIATRIC_AGE_BANDS = tuple(label for _, band_end, label in AGE_BANDS
                            if band_end is not None and band_end <= PEDIATRIC_AGE_CUTOFF_YEARS)

# A subgroup of the dosing days by insulin type is one combination of dosing
# strategy, insulin group, and age group (Test Methods, "Dosing Days by Insulin
# Type"). An insulin group is a class or a brand; an age group is one band, the
# pediatric bands together, or every age. The level columns of the endpoints
# table say which, so a brand and a class, or a band and the pediatric group,
# can never be read as one another. Written by compute_glycemic_endpoints.py
# (mode dosing_days_insulin) and read by the loaders.
INSULIN_GROUP_LEVEL_CLASS = "class"
INSULIN_GROUP_LEVEL_BRAND = "brand"
AGE_GROUP_LEVEL_BAND = "band"
AGE_GROUP_LEVEL_PEDIATRIC = "pediatric"
AGE_GROUP_LEVEL_ALL = "all"
# The key of a row of the endpoints table: a user and a subgroup.
INSULIN_SUBGROUP_COLUMNS = [
    "_userId", "dosing_strategy", "insulin_group_level", "insulin_group", "age_group_level", "age_group",
]


def insulin_brand_sql(raw_brand):
    """SQL for the brand a raw insulin-type string names, in the spelling of
    INSULIN_BRANDS and INHALED_INSULIN_BRANDS; NULL for a NULL and for a string
    that names none of them."""
    normalised = f"INITCAP(LOWER(TRIM({raw_brand})))"
    known = ", ".join(f"'{brand}'" for brand in INSULIN_BRANDS + INHALED_INSULIN_BRANDS)
    return f"(CASE WHEN {normalised} IN ({known}) THEN {normalised} END)"


def insulin_brand(raw_brand):
    """The Python twin of insulin_brand_sql."""
    if raw_brand is None:
        return None
    normalised = str(raw_brand).strip().lower().capitalize()
    return normalised if normalised in INSULIN_BRANDS + INHALED_INSULIN_BRANDS else None


def insulin_class_sql(brand):
    """SQL for the insulin class of a brand of INSULIN_BRANDS, or of a window's
    insulin type (WINDOW_INSULIN_BOTH_RAPID_ACTING is rapid-acting); NULL for
    anything else (no brand, an inhaled insulin, 'multiple', 'not confirmed')."""
    branches = " ".join(f"WHEN '{name}' THEN '{insulin_class}'" for name, insulin_class in INSULIN_CLASS_OF_TYPE.items())
    return f"(CASE {brand} {branches} END)"


def insulin_class(brand):
    """The Python twin of insulin_class_sql."""
    return INSULIN_CLASS_OF_TYPE.get(brand)


def age_band_sql(age_years):
    """SQL for the age band of an age in years as age_years_sql gives it."""
    branches = [f"WHEN {age_years} IS NULL THEN '{AGE_BAND_UNKNOWN}'",
                f"WHEN {age_years} < {AGE_BANDS[0][0]} THEN '{AGE_BAND_BELOW_MINIMUM}'"]
    for _, band_end, label in AGE_BANDS:
        branches.append(f"WHEN {age_years} < {band_end} THEN '{label}'" if band_end is not None else f"ELSE '{label}'")
    return "(CASE " + " ".join(branches) + " END)"


def age_band(age_years):
    """The Python twin of age_band_sql."""
    if age_years is None or age_years != age_years:
        return AGE_BAND_UNKNOWN
    if age_years < AGE_BANDS[0][0]:
        return AGE_BAND_BELOW_MINIMUM
    for _, band_end, label in AGE_BANDS:
        if band_end is None or age_years < band_end:
            return label


# ---------------------------------------------------------------- exercise sessions
# The analysis of preset use and glycemic outcomes during exercise (the exercise presets plan,
# draft 1, 2026-12-07, Drive 510k/claude/exercise_presets/). The section numbers are the plan's.
# A workout is an Apple Health workout record in the device data; a session is one or more
# overlapping workout records of a user taken together (§7.1, §7.2).

EXERCISE_RECORD_TYPE = "physicalActivity"                  # §7.1: the device-data type of a workout record
EXERCISE_DURATION_UNIT_SECONDS = {"seconds": 1, "minutes": 60, "hours": 3600}   # §7.1: the units a duration is read in
EXERCISE_MINIMUM_MINUTES = 20                              # §7.2: the shortest session analyzed: four glucose intervals
EXERCISE_MAXIMUM_MINUTES = 240                             # §7.2: the longest; a longer one is taken as a workout left running
EXERCISE_DURATION_BAND_SHORT_BELOW_MINUTES = 45            # §8.1: the three duration bands of the tables
EXERCISE_DURATION_BAND_LONG_FROM_MINUTES = 90
EXERCISE_DURATION_BAND_SHORT = f"below {EXERCISE_DURATION_BAND_SHORT_BELOW_MINUTES} minutes"     # the labels the tables print
EXERCISE_DURATION_BAND_MIDDLE = f"{EXERCISE_DURATION_BAND_SHORT_BELOW_MINUTES} to below {EXERCISE_DURATION_BAND_LONG_FROM_MINUTES} minutes"
EXERCISE_DURATION_BAND_LONG = f"{EXERCISE_DURATION_BAND_LONG_FROM_MINUTES} minutes or more"
EXERCISE_WINDOW_SESSION = "session"                        # §7.6: the two windows, as glycemic_endpoints_exercise_sessions names them
EXERCISE_WINDOW_AFTER = "after"
# Data check 8.4a: the classes of the override records by the Loop version of their day.
EXERCISE_VERSION_BEFORE_LOOP_3 = "before Loop 3"
EXERCISE_VERSION_LOOP_3 = "Loop 3 or later"
EXERCISE_VERSION_NONE = "day with no version record"
EXERCISE_VERSION_NO_DAY = "not a day of the day table"
EXERCISE_VERSION_NOT_LOOP_TYPE = "type not from Loop"   # no apostrophe: the label sits in a SQL literal
EXERCISE_LOOKBACK_MINUTES = 120                            # §7.5: the time before a session searched for an override that ended
EXERCISE_AFTER_WINDOW_MINUTES = 120                        # §7.6: the window after a session
EXERCISE_GLUCOSE_LOOKBACK_MINUTES = 30                     # §7.6: the starting and the ending glucose are the latest reading this long before the time
EXERCISE_CARBOHYDRATE_LOOKBACK_MINUTES = 60                # §7.6: carbohydrate counted from this long before a session's start to its end
EXERCISE_EARLY_START_MINUTES = 2                           # §8.4: an override started this soon after a session's start (clock check)

EXERCISE_OVERRIDE_TYPES = ("preset", "custom", "preprandial")       # §7.4: the Loop override types analyzed
EXERCISE_OVERRIDE_TYPES_NOT_LOOP = ("physicalActivity", "sleep")    # §7.4: types with no settings and no source application; counted only
EXERCISE_PRESET_TYPES = ("preset", "custom")                        # §7.5: the types that make a session one with a preset
EXERCISE_PREMEAL_TYPE = "preprandial"
# §7.4: Loop keeps a pre-meal override apart from a preset, and runs the two together, so the
# effective end of an override is set by the next override of its own track.
EXERCISE_TRACK_PRESET = "preset or custom"
EXERCISE_TRACK_PREMEAL = "pre-meal"

# §7.4: a preset name is exercise-like when, in lower case, it holds a word that starts with one of
# the stems, one of the whole words, or one of the symbols. The name is used for this and is never reported.
EXERCISE_NAME_STEMS = ("exercis", "workout", "work out", "swim", "bicycl", "cycling", "biking", "jogg", "hiking", "tennis",
                       "soccer", "football", "hockey", "basketball", "baseball", "softball", "volleyball", "lacrosse", "rugby",
                       "skiing", "snowboard", "yoga", "pilates", "zumba", "crossfit", "pickleball", "golf", "danc", "peloton",
                       "cardio", "climb", "sweat", "physical", "athlet", "sport", "marathon", "training", "practice",
                       "weightlift", "treadmill", "elliptical", "hiit", "kayak", "paddl", "surf", "skating", "gymnastic",
                       "karate", "martial", "boxing", "wrestl")
EXERCISE_NAME_WORDS = ("run", "runs", "running", "jog", "bike", "walk", "walking", "hike", "gym", "ski", "row", "rowing", "spin",
                       "lift", "lifting", "weights", "game", "games", "race", "match", "pe", "pt", "active", "activity", "cycle",
                       "train")
EXERCISE_NAME_SYMBOLS = ("🏃", "🚴", "🚵", "🏊", "🏋", "⛹", "🤸", "🧗", "🏄", "🚣", "🤾", "🏌", "⛷", "🏂", "🎾", "⚽", "🏀", "🏈",
                         "⚾", "🏐", "🏒", "🥊", "🧘", "🚶", "🥾", "💪", "🏓", "🏸", "⛸", "🛹")
EXERCISE_NAME_CLASS_EXERCISE = "exercise-like name"
EXERCISE_NAME_CLASS_OTHER = "other name"
EXERCISE_NAME_CLASS_CUSTOM = "custom (no name)"
EXERCISE_NAME_CLASS_PREMEAL = "pre-meal"

# §7.2: the activity type of a workout, from the Apple Health workout type that opens its name
# (the text before " - "). A type not listed here, and a record with no name, is "other".
EXERCISE_ACTIVITY_OTHER = "other"
EXERCISE_ACTIVITY_TYPES = {
    "Walking": "walking", "Hiking": "walking", "Stairs": "walking",
    "Running": "running",
    "Cycling": "cycling",
    "Traditional Strength Training": "strength training", "Functional Strength Training": "strength training",
    "Core Training": "strength training",
    "High Intensity Interval Training": "interval and cardio training", "Mixed Cardio": "interval and cardio training",
    "Mixed Metabolic Cardio Training": "interval and cardio training", "Cross Training": "interval and cardio training",
    "Elliptical": "interval and cardio training", "Rowing": "interval and cardio training",
    "StairClimbing": "interval and cardio training", "Step Training": "interval and cardio training",
    "Jump Rope": "interval and cardio training", "Kick Boxing": "interval and cardio training",
    "Dance": "interval and cardio training",
    "Yoga": "mind-body and flexibility", "Pilates": "mind-body and flexibility", "Flexibility": "mind-body and flexibility",
    "Mind And Body": "mind-body and flexibility", "Tai Chi": "mind-body and flexibility", "Barre": "mind-body and flexibility",
    "Preparation And Recovery": "mind-body and flexibility",
    "Swimming": "swimming and water sports", "Water Fitness": "swimming and water sports",
    "Water Sports": "swimming and water sports", "PaddleSports": "swimming and water sports",
    "Surfing Sports": "swimming and water sports",
}
EXERCISE_ACTIVITY_ORDER = ("walking", "running", "cycling", "strength training", "interval and cardio training",
                           "mind-body and flexibility", "swimming and water sports", EXERCISE_ACTIVITY_OTHER)

# §7.5: the exposure groups of a session, in the order of precedence.
EXERCISE_GROUP_AT_START = "preset at the start"
EXERCISE_GROUP_STARTED_DURING = "preset started during"
EXERCISE_GROUP_ENDED_BEFORE = "preset ended before the start"
EXERCISE_GROUP_PREMEAL_ONLY = "pre-meal override only"
EXERCISE_GROUP_NONE = "no override"
EXERCISE_GROUPS = (EXERCISE_GROUP_AT_START, EXERCISE_GROUP_STARTED_DURING, EXERCISE_GROUP_ENDED_BEFORE,
                   EXERCISE_GROUP_PREMEAL_ONLY, EXERCISE_GROUP_NONE)

# §7.9: the reference setting (MC, 2026-12-07: "say 25% and 130-140", "with a reasonable margin for both").
# Insulin needs are whole percents (§7.4) and target bounds are mg/dL rounded to one decimal, so the
# bounds below are compared inclusively and without a tolerance.
EXERCISE_REFERENCE_NEEDS_PERCENT = 25
EXERCISE_REFERENCE_NEEDS_MARGIN_PERCENT = 10
EXERCISE_REFERENCE_NEEDS_LOW_PERCENT = EXERCISE_REFERENCE_NEEDS_PERCENT - EXERCISE_REFERENCE_NEEDS_MARGIN_PERCENT
EXERCISE_REFERENCE_NEEDS_HIGH_PERCENT = EXERCISE_REFERENCE_NEEDS_PERCENT + EXERCISE_REFERENCE_NEEDS_MARGIN_PERCENT
EXERCISE_REFERENCE_TARGET_LOW_MGDL = 130
EXERCISE_REFERENCE_TARGET_HIGH_MGDL = 140
EXERCISE_REFERENCE_TARGET_MARGIN_MGDL = 10
EXERCISE_REFERENCE_TARGET_LOW_MINIMUM_MGDL = EXERCISE_REFERENCE_TARGET_LOW_MGDL - EXERCISE_REFERENCE_TARGET_MARGIN_MGDL
EXERCISE_REFERENCE_TARGET_LOW_MAXIMUM_MGDL = EXERCISE_REFERENCE_TARGET_LOW_MGDL + EXERCISE_REFERENCE_TARGET_MARGIN_MGDL
EXERCISE_REFERENCE_TARGET_HIGH_MINIMUM_MGDL = EXERCISE_REFERENCE_TARGET_HIGH_MGDL - EXERCISE_REFERENCE_TARGET_MARGIN_MGDL
EXERCISE_REFERENCE_TARGET_HIGH_MAXIMUM_MGDL = EXERCISE_REFERENCE_TARGET_HIGH_MGDL + EXERCISE_REFERENCE_TARGET_MARGIN_MGDL
# §8.3 sensitivity analysis: the same reference setting with half the margins.
EXERCISE_REFERENCE_NARROW_NEEDS_MARGIN_PERCENT = 5
EXERCISE_REFERENCE_NARROW_TARGET_MARGIN_MGDL = 5
EXERCISE_REFERENCE_NARROW_NEEDS_LOW_PERCENT = EXERCISE_REFERENCE_NEEDS_PERCENT - EXERCISE_REFERENCE_NARROW_NEEDS_MARGIN_PERCENT
EXERCISE_REFERENCE_NARROW_NEEDS_HIGH_PERCENT = EXERCISE_REFERENCE_NEEDS_PERCENT + EXERCISE_REFERENCE_NARROW_NEEDS_MARGIN_PERCENT
EXERCISE_REFERENCE_NARROW_TARGET_LOW_MINIMUM_MGDL = EXERCISE_REFERENCE_TARGET_LOW_MGDL - EXERCISE_REFERENCE_NARROW_TARGET_MARGIN_MGDL
EXERCISE_REFERENCE_NARROW_TARGET_LOW_MAXIMUM_MGDL = EXERCISE_REFERENCE_TARGET_LOW_MGDL + EXERCISE_REFERENCE_NARROW_TARGET_MARGIN_MGDL
EXERCISE_REFERENCE_NARROW_TARGET_HIGH_MINIMUM_MGDL = EXERCISE_REFERENCE_TARGET_HIGH_MGDL - EXERCISE_REFERENCE_NARROW_TARGET_MARGIN_MGDL
EXERCISE_REFERENCE_NARROW_TARGET_HIGH_MAXIMUM_MGDL = EXERCISE_REFERENCE_TARGET_HIGH_MGDL + EXERCISE_REFERENCE_NARROW_TARGET_MARGIN_MGDL

# §8.3: the bands of insulin needs (whole percents) and of the own target's midpoint (mg/dL).
# Needs: at or below the first, then up to the second and third, then below 100, at 100, above 100.
EXERCISE_NEEDS_BAND_FIRST_UPPER_PERCENT = 35
EXERCISE_NEEDS_BAND_SECOND_UPPER_PERCENT = 55
EXERCISE_NEEDS_BAND_THIRD_UPPER_PERCENT = 75
EXERCISE_NEEDS_UNCHANGED_PERCENT = 100
# Target midpoint: below the first, then from each bound to below the next, then at or above the last.
EXERCISE_TARGET_BAND_FIRST_MGDL = 110
EXERCISE_TARGET_BAND_SECOND_MGDL = 130
EXERCISE_TARGET_BAND_THIRD_MGDL = 150

EXERCISE_PAIR_MINIMUM_SESSIONS = 1                          # §7.8: covered sessions a user needs in each of two groups to be paired


def _exercise_name_patterns():
    """The three regular expressions of the exercise-like name rule (§7.4), on a lower-case name."""
    stems = "(^|[^a-z])(" + "|".join(EXERCISE_NAME_STEMS) + ")"
    words = "(^|[^a-z])(" + "|".join(EXERCISE_NAME_WORDS) + ")($|[^a-z])"
    symbols = "(" + "|".join(EXERCISE_NAME_SYMBOLS) + ")"
    return stems, words, symbols


def exercise_name_class_sql(name):
    """SQL for the class of a preset name (§7.4): EXERCISE_NAME_CLASS_EXERCISE when the
    lower-case name holds a word starting with a stem, a whole listed word, or a listed
    symbol; EXERCISE_NAME_CLASS_OTHER otherwise. The caller handles a missing name."""
    stems, words, symbols = _exercise_name_patterns()
    return (f"(CASE WHEN LOWER({name}) RLIKE '{stems}' OR LOWER({name}) RLIKE '{words}' "
            f"OR {name} RLIKE '{symbols}' THEN '{EXERCISE_NAME_CLASS_EXERCISE}' "
            f"ELSE '{EXERCISE_NAME_CLASS_OTHER}' END)")


def exercise_name_class(name):
    """The Python twin of exercise_name_class_sql, for the tests."""
    import re
    stems, words, symbols = _exercise_name_patterns()
    lower = name.lower()
    if re.search(stems, lower) or re.search(words, lower) or re.search(symbols, name):
        return EXERCISE_NAME_CLASS_EXERCISE
    return EXERCISE_NAME_CLASS_OTHER


def exercise_activity_type_sql(name):
    """SQL for the activity type of a workout record (§7.1): the Apple Health workout type
    that opens the name (the text before the first " - "), mapped by EXERCISE_ACTIVITY_TYPES;
    EXERCISE_ACTIVITY_OTHER for any other type and for a record with no name."""
    workout_type = f"TRIM(SUBSTRING_INDEX({name}, ' - ', 1))"
    branches = " ".join(f"WHEN '{workout}' THEN '{activity}'" for workout, activity in EXERCISE_ACTIVITY_TYPES.items())
    return f"(CASE {workout_type} {branches} ELSE '{EXERCISE_ACTIVITY_OTHER}' END)"


def exercise_activity_type(name):
    """The Python twin of exercise_activity_type_sql, for the tests."""
    if name is None:
        return EXERCISE_ACTIVITY_OTHER
    return EXERCISE_ACTIVITY_TYPES.get(name.split(" - ", 1)[0].strip(), EXERCISE_ACTIVITY_OTHER)


def exercise_duration_seconds_sql(duration):
    """SQL for the duration of a workout record in seconds (§7.1): the value of the duration
    object in its stated unit (EXERCISE_DURATION_UNIT_SECONDS), NULL for no duration, a value
    that does not parse, or another unit. The value is read as plain JSON or in the wrapped
    forms the extract also holds ($numberDouble, $numberInt)."""
    value = (f"COALESCE(TRY_CAST(get_json_object({duration}, '$.value') AS DOUBLE), "
             f"TRY_CAST(get_json_object({duration}, '$.value.$numberDouble') AS DOUBLE), "
             f"TRY_CAST(get_json_object({duration}, '$.value.$numberInt') AS DOUBLE))")
    branches = " ".join(f"WHEN '{unit}' THEN {value} * {seconds}" for unit, seconds in EXERCISE_DURATION_UNIT_SECONDS.items())
    return f"(CASE LOWER(get_json_object({duration}, '$.units')) {branches} END)"
