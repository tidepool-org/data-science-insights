"""Build a deterministic BDDP-shaped synthetic table for integration tests.

`build(spark, bddp_table)` writes one Unity Catalog table whose rows mimic
`dev.default.bddp_sample_all_2`. Each `_userId` is a named archetype that
exercises a specific cohort-filter branch or analysis condition; see
`archetypes.md` for the catalog.

Auxiliary tables (`bddp_user_dates`, `user_gender`, `jaeb_upload_to_userid`)
are written by `build_user_dates(...)`, `build_user_gender(...)`,
`build_jaeb_link(...)`. Each integration test calls these via
`run_pipeline.run(spark)`.

All transition users span 28 days starting `2024-01-01`. Stable-AB and
durability users span their own windows. Loop version defaults to `3.2.0`
(below the 3.4.0 cohort cutoff). cbg readings are at exact 5-minute cadence
to satisfy the 70%-coverage gate (>=2,822 readings per 14-day segment).
"""

import json
from datetime import date, datetime, timedelta

import pandas as pd


SEG1_START = date(2024, 1, 1)
SEG1_END = date(2024, 1, 14)
SEG2_START = date(2024, 1, 15)
SEG2_END = date(2024, 1, 28)
SEG3_START = date(2024, 1, 29)
SEG3_END = date(2024, 2, 11)
WINDOW_END = date(2024, 2, 11)

# Stable-AB and durability windows live later so they don't collide with
# transition fixtures (a single _userId could in principle have both, but
# we keep them disjoint per-user for clarity).
STABLE_START = date(2024, 6, 1)
DURABILITY_ADOPT_DAY = date(2024, 6, 15)

# IR-1002 (guardrail-group) window: 28 days, disjoint from every other window.
# The length is pinned from both sides. At least 28 days so these users anchor
# a candidate 28-day window — test_analysis_6_3a pins that funnel stage EXACTLY
# against the full Loop-user count, so a shorter window silently breaks the
# §6.3 cohort-flow test. At most ~35 days so they still cannot produce a
# stable-AB segment (needs a fully-AB 14-day window starting ≥30 days after
# first AB, i.e. ≥44 days) or a durability outcome (needs ≥56 days follow-up).
# Being ~all-AB, they also fail the window rule (the first period needs 12 of 14
# temp-basal days), so they enter no §8 analysis cohort.
IR1002_START = date(2024, 9, 2)
IR1002_DAYS = 28

# IR-6B (preset dose-response) window: 28 days, disjoint from every other
# fixture window. The length is pinned from both sides exactly like
# IR1002_START: at least 28 days of daily dosing so every user anchors a
# candidate 28-day window (test_analysis_6_3a pins that funnel stage exactly
# against the full Loop-user count), and
# at most ~35 days so no stable-AB segment (needs a fully-AB 14-day window
# starting ≥30 days after first AB) and no durability outcome (needs ≥56 days
# follow-up; test_analysis_8_7 pins eligible users at exactly 2) can form.
# All-AB from day 0, so no TB→AB transition segment forms either (seg1 holds
# no temp-basal day; the window rule needs 12 of 14) — these users reach only the
# IR-1002 universes (as additional guardrail-group members; every IR-2/IR-3
# assertion is per-user or relative) and IR-6B's C2 series.
IR6B_START = date(2024, 11, 4)
IR6B_DAYS = 28

# Plugin-only Loop 3.2 window (execution plan Step 2 item 1), disjoint from
# every other fixture window. Loop 3.2 uploaded its automated boluses with
# subType normal and a record id ending in bolus/automated: the first rule of
# today's day classifier (a Loop decision, subType other than normal) misses
# them, and the plugin's automated record id catches them.
PLUGIN32_START = date(2025, 1, 6)
PLUGIN32_VERSION = "3.2.0"

DEFAULT_VERSION = "3.2.0"
MMOL_PER_MGDL = 1.0 / 18.01559
TZ_OFFSET_MIN = -300  # UTC-5 (EST); single TZ for all synthetic users

# An override record as the device data type it: a deviceEvent of subtype
# pumpSettingsOverride, its kind in overrideType ("preset" for a named preset).
OVERRIDE_RECORD_TYPE = "deviceEvent"
OVERRIDE_RECORD_SUBTYPE = "pumpSettingsOverride"
OVERRIDE_TYPE_PRESET = "preset"
OVERRIDE_TYPE_CUSTOM = "custom"
OVERRIDE_TYPE_PREMEAL = "preprandial"
OVERRIDE_TYPE_SLEEP = "sleep"
# An Apple Health workout record (cohort_constants.EXERCISE_RECORD_TYPE).
WORKOUT_RECORD_TYPE = "physicalActivity"

# Every BDDP column the staging scripts read. Rows are dicts; we fill missing
# columns with None and pass BDDP_SCHEMA explicitly to createDataFrame so
# Spark preserves columns that are all-None across the fixture (Databricks
# Connect's pandas→Arrow path silently drops all-None columns when the schema
# is inferred; see databricks_connect_all_none_drop memo).
BDDP_COLUMNS = [
    "_userId",
    "time_string",
    "created_timestamp",
    "timezoneOffset",
    "type",
    "subType",
    "reason",
    "value",
    "normal",
    "recommendedBolus",
    "recommendedBasal",
    "origin",
    "payload",
    "nutrition",
    "food",
    "overridePreset",
    "basalRateScaleFactor",
    "carbRatioScaleFactor",
    "insulinSensitivityScaleFactor",
    "bgTarget",
    "duration",
    "basalSchedules",
    "activeSchedule",
    "bgTargets",
    "insulinSensitivities",
    "insulinSensitivity",
    "carbRatios",
    "carbRatio",
    "basal",
    "bolus",
    "bgSafetyLimit",
    "bgTargetPreprandial",
    "bgTargetPhysicalActivity",
    "uploadID",
    # read by data_staging/export_loop_dose_classification.py
    "deliveryType",
    "rate",
    "suppressed",
    "insulinFormulation",
    # the exercise staging (export_exercise_overrides.py, export_exercise_sessions.py): the
    # workout record's name, the override record's type, and the workout's reported
    # intensity (carried as the device data carry it; no staging reads it yet)
    "name",
    "overrideType",
    "reportedIntensity",
]

BDDP_SCHEMA = (
    "`_userId` string, "
    "`time_string` string, "
    "`created_timestamp` string, "
    "`timezoneOffset` bigint, "
    "`type` string, "
    "`subType` string, "
    "`reason` string, "
    "`value` double, "
    "`normal` double, "
    "`recommendedBolus` string, "
    "`recommendedBasal` string, "
    "`origin` string, "
    "`payload` string, "
    "`nutrition` string, "
    "`food` string, "
    "`overridePreset` string, "
    "`basalRateScaleFactor` double, "
    "`carbRatioScaleFactor` double, "
    "`insulinSensitivityScaleFactor` double, "
    "`bgTarget` string, "
    "`duration` string, "
    "`basalSchedules` string, "
    "`activeSchedule` string, "
    "`bgTargets` string, "
    "`insulinSensitivities` string, "
    "`insulinSensitivity` string, "
    "`carbRatios` string, "
    "`carbRatio` string, "
    "`basal` string, "
    "`bolus` string, "
    "`bgSafetyLimit` double, "
    "`bgTargetPreprandial` string, "
    "`bgTargetPhysicalActivity` string, "
    "`uploadID` string, "
    "`deliveryType` string, "
    "`rate` double, "
    "`suppressed` string, "
    "`insulinFormulation` string, "
    "`name` string, "
    "`overrideType` string, "
    "`reportedIntensity` string"
)


def _row(**fields):
    """Build one BDDP row dict with every column populated (None as default)."""
    base = {c: None for c in BDDP_COLUMNS}
    base.update(fields)
    base.setdefault("timezoneOffset", TZ_OFFSET_MIN)
    if "time_string" in fields and base.get("created_timestamp") is None:
        base["created_timestamp"] = base["time_string"]
    return base


def _iso(dt):
    """ISO-8601 with 'Z' suffix; what bddp_sample_all_2.time_string carries."""
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _origin(version, source_name=None):
    payload = {"version": version}
    if source_name:
        payload["payload"] = {"sourceRevision": {"source": {"name": source_name}}}
    return json.dumps(payload)


_AUTO_PAYLOAD = json.dumps(
    {"com.loopkit.InsulinKit.MetadataKeyAutomaticallyIssued": 1}
)


# ---------------------------------------------------------------------------
# Per-event row emitters
# ---------------------------------------------------------------------------


def _cbg_rows(user_id, day, mgdl_values, version=DEFAULT_VERSION):
    """288 readings × 1 day at 5-min cadence; mgdl_values must have len == 288."""
    if len(mgdl_values) != 288:
        raise ValueError(f"need 288 cbg values per day, got {len(mgdl_values)}")
    base_dt = datetime(day.year, day.month, day.day, 0, 0, 0)
    return [
        _row(
            _userId=user_id,
            time_string=_iso(base_dt + timedelta(minutes=5 * i)),
            type="cbg",
            value=mgdl_values[i] * MMOL_PER_MGDL,
            origin=_origin(version),
        )
        for i in range(288)
    ]


def _cbg_rows_with_gaps(user_id, day, mgdl_values, version=DEFAULT_VERSION):
    """Like _cbg_rows, but a None entry emits NO reading at that index.

    Used by IR-6B archetypes to knock readings out of a specific clock span
    (e.g. the 30-minute starting-glucose lookback) while the rest of the day
    keeps the exact 5-minute cadence. Still demands a full 288-slot list so
    the index↔time-of-day arithmetic stays explicit at the call site.
    """
    if len(mgdl_values) != 288:
        raise ValueError(f"need 288 cbg slots per day, got {len(mgdl_values)}")
    base_dt = datetime(day.year, day.month, day.day, 0, 0, 0)
    return [
        _row(
            _userId=user_id,
            time_string=_iso(base_dt + timedelta(minutes=5 * i)),
            type="cbg",
            value=mgdl_values[i] * MMOL_PER_MGDL,
            origin=_origin(version),
        )
        for i in range(288)
        if mgdl_values[i] is not None
    ]


def _autobolus_day_rows(user_id, day, n_events=10, version=DEFAULT_VERSION):
    """Emit n_events autobolus pairs (loop DD + smb bolus 2s later) on `day`."""
    rows = []
    base = datetime(day.year, day.month, day.day, 6, 0, 0)
    for i in range(n_events):
        t = base + timedelta(minutes=30 * i)
        rows.append(_row(
            _userId=user_id,
            time_string=_iso(t),
            type="dosingDecision",
            reason="loop",
            origin=_origin(version),
        ))
        rows.append(_row(
            _userId=user_id,
            time_string=_iso(t + timedelta(seconds=2)),
            type="bolus",
            subType="smb",
            normal=0.5,
            origin=_origin(version),
        ))
    return rows


def _temp_basal_day_rows(user_id, day, n_events=10, version=DEFAULT_VERSION):
    rows = []
    base = datetime(day.year, day.month, day.day, 6, 0, 0)
    for i in range(n_events):
        t = base + timedelta(minutes=30 * i)
        rows.append(_row(
            _userId=user_id,
            time_string=_iso(t),
            type="dosingDecision",
            reason="loop",
            origin=_origin(version),
        ))
        rows.append(_row(
            _userId=user_id,
            time_string=_iso(t + timedelta(seconds=2)),
            type="basal",
            origin=_origin(version),
        ))
    return rows


def _plugin32_autobolus_day_rows(user_id, day, n_events=10):
    """Emit n_events Loop 3.2 automated boluses on `day`: a loop DD, then 2 s later a
    bolus with subType normal and a record id ending in bolus/automated."""
    rows = []
    base = datetime(day.year, day.month, day.day, 6, 0, 0)
    origin = json.dumps({"id": f"{user_id}-{day.isoformat()}:bolus/automated", "version": PLUGIN32_VERSION})
    for i in range(n_events):
        t = base + timedelta(minutes=30 * i)
        rows.append(_row(
            _userId=user_id,
            time_string=_iso(t),
            type="dosingDecision",
            reason="loop",
            origin=_origin(PLUGIN32_VERSION),
        ))
        rows.append(_row(
            _userId=user_id,
            time_string=_iso(t + timedelta(seconds=2)),
            type="bolus",
            subType="normal",
            normal=0.4,
            origin=origin,
        ))
    return rows


def _correction_bolus_rows(user_id, day, hour, units):
    """User-initiated correction bolus: normal-subType bolus + nearby normalBolus DD.

    The export_loop_recommendations.py logic excludes these from autobolus
    counting (directional-match + ±15s normalBolus exclusion), so they don't
    affect day classification.
    """
    t = datetime(day.year, day.month, day.day, hour, 0, 0)
    return [
        _row(
            _userId=user_id,
            time_string=_iso(t),
            type="dosingDecision",
            reason="normalBolus",
            origin=_origin(DEFAULT_VERSION),
        ),
        _row(
            _userId=user_id,
            time_string=_iso(t + timedelta(seconds=2)),
            type="bolus",
            subType="normal",
            normal=units,
            origin=_origin(DEFAULT_VERSION),
        ),
    ]


def _food_row(user_id, day, hour, carb_grams, absorption_minutes=180):
    t = datetime(day.year, day.month, day.day, hour, 0, 0)
    return _row(
        _userId=user_id,
        time_string=_iso(t),
        type="food",
        nutrition=json.dumps({
            "carbohydrate": {"net": carb_grams, "units": "grams"},
            "estimatedAbsorptionDuration": absorption_minutes * 60,
        }),
    )


def _workout_row(user_id, start, duration_value, units, name, created=None):
    """One Apple Health workout record (type physicalActivity): its start, its duration as
    the object the device data carry ({"units": ..., "value": ...}), and its name.
    `created` is the upload time, the start when None; `start=None` writes a record with
    no time, and a start with a fraction of a second is written to the millisecond.
    `duration_value` is written as given, so a wrapped value such as {"$numberInt": "25"}
    is written wrapped."""
    if start is None:
        time_string = None
    elif start.microsecond:
        time_string = start.strftime("%Y-%m-%dT%H:%M:%S.") + f"{start.microsecond // 1000:03d}Z"
    else:
        time_string = _iso(start)
    return _row(
        _userId=user_id,
        time_string=time_string,
        created_timestamp=None if created is None else _iso(created),
        type=WORKOUT_RECORD_TYPE,
        duration=json.dumps({"units": units, "value": duration_value}),
        name=name,
    )


def _pump_settings_row(
    user_id,
    setup_day=SEG1_START,
    bg_target_high_mgdl=120.0,
    bg_target_low_mgdl=100.0,
    isf_mgdl_per_u=50.0,
    cir_g_per_u=15.0,
    basal_u_per_hr=0.5,
):
    """Single pumpSettings record at the start of the user's window.

    All schedules are constant 24h ('Default') so analyses see one segment.
    Use bg_target_high_mgdl > 180 to trigger a guardrail violation.

    setup_day must fall inside the transition segment window because
    export_segments_within_guardrails.py inner-joins pumpSettings to segments
    with TRY_CAST(time_string AS DATE) BETWEEN seg1_start AND seg2_end —
    settings dated before seg1_start are silently dropped from the guardrails
    table (which silently passes guardrail-violator archetypes through).
    """
    t = datetime(setup_day.year, setup_day.month, setup_day.day, 0, 0, 0)
    schedule_entry = lambda **kv: [{"start": 0, **kv}]  # noqa: E731
    return _row(
        _userId=user_id,
        time_string=_iso(t),
        type="pumpSettings",
        basalSchedules=json.dumps({
            "Default": schedule_entry(rate=basal_u_per_hr),
        }),
        activeSchedule="Default",
        bgTargets=json.dumps({
            "Default": schedule_entry(
                low=bg_target_low_mgdl / 18.01559,
                high=bg_target_high_mgdl / 18.01559,
            ),
        }),
        insulinSensitivities=json.dumps({
            "Default": schedule_entry(amount=isf_mgdl_per_u / 18.01559),
        }),
        carbRatios=json.dumps({
            "Default": schedule_entry(amount=cir_g_per_u),
        }),
        basal=json.dumps({"rateMaximum": {"value": 5.0}}),
        bolus=json.dumps({"amountMaximum": {"value": 10.0}}),
        bgSafetyLimit=80.0 / 18.01559,
        bgTargetPreprandial=json.dumps({
            "Default": schedule_entry(low=85.0 / 18.01559, high=110.0 / 18.01559),
        }),
        bgTargetPhysicalActivity=json.dumps({
            "Default": schedule_entry(low=130.0 / 18.01559, high=180.0 / 18.01559),
        }),
    )


def _override_row(
    user_id, when, preset, br_sf=1.0, cr_isf_sf=1.0,
    target_low_mgdl=100.0, target_high_mgdl=120.0, duration_seconds=3600,
    override_type=OVERRIDE_TYPE_PRESET,
):
    """One override activation. `target_low_mgdl=None` emits a preset with NO
    own target range (the IR-1002 mitigation-fallback case, where the effective
    lower bound comes from the scheduled correction range);
    `duration_seconds=None` emits an indefinite override.

    The record is typed as the device data type it: type deviceEvent, subType
    pumpSettingsOverride, and `override_type` in overrideType, "preset" for a
    named preset. The exercise archetypes also write "custom" (an override set
    without a name), "preprandial" (the pre-meal override), and "sleep" (a type
    that does not come from Loop). No staging before the exercise staging reads
    the three columns."""
    bg_target = None
    if target_low_mgdl is not None and target_high_mgdl is not None:
        bg_target = json.dumps({
            "low": target_low_mgdl / 18.01559,
            "high": target_high_mgdl / 18.01559,
        })
    return _row(
        _userId=user_id,
        time_string=_iso(when),
        type=OVERRIDE_RECORD_TYPE,
        subType=OVERRIDE_RECORD_SUBTYPE,
        overrideType=override_type,
        overridePreset=preset,
        basalRateScaleFactor=br_sf,
        carbRatioScaleFactor=cr_isf_sf,
        insulinSensitivityScaleFactor=cr_isf_sf,
        bgTarget=bg_target,
        duration=None if duration_seconds is None else str(duration_seconds),
    )


# ---------------------------------------------------------------------------
# CBG distribution helpers
# ---------------------------------------------------------------------------


def _cbg_day_at_target_tir(tir_pct, hypo_idxs=()):
    """Return 288 mg/dL values where exactly tir_pct% are 100 (in range).

    Remaining readings split: half at 200 (>180), half at 60 (<70). hypo_idxs
    overrides the listed indices to 50 (<54) — used for hypo-event archetypes.
    """
    in_range_n = int(round(288 * tir_pct / 100.0))
    high_n = (288 - in_range_n) // 2
    low_n = 288 - in_range_n - high_n
    values = (
        [100.0] * in_range_n
        + [200.0] * high_n
        + [60.0] * low_n
    )
    for i in hypo_idxs:
        values[i] = 50.0
    return values


def _cbg_day_with_hypo_event():
    """288 readings shaped to produce exactly 1 fully-formed hypo event.

    A hypo event is 3 consecutive <54 followed by 3 consecutive >=70 (exit).
    Indices 100..102 -> 50 mg/dL (hypo entry); 110..112 -> 100 mg/dL (exit);
    everything else 100 mg/dL.
    """
    values = [100.0] * 288
    values[100] = values[101] = values[102] = 50.0
    return values


# ---------------------------------------------------------------------------
# Archetype builders (transition cohort)
# ---------------------------------------------------------------------------


def _archetype_tir_improver(user_id="int_user_01", version=DEFAULT_VERSION):
    """seg1 TIR ~50%, seg2 TIR ~75%; passes all filters. (8-1, 8-3, 8-5, 8-8)"""
    rows = [_pump_settings_row(user_id)]
    for d_idx in range(14):
        day = SEG1_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(50.0), version))
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=20, version=version))
        rows.append(_food_row(user_id, day, hour=12, carb_grams=50.0))
    for d_idx in range(14):
        day = SEG2_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0), version))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20, version=version))
        rows.append(_food_row(user_id, day, hour=12, carb_grams=50.0))
    return rows


def _archetype_tir_decliner(user_id="int_user_02"):
    """seg1 TIR 75%, seg2 TIR 62.5% (autobolus over-corrects). (8-1, 8-5)

    Both targets must be representable exactly as (in-range / 288)
    so per-day TIR matches the per-segment mean used in 8-1's assertions:
    216/288 = 75.0; 180/288 = 62.5. 60.0 was the previous target but
    288 × 0.60 = 172.8 rounds to 173, producing TIR=60.0694%.
    """
    rows = [_pump_settings_row(user_id)]
    for d_idx in range(14):
        day = SEG1_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0)))
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=20))
    for d_idx in range(14):
        day = SEG2_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(62.5)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
    return rows


def _archetype_hypo_event_user(user_id="int_user_03"):
    """seg1: 1 hypo event; seg2: 0 hypo events. (8-1)"""
    rows = [_pump_settings_row(user_id)]
    for d_idx in range(14):
        day = SEG1_START + timedelta(days=d_idx)
        cbg_values = _cbg_day_with_hypo_event() if d_idx == 0 else _cbg_day_at_target_tir(80.0)
        rows.extend(_cbg_rows(user_id, day, cbg_values))
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=20))
    for d_idx in range(14):
        day = SEG2_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(80.0)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
    return rows


def _archetype_version_filtered(user_id="int_user_04"):
    """Loop version 3.5.0 — should be DROPPED by the cohort filter. (8-1 cohort check)"""
    return _archetype_tir_improver(user_id=user_id, version="3.5.0")


def _archetype_cbg_undercoverage(user_id="int_user_05"):
    """seg1 has only 7 days of cbg coverage (~2,016 readings; below 2,822). (8-1 cohort check)"""
    rows = [_pump_settings_row(user_id)]
    # 7 of 14 days have cbg => 7 * 288 = 2,016 < 2,822 threshold
    for d_idx in range(14):
        day = SEG1_START + timedelta(days=d_idx)
        if d_idx < 7:
            rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(70.0)))
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=20))
    for d_idx in range(14):
        day = SEG2_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(70.0)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
    return rows


def _archetype_guardrail_violator(user_id="int_user_06"):
    """pumpSettings has bg_target_high = 200 (>180) — violates correction-range guardrail."""
    rows = [_pump_settings_row(user_id, bg_target_high_mgdl=200.0)]
    for d_idx in range(14):
        day = SEG1_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(70.0)))
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=20))
    for d_idx in range(14):
        day = SEG2_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(70.0)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
    return rows


def _archetype_age_filtered(user_id="int_user_07"):
    """5y M — dropped by the age >= 6 cohort gate (COHORT_WHERE in
    `analysis/utils/data_loading.py`). Full TIR shape so the user would
    otherwise pass every other filter; isolates the age filter as the
    sole reason for exclusion."""
    rows = [_pump_settings_row(user_id)]
    for d_idx in range(14):
        day = SEG1_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0)))
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=20))
    for d_idx in range(14):
        day = SEG2_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
    return rows


# Days within each segment (0-indexed) where int_user_08 / int_user_09 carry
# override activations. Both users carry cbg on every day of every segment, so
# their window passes the period coverage requirement and is the window the
# comparison analyzes: the preset analyses use that window's activations and no
# other (NMA decision D40, 2026-12-04). Until then the two carried cbg on these
# three days only and were in a preset cohort of their own, outside 8-1's.
_PRESET_ACTIVATION_DAYS = (2, 7, 12)

# Three preset names, each emitted twice per segment so all three satisfy
# the `is_valid_name_only_seg{2,3}` ≥2-per-phase gate. Distributing two
# presets per day across three days (rather than three presets per day on
# fewer days) keeps activation windows non-overlapping (3 h each at 10:00
# and 14:00). The 18 total activations per user give 8-2 three paired
# groups in `_all` after aggregation, clearing build_datasets' ≥3 threshold.
_PRESET_SLOTS = (
    # (day_index_within_segment, hour, preset_name)
    (2, 10, "Workout"),
    (2, 14, "Sleep"),
    (7, 10, "Workout"),
    (7, 14, "Pre-meal"),
    (12, 10, "Sleep"),
    (12, 14, "Pre-meal"),
)


def _emit_workout_segment(user_id, seg_start, day_event_rows_fn):
    """Build 14 days within one segment for int_user_08: events and cbg on every
    day (transition classification and period coverage), preset activations on
    the three activation days.
    """
    rows = []
    for d_idx in range(14):
        day = seg_start + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(100.0)))
        for slot_day, slot_hour, preset in _PRESET_SLOTS:
            if slot_day == d_idx:
                rows.append(_override_row(
                    user_id,
                    when=datetime(day.year, day.month, day.day, slot_hour, 0, 0),
                    preset=preset,
                    br_sf=0.7,
                    cr_isf_sf=0.7,
                    duration_seconds=3600,
                ))
        rows.extend(day_event_rows_fn(user_id, day, n_events=20))
    return rows


def _archetype_multi_preset(user_id="int_user_08"):
    """Three preset names (Workout, Sleep, Pre-meal), each with 2 activations
    in seg1, seg2, and seg3 — so every preset satisfies both
    is_valid_name_only_seg2 and is_valid_name_only_seg3. After aggregation,
    8-2 sees three paired groups (one per preset name) in `_all`, clearing
    build_datasets' ≥3 threshold. Full cbg at 100% time in range, so 08 is in
    the transition cohort and its window is the one the preset analyses use.
    """
    rows = [_pump_settings_row(user_id)]
    rows.extend(_emit_workout_segment(user_id, SEG1_START, _temp_basal_day_rows))
    rows.extend(_emit_workout_segment(user_id, SEG2_START, _autobolus_day_rows))
    rows.extend(_emit_workout_segment(user_id, SEG3_START, _autobolus_day_rows))
    return rows


def _archetype_single_preset_ab_only(user_id="int_user_09"):
    """One Workout activation, in seg2 only — fails 8-2's name-validity gate.

    is_valid_name_only_seg2=FALSE (0 seg1 activations); is_valid_name_only_seg3=FALSE.
    Excluded from 8.2b and 8.2c primary tables. Shares 08's full cbg, so it is
    in the transition cohort as well.
    """
    rows = [_pump_settings_row(user_id)]
    # seg1: TB events + cbg on every day, but no Workouts (this is the
    # excluded archetype's defining characteristic).
    for d_idx in range(14):
        day = SEG1_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(100.0)))
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=20))
    # seg2: one Workout, on the first activation day.
    for d_idx in range(14):
        day = SEG2_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(100.0)))
        if d_idx == _PRESET_ACTIVATION_DAYS[0]:
            rows.append(_override_row(
                user_id,
                when=datetime(day.year, day.month, day.day, 10, 0, 0),
                preset="Workout",
                br_sf=0.7,
                cr_isf_sf=0.7,
                duration_seconds=3600,
            ))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
    # seg3: AB events + cbg on every day, no Workouts.
    for d_idx in range(14):
        day = SEG3_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(100.0)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
    return rows


# ---------------------------------------------------------------------------
# Carb-change archetypes (int_user_12, _13, _14 for 8-8)
# ---------------------------------------------------------------------------


_MEAL_HOURS = (8, 13, 19)  # breakfast / lunch / dinner


def _transition_user_with_carbs(user_id, seg1_carbs_per_day, seg2_carbs_per_day):
    """Shared shape: 14-day TB seg1 + 14-day AB seg2 + full CBG + three meal
    rows per day (breakfast / lunch / dinner) splitting the daily total.
    Splitting avoids 8-8's per-entry outlier filter at 150 g (single 180 g
    rows would be dropped). Same TIR target both segments so 8-1's cohort
    sees a stable user."""
    rows = [_pump_settings_row(user_id)]
    for d_idx in range(14):
        day = SEG1_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0)))
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=20))
        for hour in _MEAL_HOURS:
            rows.append(_food_row(user_id, day, hour=hour, carb_grams=seg1_carbs_per_day / 3.0))
    for d_idx in range(14):
        day = SEG2_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
        for hour in _MEAL_HOURS:
            rows.append(_food_row(user_id, day, hour=hour, carb_grams=seg2_carbs_per_day / 3.0))
    return rows


def _archetype_stable_carbs(user_id="int_user_12"):
    """~150 g/day in seg1 and seg2 — 0% change, lands in 8-8 `Consistent` (≤25%) stratum."""
    return _transition_user_with_carbs(user_id, seg1_carbs_per_day=150.0, seg2_carbs_per_day=150.0)


def _archetype_increased_carbs(user_id="int_user_13"):
    """seg1 ~120 g/day → seg2 ~180 g/day (+50%) — 8-8 `Inconsistent / Increased` stratum."""
    return _transition_user_with_carbs(user_id, seg1_carbs_per_day=120.0, seg2_carbs_per_day=180.0)


def _archetype_decreased_carbs(user_id="int_user_14"):
    """seg1 ~180 g/day → seg2 ~120 g/day (-33%) — 8-8 `Inconsistent / Decreased` stratum."""
    return _transition_user_with_carbs(user_id, seg1_carbs_per_day=180.0, seg2_carbs_per_day=120.0)


def _archetype_carb_outlier(user_id="int_user_24"):
    """Single 200 g food entry per day — exceeds 8-8's per-entry ≤150 g
    outlier filter ([analysis_8-8_*.py:107-108]). Every carb row is
    dropped by the filter; the user has no surviving carb data and is
    excluded from 8-8's cohort via the INNER JOIN on
    `valid_transition_carbs`. Full TIR data so 8-1's cohort still
    includes them (and N grows by 1)."""
    rows = [_pump_settings_row(user_id)]
    for d_idx in range(14):
        day = SEG1_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0)))
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=20))
        rows.append(_food_row(user_id, day, hour=12, carb_grams=200.0))
    for d_idx in range(14):
        day = SEG2_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
        rows.append(_food_row(user_id, day, hour=12, carb_grams=200.0))
    return rows


# ---------------------------------------------------------------------------
# Demographic representatives (int_user_15, _16 for 8-5)
# ---------------------------------------------------------------------------


def _transition_user_stable_tir(user_id, tir_pct=75.0):
    """Bare transition user: TB seg1, AB seg2, full CBG at fixed TIR, no overrides.
    Same shape for both demographic reps; bin assignment happens via _DEMOGRAPHICS."""
    rows = [_pump_settings_row(user_id)]
    for d_idx in range(14):
        day = SEG1_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(tir_pct)))
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=20))
    for d_idx in range(14):
        day = SEG2_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(tir_pct)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
    return rows


def _archetype_demo_child(user_id="int_user_15"):
    """8y M — Children (6–<12) age bin for 8-5; passes 8-1 cohort."""
    return _transition_user_stable_tir(user_id)


def _archetype_demo_senior(user_id="int_user_16"):
    """70y F — Older Adults (≥65) age bin for 8-5; passes 8-1 cohort."""
    return _transition_user_stable_tir(user_id)


# ---------------------------------------------------------------------------
# Stable-AB cohort archetypes (int_user_19, _20 for 8-6)
# ---------------------------------------------------------------------------


def _set_upload_id(rows, upload_id):
    """Post-hoc set uploadID on every row. Used to link a stable-AB user to
    a row in jaeb_upload_to_userid via the BDDP `uploadID` column."""
    for r in rows:
        r["uploadID"] = upload_id
    return rows


def _stable_ab_44_day_user(user_id):
    """44 days of 100% AB starting 2024-06-01 — first-AB day = 2024-06-01,
    stable 14-day window = days 30..43 (2024-07-01 to 2024-07-14), the
    earliest window of 14 autobolus days starting ≥30 days after the first.
    Full CBG every day for 70%+ coverage. pumpSettings dated inside the
    stable window so the guardrails staging script can match it."""
    rows = [_pump_settings_row(user_id, setup_day=STABLE_START + timedelta(days=30))]
    for d_idx in range(44):
        day = STABLE_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
    return rows


def _archetype_stable_ab_jaeb(user_id="int_user_19"):
    """Sustained 100% AB for 44 days + JAEB upload linkage. Lands in 8-6's
    `glycemic_endpoints_by_jaeb_id` output via the INNER JOIN on `uploadID`."""
    rows = _stable_ab_44_day_user(user_id)
    return _set_upload_id(rows, "upload_19")


def _archetype_stable_ab_no_jaeb(user_id="int_user_20"):
    """Sustained 100% AB for 44 days WITHOUT JAEB linkage. Reaches
    `stable_autobolus_segments` and `glycemic_endpoints_stable_autobolus`
    but is excluded from 8-6's per-PtID output (no matching uploadID)."""
    return _stable_ab_44_day_user(user_id)


def _archetype_plugin32_transition(user_id="int_user_41"):
    """A genuine transition on a plugin-only Loop 3.2 build: 14 temp-basal days,
    then 14 days of automated boluses uploaded with subType normal. Must form a
    window (the automated record id makes the second fortnight autobolus days).
    No CGM, so the loaders' coverage gate keeps it out of every analysis cohort."""
    rows = []
    for d_idx in range(14):
        rows.extend(_temp_basal_day_rows(user_id, PLUGIN32_START + timedelta(days=d_idx),
                                         n_events=20, version=PLUGIN32_VERSION))
    for d_idx in range(14, 28):
        rows.extend(_plugin32_autobolus_day_rows(user_id, PLUGIN32_START + timedelta(days=d_idx), n_events=20))
    return rows


def _archetype_plugin32_autobolus_only(user_id="int_user_42"):
    """A plugin-only Loop 3.2 user on automated boluses throughout (28 days, subType
    normal). Every day is an autobolus day, so no window forms."""
    rows = []
    for d_idx in range(28):
        rows.extend(_plugin32_autobolus_day_rows(user_id, PLUGIN32_START + timedelta(days=d_idx), n_events=20))
    return rows


# ---------------------------------------------------------------------------
# Durability cohort archetypes (int_user_21, _22, _23 for 8-7)
# ---------------------------------------------------------------------------


# Durability window — disjoint from the transition window
# (2024-01-01..2024-02-11) and adjacent to the stable-AB window. 60 days
# gives ≥56 days post-adoption for the sustain/discontinue archetypes;
# 35 days fails the min_followup gate.


def _archetype_adopt_sustain(user_id="int_user_21"):
    """100% AB every day for 60 days. Adoption (rolling 3-day AB% ≥ 80%)
    fires by day 2; final 28-day AB% = 100% → sustained in 8-7's Table 8.7a."""
    rows = [_pump_settings_row(user_id, setup_day=STABLE_START)]
    for d_idx in range(60):
        day = STABLE_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
    return rows


def _archetype_adopt_discontinue(user_id="int_user_22"):
    """Adopts day 2 (100% AB days 0..29), then discontinues — days 30..59
    have temp-basal events only (AB% = 0%). Rolling 4-week AB% drops below
    20% by day 50 → registers as event in 8-7's KM curve."""
    rows = [_pump_settings_row(user_id, setup_day=STABLE_START)]
    for d_idx in range(30):
        day = STABLE_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
    for d_idx in range(30, 60):
        day = STABLE_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0)))
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=20))
    return rows


def _archetype_insufficient_followup(user_id="int_user_23"):
    """100% AB every day for 35 days. Adopts day 2 but only 33 days follow-up
    < `min_followup_days` (56) → dropped by `autobolus_durability`'s gate."""
    rows = [_pump_settings_row(user_id, setup_day=STABLE_START)]
    for d_idx in range(35):
        day = STABLE_START + timedelta(days=d_idx)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(75.0)))
        rows.extend(_autobolus_day_rows(user_id, day, n_events=20))
    return rows


def _archetype_day_undercoverage(user_id="int_user_25"):
    """Loop dosing on alternating days only (21 of 42 days, Jan 1 – Feb 11):
    every 14-day period holds exactly 7 dosing days, all temp-basal, far below
    the window rule of export_valid_transition_segments.py (12 of 14 days of
    the right kind), while anchors from Jan 28 onward still satisfy the 28-day
    observation bound. The user therefore reaches the 6-3a funnel's "Candidate
    28-day window" stage and has no segment. Temp-basal-only and CBG-free, so
    the user enters no segment table and no other analysis cohort (never
    adopts AB → invisible to 8-7's eligible count)."""
    rows = []
    for d_idx in range(0, 42, 2):
        day = SEG1_START + timedelta(days=d_idx)
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=10))
    return rows


# ---------------------------------------------------------------------------
# IR-1002 archetypes (guardrail groups; PLN IR-1002 §7.2/§7.3)
# ---------------------------------------------------------------------------
#
# Each user runs IR1002_DAYS days of autobolus days (10 automated boluses/day,
# clearing the >=3 AB-day threshold) with full-coverage CBG, inside the short
# IR1002 window. Overrides are placed to land the user in one guardrail group.
# Guardrail bounds under test: target within [67, 250] mg/dL, insulin needs
# within [15%, 200%]; mitigation = needs > 170% with an effective target lower
# bound < 110 mg/dL.


def _ir1002_day_rows(user_id, n_days=IR1002_DAYS, tb_day_idxs=(), start=IR1002_START):
    """Full-coverage CBG plus dosing events for the IR-1002 window. Day indices
    in `tb_day_idxs` emit temp-basal days (NOT eligible AB days) — used to break
    a multiday override's span and to precede a user's first AB day."""
    rows = []
    for i in range(n_days):
        day = start + timedelta(days=i)
        rows.extend(_cbg_rows(user_id, day, _cbg_day_at_target_tir(100.0)))
        if i in tb_day_idxs:
            rows.extend(_temp_basal_day_rows(user_id, day, n_events=10))
        else:
            rows.extend(_autobolus_day_rows(user_id, day, n_events=10))
    return rows


def _ir1002_override(user_id, day_idx, hour=10, start=IR1002_START, **kwargs):
    day = start + timedelta(days=day_idx)
    return _override_row(
        user_id,
        when=datetime(day.year, day.month, day.day, hour, 0, 0),
        **kwargs,
    )


def _archetype_ir1002_compliant(user_id="int_user_26"):
    """Two in-guardrail activations (needs 100%, target 100–120) → `compliant`."""
    rows = [_pump_settings_row(user_id, setup_day=IR1002_START)]
    rows.extend(_ir1002_day_rows(user_id))
    for i in (2, 5):
        rows.append(_ir1002_override(user_id, i, preset="Compliant"))
    return rows


def _archetype_ir1002_p_violator(user_id="int_user_27"):
    """Target low 40 mg/dL — below the 67 mg/dL preset guardrail; needs in
    bounds and never above the mitigation threshold → `p_only`."""
    rows = [_pump_settings_row(user_id, setup_day=IR1002_START)]
    rows.extend(_ir1002_day_rows(user_id))
    rows.append(_ir1002_override(
        user_id, 3, preset="LowTarget", target_low_mgdl=40.0, target_high_mgdl=120.0,
    ))
    return rows


def _archetype_ir1002_m_fallback(user_id="int_user_28"):
    """Needs 180% with NO preset target, so the effective lower bound comes from
    the scheduled correction range (100 < 110 mg/dL) → `m_only` via the
    settings fallback — the path that needs correction_range_history."""
    rows = [_pump_settings_row(
        user_id, setup_day=IR1002_START, bg_target_low_mgdl=100.0,
    )]
    rows.extend(_ir1002_day_rows(user_id))
    rows.append(_ir1002_override(
        user_id, 4, preset="HighNeeds", br_sf=1.8, cr_isf_sf=round(1 / 1.8, 4),
        target_low_mgdl=None, target_high_mgdl=None,
    ))
    return rows


def _archetype_ir1002_pre_first_ab(user_id="int_user_29"):
    """A P-violating activation on day 0 — a temp-basal day, BEFORE the user's
    first eligible AB day — plus a compliant one after. The violation is not
    qualifying (PLN §7.3 anchor), so the user is `compliant`."""
    rows = [_pump_settings_row(user_id, setup_day=IR1002_START)]
    rows.extend(_ir1002_day_rows(user_id, tb_day_idxs=(0,)))
    rows.append(_ir1002_override(
        user_id, 0, preset="PreAB", target_low_mgdl=40.0, target_high_mgdl=120.0,
    ))
    rows.append(_ir1002_override(user_id, 4, preset="Compliant"))
    return rows


def _archetype_ir1002_multiday_span(user_id="int_user_30"):
    """A compliant activation on day 4 running 14 h into day 5, which is a
    temp-basal day — so `is_all_days_ab` is FALSE and IR-3 drops the activation
    while IR-2 still classifies the user (`compliant`). A same-day activation on
    day 8 stays in IR-3's set."""
    rows = [_pump_settings_row(user_id, setup_day=IR1002_START)]
    rows.extend(_ir1002_day_rows(user_id, tb_day_idxs=(5,)))
    rows.append(_ir1002_override(
        user_id, 4, hour=20, preset="Overnight", duration_seconds=14 * 3600,
    ))
    rows.append(_ir1002_override(user_id, 8, preset="Compliant"))
    return rows


def _archetype_ir1002_indeterminate(user_id="int_user_31"):
    """Needs 180%, no preset target, and NO pumpSettings record at all — the
    effective lower bound is unresolvable → `is_m_indeterminate`. The user lands
    in `compliant` with depends_on_indeterminate TRUE."""
    rows = _ir1002_day_rows(user_id)
    rows.append(_ir1002_override(
        user_id, 3, preset="HighNeedsNoSettings", br_sf=1.8,
        cr_isf_sf=round(1 / 1.8, 4), target_low_mgdl=None, target_high_mgdl=None,
    ))
    return rows


def _archetype_ir1002_both(user_id="int_user_32"):
    """Two separate violations — a P-violating target (40 mg/dL) on day 2 and an
    M-violating combination (needs 180% with its own target low 100 < 110) on
    day 6 → `both`. Neither activation violates both bounds by itself, so this
    also exercises the union-across-activations rollup."""
    rows = [_pump_settings_row(user_id, setup_day=IR1002_START)]
    rows.extend(_ir1002_day_rows(user_id))
    rows.append(_ir1002_override(
        user_id, 2, preset="LowTarget", target_low_mgdl=40.0, target_high_mgdl=120.0,
    ))
    rows.append(_ir1002_override(
        user_id, 6, preset="HighNeeds", br_sf=1.8, cr_isf_sf=round(1 / 1.8, 4),
        target_low_mgdl=100.0, target_high_mgdl=130.0,
    ))
    return rows


# ---------------------------------------------------------------------------
# IR-6B dose-response archetypes (int_user_33..40; analysis_ir-6b)
# ---------------------------------------------------------------------------
#
# Every user runs IR6B_DAYS all-autobolus days (10 automated boluses/day) in
# the disjoint IR6B window — see the IR6B_START comment for why exactly 28
# days and why all-AB. Preset activations build known IR-6B episodes: an
# episode's outcome window is [t0 - 1h, t0 + duration + 3h) and the CGM grid
# is 5-minute, so index = (hour*60 + minute) / 5 within a day:
#
#   09:00 → 108    09:30 → 114    09:55 → 119    10:00 → 120
#   12:00 → 144    12:30 → 150    13:00 → 156    15:00 → 180
#
# A 10:00 + 1h activation spans indices 108..167 (60 readings; pre 108..119,
# during 120..131, post 132..167); a 10:00 + 2h activation spans 108..179
# (72 readings). The 09:55 reading (index 119) is the starting-glucose anchor
# for a 10:00 activation. Engineered values stay ≥2 mg/dL clear of the
# 38/70/180/250/500 band edges (the mmol round-trip is inexact) and ≥54 so no
# hypo events form anywhere in the IR-6B fixture.


def _ir6b_dosing_rows(user_id):
    """10 automated boluses on each of the IR6B_DAYS days: every day is an
    eligible AB day (≥3 automated boluses, version 3.2.0, adult), and
    dosing-day coverage is 100% for the 6-3a candidate-window funnel."""
    rows = []
    for day_index in range(IR6B_DAYS):
        day = IR6B_START + timedelta(days=day_index)
        rows.extend(_autobolus_day_rows(user_id, day, n_events=10))
    return rows


def _archetype_ir6b_dose_response(user_id="int_user_33"):
    """Four C2 activations pinning IR-6B's per-episode band counts, the
    count-pooled user cell, the starting-glucose bins and the missing-anchor
    exclusion (test_analysis_ir_6b cases 1-3). All at 10:00, own target
    100–120 (midpoint 110), on separate days so filter 3 never binds.

    The starting glucose is the latest reading in the 30 minutes up to and
    including 10:00 (NMA decision D46), so each engineered run before the
    activation ends on the 10:00 reading.

    day 2  A1  needs 50%,  1 h: the six 09:35–10:00 readings are 62 (so the
               anchor is 62 → bin <70) and six post readings are 200 →
               n_below/n_in/n_above = 6/48/6 of 60 (TB70 10%, TIR 80%, TAR 10%).
    day 5  A2  needs 150%, 1 h: six post readings at 200 → 0/54/6 of 60
               (TAR 10%); anchor 100 → bin 70-180.
    day 8  A3  needs 150%, 2 h: the six 09:35–10:00 readings at 260 (anchor
               260 → bin >250; also n_above250 = 6; five of them in the pre
               hour) + twelve post readings at 200 →
               0/54/18 of 72 (TAR 25%). Pooled with A2 at the 150% level:
               TAR = (6+18)*100/132 = 18.18%, deliberately distinct from the
               mean of the two episode TARs (10+25)/2 = 17.5 — pinning
               reading-count pooling over percentage averaging.
    day 11 A4  needs 90%,  1 h: the seven 09:30–10:00 readings are NOT
               emitted, so no reading falls in the 30-minute lookback, both
               ends included → filter 6 drops the episode while its 53 of 60
               window readings (88%) still clear the 70% coverage gate — the
               anchor alone is missing.
               Level 90 must therefore appear in no user cell.
    """
    rows = _ir6b_dosing_rows(user_id)

    # day 2 — A1 (needs 50%)
    values = [100.0] * 288
    for index in range(115, 121):   # 09:35–10:00: six 62s ending on the activation
        values[index] = 62.0
    for index in range(150, 156):   # 12:30–12:55: six 200s in the post arm
        values[index] = 200.0
    rows.extend(_cbg_rows(user_id, IR6B_START + timedelta(days=2), values))
    rows.append(_ir1002_override(
        user_id, 2, start=IR6B_START, preset="NeedsHalf",
        br_sf=0.5, cr_isf_sf=2.0, duration_seconds=3600,
    ))

    # day 5 — A2 (needs 150%, 1 h)
    values = [100.0] * 288
    for index in range(150, 156):   # 12:30–12:55: six 200s in the post arm
        values[index] = 200.0
    rows.extend(_cbg_rows(user_id, IR6B_START + timedelta(days=5), values))
    rows.append(_ir1002_override(
        user_id, 5, start=IR6B_START, preset="NeedsOneFifty",
        br_sf=1.5, cr_isf_sf=round(1 / 1.5, 4), duration_seconds=3600,
    ))

    # day 8 — A3 (needs 150%, 2 h — a longer window at the same level)
    values = [100.0] * 288
    for index in range(115, 121):   # 09:35–10:00: six 260s (anchor >250)
        values[index] = 260.0
    for index in range(150, 162):   # 12:30–13:25: twelve 200s in the post arm
        values[index] = 200.0
    rows.extend(_cbg_rows(user_id, IR6B_START + timedelta(days=8), values))
    rows.append(_ir1002_override(
        user_id, 8, start=IR6B_START, preset="NeedsOneFifty",
        br_sf=1.5, cr_isf_sf=round(1 / 1.5, 4), duration_seconds=7200,
    ))

    # day 11 — A4 (needs 90%, no starting-glucose anchor)
    values = [100.0] * 288
    for index in range(114, 121):   # 09:30–10:00: no readings at all
        values[index] = None
    rows.extend(_cbg_rows_with_gaps(user_id, IR6B_START + timedelta(days=11), values))
    rows.append(_ir1002_override(
        user_id, 11, start=IR6B_START, preset="NeedsNinety",
        br_sf=0.9, cr_isf_sf=round(1 / 0.9, 4), duration_seconds=3600,
    ))
    return rows


def _archetype_ir6b_filter_mechanics(user_id="int_user_34"):
    """Filter-3/filter-4 mechanics plus the indefinite-truncated episode
    (test_analysis_ir_6b case 4). The day-3/6/7/20 activations run at needs
    80% and the day-13/14 boundary pair at needs 60%, so each concept owns
    its own exposure level.

    day 3       two compliant activations (10:00 and 13:00, 1 h each) → both
                fail filter 3 (a second activation of any kind spoils the
                user-day).
    days 6/7    22:00 + 1 h, then 01:00 + 1 h the next day: the gap from the
                day-6 capped end (23:00) to the day-7 start (01:00) is 2 h,
                under the 4 h full-disjointness floor — the two hypothetical
                windows overlap on [00:00, 02:00), so filter 4 (settled
                2026-08-25, MC: SYMMETRIC) drops BOTH. The pre-tightening
                rule kept the day-7 episode; this pair is the regression
                case for the symmetric drop.
    days 13/14  the boundary pair (plan 9.A case 4): 20:00 + 1 h, then
                01:00 + 1 h the next day — exactly 4 h from the capped end
                (21:00) to the next start, so the hypothetical windows TOUCH
                at day-14 midnight ([19:00, 00:00) then [00:00, 05:00)) and
                half-open disjointness keeps BOTH.
    day 20      10:00 with duration NULL (indefinite): no later override and
                dosing ends day 27, so the staged effective duration is the
                end-of-data clip — midnight after the last dosing day minus
                t0 = 7 d 14 h = 655,200 s > 24 h → is_truncated. The episode
                keeps its pre hour and first 24 h and gets NO post arm:
                window = [09:00 day 20, 10:00 day 21), n_pre/n_during/n_post
                = 12/288/0 of 300 readings.

    CBG: flat 100 on days 13, 14, 20 and 21 only — exactly the days the
    surviving windows touch (non-survivors never reach the CGM join).
    """
    rows = _ir6b_dosing_rows(user_id)
    for day_index in (13, 14, 20, 21):
        rows.extend(_cbg_rows(user_id, IR6B_START + timedelta(days=day_index),
                              [100.0] * 288))
    rows.append(_ir1002_override(
        user_id, 3, hour=10, start=IR6B_START, preset="PairFirst",
        br_sf=0.8, cr_isf_sf=1.25, duration_seconds=3600,
    ))
    rows.append(_ir1002_override(
        user_id, 3, hour=13, start=IR6B_START, preset="PairSecond",
        br_sf=0.8, cr_isf_sf=1.25, duration_seconds=3600,
    ))
    rows.append(_ir1002_override(
        user_id, 6, hour=22, start=IR6B_START, preset="CrowdedPrior",
        br_sf=0.8, cr_isf_sf=1.25, duration_seconds=3600,
    ))
    rows.append(_ir1002_override(
        user_id, 7, hour=1, start=IR6B_START, preset="CrowdedNext",
        br_sf=0.8, cr_isf_sf=1.25, duration_seconds=3600,
    ))
    rows.append(_ir1002_override(
        user_id, 13, hour=20, start=IR6B_START, preset="BoundaryFirst",
        br_sf=0.6, cr_isf_sf=round(1 / 0.6, 4), duration_seconds=3600,
    ))
    rows.append(_ir1002_override(
        user_id, 14, hour=1, start=IR6B_START, preset="BoundarySecond",
        br_sf=0.6, cr_isf_sf=round(1 / 0.6, 4), duration_seconds=3600,
    ))
    rows.append(_ir1002_override(
        user_id, 20, hour=10, start=IR6B_START, preset="Indefinite",
        br_sf=0.8, cr_isf_sf=1.25, duration_seconds=None,
    ))
    return rows


def _archetype_ir6b_c2_exclusions(user_id="int_user_35"):
    """C2 exclusion paths (test_analysis_ir_6b case 5): three activations,
    only the third a C2 member.

    day 2  P violation: own target low 40 < 67 mg/dL (needs 100%, in bounds).
    day 5  M violation: needs 180% with own target low 100 < 110; needs stays
           within [15%, 200%] so this is NOT also a P violation (mirrors
           int_user_32's day-6 activation).
    day 8  compliant at needs 120%: the user's only C2 episode.

    The violating activations are qualifying and all-days-AB, so their
    exclusion is attributable to the violation flags alone — and because
    IR-6B's candidate set requires (in_c1 OR in_c2), they never enter the
    episode frame at all; the test pins their staged flags directly. This
    user lands in guardrail group `both` for IR-2 (not asserted there;
    the IR-2 partition check is relative)."""
    rows = _ir6b_dosing_rows(user_id)
    rows.extend(_cbg_rows(user_id, IR6B_START + timedelta(days=8), [100.0] * 288))
    rows.append(_ir1002_override(
        user_id, 2, start=IR6B_START, preset="LowTarget",
        target_low_mgdl=40.0, target_high_mgdl=120.0, duration_seconds=3600,
    ))
    rows.append(_ir1002_override(
        user_id, 5, start=IR6B_START, preset="HighNeeds",
        br_sf=1.8, cr_isf_sf=round(1 / 1.8, 4),
        target_low_mgdl=100.0, target_high_mgdl=130.0, duration_seconds=3600,
    ))
    rows.append(_ir1002_override(
        user_id, 8, start=IR6B_START, preset="Compliant120",
        br_sf=1.2, cr_isf_sf=round(1 / 1.2, 4), duration_seconds=3600,
    ))
    return rows


def _archetype_ir6b_line_level_user(user_id):
    """Minimal C2 contributor for the line-eligibility gate
    (test_analysis_ir_6b case 6): one compliant 1 h activation on day 3 at
    needs 50%, flat-100 CBG on that day only. Five of these (int_user_36..40)
    plus int_user_33's day-2 activation put six users at the 50% level
    (≥ MIN_USERS_FOR_LINE = 5), while every other needs level in the fixture
    carries at most three users."""
    rows = _ir6b_dosing_rows(user_id)
    rows.extend(_cbg_rows(user_id, IR6B_START + timedelta(days=3), [100.0] * 288))
    rows.append(_ir1002_override(
        user_id, 3, start=IR6B_START, preset="NeedsHalf",
        br_sf=0.5, cr_isf_sf=2.0, duration_seconds=3600,
    ))
    return rows


# ---------------------------------------------------------------------------
# Insulin class archetypes (int_user_43..51; PLN-RFAI-0001, the insulin class analysis)
# ---------------------------------------------------------------------------
#
# Loop 3 stamps the insulin the user selected on every dose it uploads, in a
# different field on each upload route (export_loop_dose_classification.py
# reads both): the Tidepool plugin writes insulinFormulation.simple.brand, and
# Apple Health writes the payload key com.loopkit.InsulinKit.MetadataKeyInsulinType.
# No other archetype's dose carries either, so these nine users are the only
# ones with a row in insulin_type_by_day.
#
# Every user runs INSULIN_DAYS days from INSULIN_START, a window of its own:
# 28 days so each anchors a candidate 28-day window (test_analysis_6_3a pins
# that stage against the full Loop-user count), at most ~35 days so no
# stable-AB segment (needs 44 days) and no durability outcome (needs 56 days
# of follow-up after adoption) can form. The window ends 2024-03-31, before the
# Loop 3.4.0 release date (cohort_constants.MAX_SEG2_END_DATE), so the Apple
# Health user, whose doses carry no Loop version, passes the version gate on
# its dates. None has a pumpSettings record, so the settings criterion passes.
#
# Every glucose reading of a day is the value of the day's brand
# (INSULIN_GLUCOSE_MGDL), so the mean glucose of a brand's subgroup is that
# value and a class's mean is the day-weighted mean of its brands. Every value
# is inside 70-180, so time in range is 100% and no hypoglycemic event forms.

INSULIN_START = date(2024, 3, 4)
INSULIN_DAYS = 28
# The first period of a transition user: days 0..13 temporary basal, then 14..27 autobolus.
INSULIN_PERIOD_DAYS = 14
# Automated doses on an ordinary day: ten Loop decisions, each followed 2 s
# later by its dose, at 30-minute steps from INSULIN_DOSE_START_HOUR.
INSULIN_DOSES_PER_DAY = 10
INSULIN_DOSE_START_HOUR = 6
# A full day of readings at the 5-minute cadence.
INSULIN_FULL_DAY_READINGS = 288

# The two day classes this block builds, as the day table names them.
INSULIN_DAY_AUTOBOLUS = "autobolus"
INSULIN_DAY_TEMP_BASAL = "temp_basal"

# The two upload routes.
INSULIN_ROUTE_PLUGIN = "plugin"
INSULIN_ROUTE_APPLE_HEALTH = "apple_health"

# The brand as each route spells it. The plugin writes "NovoLog" and Apple
# Health "Novolog" (architecture.md, the Loop 3 insulin type; the staging reads
# both through cohort_constants.insulin_brand_sql). The other brands are
# written the same on both routes here.
INSULIN_PLUGIN_BRAND_SPELLING = {
    "Novolog": "NovoLog",
    "Humalog": "Humalog",
    "Fiasp": "Fiasp",
    "Lyumjev": "Lyumjev",
    "Apidra": "Apidra",
    "Afrezza": "Afrezza",
}
INSULIN_TYPE_METADATA_KEY = "com.loopkit.InsulinKit.MetadataKeyInsulinType"
AUTOMATICALLY_ISSUED_METADATA_KEY = "com.loopkit.InsulinKit.MetadataKeyAutomaticallyIssued"
PROGRAMMED_TEMP_BASAL_RATE_METADATA_KEY = "com.loopkit.InsulinKit.MetadataKeyProgrammedTempBasalRate"
# Loop's app identifier on an Apple Health record: com.<10-character team id>.loopkit.Loop
# (export_loop_dose_classification.LOOP_APP_IDENTIFIER_PATTERN); the team id is invented.
INSULIN_APPLE_HEALTH_ORIGIN = json.dumps({
    "name": "com.apple.HealthKit",
    "payload": {"sourceRevision": {"source": {"name": "Loop", "bundleIdentifier": "com.SYNTHTEAM1.loopkit.Loop"}}},
})

# Dose sizes: an automated bolus, a temporary basal rate, and a logged inhaled dose.
INSULIN_AUTOMATED_BOLUS_UNITS = 0.5
INSULIN_TEMP_BASAL_RATE = 0.8
INSULIN_INHALED_DOSE_UNITS = 4.0

# The glucose value of every reading on a day of each brand; a day whose doses
# carry no brand reads INSULIN_UNBRANDED_DAY_MGDL, and the day of int_user_45
# that carries two brands reads INSULIN_TWO_BRAND_DAY_MGDL.
INSULIN_GLUCOSE_MGDL = {
    "Novolog": 120.0,
    "Humalog": 150.0,
    "Fiasp": 110.0,
    "Lyumjev": 130.0,
    "Apidra": 145.0,
}
INSULIN_UNBRANDED_DAY_MGDL = 125.0
INSULIN_TWO_BRAND_DAY_MGDL = 160.0

# int_user_45 switches from Humalog to Fiasp on the last day of its first
# period: that day carries this many Humalog and this many Fiasp temporary basals.
INSULIN_SWITCH_DAY = 13
INSULIN_SWITCH_DAY_HUMALOG_DOSES = 12
INSULIN_SWITCH_DAY_FIASP_DOSES = 8

# int_user_47 turns 12 on day INSULIN_PEDIATRIC_BIRTHDAY_DAY (2024-03-11): from
# this date of birth the age on day 6 is 4,382 / 365.25 = 11.997, cut to 11.9
# (band 6-11), and on day 7 it is 4,383 / 365.25 = 12.0 (band 12-17).
INSULIN_PEDIATRIC_DATE_OF_BIRTH = date(2012, 3, 11)
INSULIN_PEDIATRIC_BIRTHDAY_DAY = 7

# int_user_48's edge days: day 0 holds a temporary basal and two automated
# boluses (a temporary-basal day), day 1 a temporary basal and three (an
# autobolus day; export_loop_recommendations.AUTOBOLUS_DAY_MIN_BOLUSES), day 2
# holds 200 plausible readings (fails the day coverage criterion,
# cohort_constants.MIN_DAILY_CBG_COUNT = 201) and day 3 holds 201 (passes).
INSULIN_EDGE_TEMP_BASAL_DAY_BOLUSES = 2
INSULIN_EDGE_AUTOBOLUS_DAY_BOLUSES = 3
INSULIN_EDGE_DAY_TEMP_BASALS = 10
INSULIN_EDGE_BELOW_COVERAGE_DAY = 2
INSULIN_EDGE_AT_COVERAGE_DAY = 3
INSULIN_EDGE_BELOW_COVERAGE_READINGS = 200
INSULIN_EDGE_AT_COVERAGE_READINGS = 201

# int_user_49's inhaled doses: on days 0..3 three Apidra automated boluses and
# four logged Afrezza doses, so the inhaled doses outnumber the branded ones
# and the day's type is still Apidra.
INSULIN_INHALED_DAYS = 4
INSULIN_INHALED_DAY_AUTOMATED_BOLUSES = 3
INSULIN_INHALED_DOSE_HOURS = (9, 12, 15, 18)


def _insulin_formulation(brand):
    """The plugin's insulinFormulation JSON for a brand; None for no brand."""
    if brand is None:
        return None
    return json.dumps({"simple": {"brand": INSULIN_PLUGIN_BRAND_SPELLING[brand]}})


def _plugin_branded_dose_rows(user_id, day, brand, automated_boluses=0, temp_basals=0,
                              start_hour=INSULIN_DOSE_START_HOUR):
    """Loop decisions and the doses they produced, uploaded by the Tidepool plugin.

    Each event is a Loop decision (reason loop) then, 2 s later, its dose: the
    automated boluses first (subType smb, as every other archetype's), then
    the temporary basals, at 30-minute steps from `start_hour`. Each dose
    carries `brand` in insulinFormulation (no field when `brand` is None).
    The decision makes each dose a decision match, the rule that recognises
    every other FDA archetype's automated doses.
    """
    rows = []
    base = datetime(day.year, day.month, day.day, start_hour, 0, 0)
    kinds = ["bolus"] * automated_boluses + ["basal"] * temp_basals
    for index, kind in enumerate(kinds):
        decision_time = base + timedelta(minutes=30 * index)
        rows.append(_row(
            _userId=user_id,
            time_string=_iso(decision_time),
            type="dosingDecision",
            reason="loop",
            origin=_origin(DEFAULT_VERSION),
        ))
        dose = dict(
            _userId=user_id,
            time_string=_iso(decision_time + timedelta(seconds=2)),
            type=kind,
            origin=_origin(DEFAULT_VERSION),
            insulinFormulation=_insulin_formulation(brand),
        )
        if kind == "bolus":
            dose.update(subType="smb", normal=INSULIN_AUTOMATED_BOLUS_UNITS)
        rows.append(_row(**dose))
    return rows


def _apple_health_branded_dose_rows(user_id, day, brand, automated_boluses=0, temp_basals=0,
                                    start_hour=INSULIN_DOSE_START_HOUR):
    """Loop's automated doses as Apple Health holds them, with no Loop decision.

    Each dose comes from a source named Loop under Loop's app identifier and
    carries LoopKit's automatically-issued key at 1 and the brand under the
    insulin-type key; a temporary basal also carries the programmed-rate key.
    The classifier's Apple Health rules recognise them (the key from a source
    named Loop; for a bolus the key from Loop's app identifier; for a basal
    the rate key). Boluses first, then basals, at 30-minute steps.
    """
    rows = []
    base = datetime(day.year, day.month, day.day, start_hour, 0, 0)
    kinds = ["bolus"] * automated_boluses + ["basal"] * temp_basals
    for index, kind in enumerate(kinds):
        payload = {AUTOMATICALLY_ISSUED_METADATA_KEY: 1, INSULIN_TYPE_METADATA_KEY: brand}
        dose = dict(
            _userId=user_id,
            time_string=_iso(base + timedelta(minutes=30 * index)),
            type=kind,
            origin=INSULIN_APPLE_HEALTH_ORIGIN,
        )
        if kind == "bolus":
            dose.update(subType="normal", normal=INSULIN_AUTOMATED_BOLUS_UNITS)
        else:
            payload[PROGRAMMED_TEMP_BASAL_RATE_METADATA_KEY] = INSULIN_TEMP_BASAL_RATE
            dose.update(rate=INSULIN_TEMP_BASAL_RATE)
        dose["payload"] = json.dumps(payload)
        rows.append(_row(**dose))
    return rows


def _logged_inhaled_dose_rows(user_id, day, brand, hours):
    """Doses the user logged in the app, uploaded by the plugin: a bolus of
    subType normal with the brand in insulinFormulation and no Loop decision,
    so no rule recognises it as automated."""
    return [
        _row(
            _userId=user_id,
            time_string=_iso(datetime(day.year, day.month, day.day, hour, 0, 0)),
            type="bolus",
            subType="normal",
            normal=INSULIN_INHALED_DOSE_UNITS,
            origin=_origin(DEFAULT_VERSION),
            insulinFormulation=_insulin_formulation(brand),
        )
        for hour in hours
    ]


def _flat_cbg_rows(user_id, day, mgdl, readings=INSULIN_FULL_DAY_READINGS):
    """The first `readings` 5-minute slots of the day, every reading at `mgdl`."""
    values = [mgdl] * readings + [None] * (INSULIN_FULL_DAY_READINGS - readings)
    return _cbg_rows_with_gaps(user_id, day, values)


def _insulin_day_rows(user_id, day_index, day_class, brand, route=INSULIN_ROUTE_PLUGIN):
    """One ordinary day of an insulin class archetype: INSULIN_DOSES_PER_DAY
    automated doses of `day_class` carrying `brand` on `route`, and a full day
    of readings at the brand's glucose value."""
    day = INSULIN_START + timedelta(days=day_index)
    doses = dict(
        automated_boluses=INSULIN_DOSES_PER_DAY if day_class == INSULIN_DAY_AUTOBOLUS else 0,
        temp_basals=INSULIN_DOSES_PER_DAY if day_class == INSULIN_DAY_TEMP_BASAL else 0,
    )
    if route == INSULIN_ROUTE_APPLE_HEALTH:
        rows = _apple_health_branded_dose_rows(user_id, day, brand, **doses)
    else:
        rows = _plugin_branded_dose_rows(user_id, day, brand, **doses)
    mgdl = INSULIN_UNBRANDED_DAY_MGDL if brand is None else INSULIN_GLUCOSE_MGDL[brand]
    rows.extend(_flat_cbg_rows(user_id, day, mgdl))
    return rows


def _insulin_transition_day_class(day_index):
    """Temporary basal in the first period, autobolus in the second."""
    return INSULIN_DAY_TEMP_BASAL if day_index < INSULIN_PERIOD_DAYS else INSULIN_DAY_AUTOBOLUS


def _archetype_insulin_plugin_novolog_transition(user_id="int_user_43"):
    """A transition on Novolog, branded by the plugin only: 14 temporary-basal
    days then 14 autobolus days, every dose NovoLog. One window, confirmed
    Novolog, rapid-acting class."""
    rows = []
    for day_index in range(INSULIN_DAYS):
        rows.extend(_insulin_day_rows(user_id, day_index, _insulin_transition_day_class(day_index), "Novolog"))
    return rows


def _archetype_insulin_apple_health_lyumjev_transition(user_id="int_user_44"):
    """A transition on Lyumjev with every dose on the Apple Health route only:
    no plugin copy and no Loop decision, so the insulin-type key is the only
    brand and the Loop version is unknown (judged on the dates). One window,
    confirmed Lyumjev, ultra-rapid-acting class."""
    rows = []
    for day_index in range(INSULIN_DAYS):
        rows.extend(_insulin_day_rows(user_id, day_index, _insulin_transition_day_class(day_index), "Lyumjev",
                                      route=INSULIN_ROUTE_APPLE_HEALTH))
    return rows


def _archetype_insulin_switch_transition(user_id="int_user_45"):
    """A transition across a switch from Humalog to Fiasp. Days 0..12 are
    Humalog temporary-basal days; day 13 (the last of the first period) is a
    temporary-basal day of 12 Humalog and 8 Fiasp doses, in no population and
    counted as a day of two brands; days 14..27 are Fiasp autobolus days. The
    window's single-brand days carry two brands, so it is "multiple"; the
    user has outcome days in both classes."""
    rows = []
    for day_index in range(INSULIN_DAYS):
        if day_index == INSULIN_SWITCH_DAY:
            day = INSULIN_START + timedelta(days=day_index)
            rows.extend(_plugin_branded_dose_rows(user_id, day, "Humalog",
                                                  temp_basals=INSULIN_SWITCH_DAY_HUMALOG_DOSES))
            later_start = INSULIN_DOSE_START_HOUR + INSULIN_SWITCH_DAY_HUMALOG_DOSES // 2 + 1
            rows.extend(_plugin_branded_dose_rows(user_id, day, "Fiasp",
                                                  temp_basals=INSULIN_SWITCH_DAY_FIASP_DOSES,
                                                  start_hour=later_start))
            rows.extend(_flat_cbg_rows(user_id, day, INSULIN_TWO_BRAND_DAY_MGDL))
        elif day_index < INSULIN_PERIOD_DAYS:
            rows.extend(_insulin_day_rows(user_id, day_index, INSULIN_DAY_TEMP_BASAL, "Humalog"))
        else:
            rows.extend(_insulin_day_rows(user_id, day_index, INSULIN_DAY_AUTOBOLUS, "Fiasp"))
    return rows


def _archetype_insulin_unbranded_first_period(user_id="int_user_46"):
    """A transition whose temporary-basal period carries no insulin type: the
    first 14 days' doses have no brand on either route, the last 14 are
    Novolog. One brand and no single-brand day in the first period, so the
    window is "not confirmed"."""
    rows = []
    for day_index in range(INSULIN_DAYS):
        brand = None if day_index < INSULIN_PERIOD_DAYS else "Novolog"
        rows.extend(_insulin_day_rows(user_id, day_index, _insulin_transition_day_class(day_index), brand))
    return rows


def _archetype_insulin_pediatric_temp_basal_fiasp(user_id="int_user_47"):
    """A child on Fiasp who stays on temporary basal and turns 12 inside the
    span: 28 temporary-basal days and never an autobolus day (so no window),
    days 0..6 in the 6-11 band and days 7..27 in the 12-17 band
    (INSULIN_PEDIATRIC_DATE_OF_BIRTH)."""
    rows = []
    for day_index in range(INSULIN_DAYS):
        rows.extend(_insulin_day_rows(user_id, day_index, INSULIN_DAY_TEMP_BASAL, "Fiasp"))
    return rows


def _archetype_insulin_day_edges(user_id="int_user_48"):
    """The day rules on branded days: day 0 has a temporary basal and two
    automated boluses (a temporary-basal day), day 1 a temporary basal and
    three (an autobolus day), all NovoLog. Day 2 holds 200 plausible readings
    and fails the day coverage criterion; day 3 holds 201 and passes. Days
    2..27 are ordinary Novolog autobolus days."""
    rows = []
    edge_days = (
        (0, INSULIN_EDGE_TEMP_BASAL_DAY_BOLUSES),
        (1, INSULIN_EDGE_AUTOBOLUS_DAY_BOLUSES),
    )
    for day_index, automated_boluses in edge_days:
        day = INSULIN_START + timedelta(days=day_index)
        rows.extend(_plugin_branded_dose_rows(user_id, day, "Novolog", automated_boluses=automated_boluses,
                                              temp_basals=INSULIN_EDGE_DAY_TEMP_BASALS))
        rows.extend(_flat_cbg_rows(user_id, day, INSULIN_GLUCOSE_MGDL["Novolog"]))
    readings_of_day = {
        INSULIN_EDGE_BELOW_COVERAGE_DAY: INSULIN_EDGE_BELOW_COVERAGE_READINGS,
        INSULIN_EDGE_AT_COVERAGE_DAY: INSULIN_EDGE_AT_COVERAGE_READINGS,
    }
    for day_index in range(len(edge_days), INSULIN_DAYS):
        day = INSULIN_START + timedelta(days=day_index)
        rows.extend(_plugin_branded_dose_rows(user_id, day, "Novolog", automated_boluses=INSULIN_DOSES_PER_DAY))
        rows.extend(_flat_cbg_rows(user_id, day, INSULIN_GLUCOSE_MGDL["Novolog"],
                                   readings_of_day.get(day_index, INSULIN_FULL_DAY_READINGS)))
    return rows


def _archetype_insulin_apidra_with_afrezza(user_id="int_user_49"):
    """An Apidra user (the class not on the proposed labeling) who also logs
    Afrezza. Days 0..3 hold three Apidra automated boluses and four logged
    Afrezza doses: the inhaled doses are counted and the day's type is
    Apidra. Days 4..27 are ordinary Apidra autobolus days."""
    rows = []
    for day_index in range(INSULIN_DAYS):
        day = INSULIN_START + timedelta(days=day_index)
        if day_index < INSULIN_INHALED_DAYS:
            rows.extend(_plugin_branded_dose_rows(user_id, day, "Apidra",
                                                  automated_boluses=INSULIN_INHALED_DAY_AUTOMATED_BOLUSES))
            rows.extend(_logged_inhaled_dose_rows(user_id, day, "Afrezza", INSULIN_INHALED_DOSE_HOURS))
            rows.extend(_flat_cbg_rows(user_id, day, INSULIN_GLUCOSE_MGDL["Apidra"]))
        else:
            rows.extend(_insulin_day_rows(user_id, day_index, INSULIN_DAY_AUTOBOLUS, "Apidra"))
    return rows


def _archetype_insulin_type2_novolog(user_id="int_user_50"):
    """A user of diagnosis group type 2 (INSULIN_DIAGNOSIS_TYPE_OF_USER) on
    Novolog autobolus for 28 days: branded outcome days kept as rows with the
    group as a column, selected out by the loaders' primary groups."""
    rows = []
    for day_index in range(INSULIN_DAYS):
        rows.extend(_insulin_day_rows(user_id, day_index, INSULIN_DAY_AUTOBOLUS, "Novolog"))
    return rows


def _archetype_insulin_two_rapid_brands(user_id="int_user_51"):
    """Two brands of one class: Novolog autobolus days 0..13, then Humalog
    autobolus days 14..27. The rapid-acting class row covers all 28 days;
    each brand row covers its own 14."""
    rows = []
    for day_index in range(INSULIN_DAYS):
        brand = "Novolog" if day_index < INSULIN_PERIOD_DAYS else "Humalog"
        rows.extend(_insulin_day_rows(user_id, day_index, INSULIN_DAY_AUTOBOLUS, brand))
    return rows


# The diagnosis type of each synthetic user who is not type 1; every other user
# is type 1 (build_user_diagnosis_type).
INSULIN_DIAGNOSIS_TYPE_OF_USER = {"int_user_50": "type2"}


# ---------------------------------------------------------------------------
# Archetype builders (exercise sessions; the exercise presets plan, §9)
# ---------------------------------------------------------------------------
#
# Each user spans days 0 to 27 of a window disjoint from every other fixture
# window: a candidate 28-day window (test_analysis_6_3a) and nothing longer. Every
# day of these users that carries dosing is a temporary-basal day (Loop 3.2.0
# unless stated), so they never reach the autobolus-day populations (IR-2, IR-3,
# IR-6B's C2 series) and form no transition, stable, or durability window. Their
# named presets enter overrides_all on temporary-basal days only. No user has a
# pump-settings record (the settings criterion passes) and every user is an
# adult of type 1. Every reading is EXERCISE_GLUCOSE_MGDL unless a builder sets
# it, and every session starts 2 minutes after a 5-minute reading, so a session
# window of L minutes holds L / 5 readings and an after window 24.

EXERCISE_START = date(2025, 3, 3)
EXERCISE_DAYS = 28
EXERCISE_GLUCOSE_MGDL = 150.0
EXERCISE_DOSING_EVENTS = 10                # temporary basals of a dosing day, 06:00 to 10:30
EXERCISE_BEFORE_LOOP_3_VERSION = "2.2.0"   # int_user_57's day 2
EXERCISE_READINGS_PER_DAY = 288


def _exercise_time(day_index, hour, minute, second=0):
    """The UTC time on day `day_index` of the exercise window."""
    day = EXERCISE_START + timedelta(days=day_index)
    return datetime(day.year, day.month, day.day, hour, minute, second)


def _exercise_slot(hour, minute):
    """The index of the 5-minute reading at hour:minute in a day's 288 readings."""
    return (60 * hour + minute) // 5


def _exercise_readings(changes=None):
    """A day's 288 readings, every one EXERCISE_GLUCOSE_MGDL except `changes`
    ({slot: mg/dL, or None for no reading})."""
    values = [EXERCISE_GLUCOSE_MGDL] * EXERCISE_READINGS_PER_DAY
    for slot, value in (changes or {}).items():
        values[slot] = value
    return values


def _exercise_day_rows(user_id, day_index, dosing=True, version=DEFAULT_VERSION, readings=None):
    """One day of an exercise archetype: a temporary-basal dosing day (unless `dosing`
    is False, a day with no dose and so no row in the day table) and a full day of
    readings (`readings`, the 288 values of _exercise_readings; every one
    EXERCISE_GLUCOSE_MGDL when None)."""
    day = EXERCISE_START + timedelta(days=day_index)
    rows = []
    if dosing:
        rows.extend(_temp_basal_day_rows(user_id, day, n_events=EXERCISE_DOSING_EVENTS, version=version))
    rows.extend(_cbg_rows_with_gaps(user_id, day, readings if readings is not None else _exercise_readings()))
    return rows


def _exercise_span_rows(user_id):
    """Days 0 and 27: ordinary dosing days, so the user spans the 28-day window."""
    return _exercise_day_rows(user_id, 0) + _exercise_day_rows(user_id, EXERCISE_DAYS - 1)


def _archetype_exercise_records(user_id="int_user_52"):
    """The workout records of §7.1: duplicates, units, and records left out.

    Day 2, three records at 14:02: Running 45 minutes uploaded 15:00, Walking 2700
    seconds uploaded 16:00, Cycling 30 minutes uploaded 20:00, and a fourth, Running 45
    minutes at 14:02:00.400 uploaded 20:00, the same start to the second. The most
    recently created are the two of 20:00; of those the longest wins: Running, a
    45-minute session of one record (the Walking record is as long and was created
    earlier). (Were starts not taken to the second, the fourth would be a record of
    its own, merged into the session, which would then end 0.4 seconds later.)
    Day 4, Yoga and Cycling at 14:02, 40 minutes each, uploaded at their start: the
    first name wins, Cycling.
    Day 6, Swimming 0.5 hours at 14:02: a 30-minute session.
    Day 8, Running - Outdoor at 14:02, 25 minutes written as {"$numberInt": "25"}: a
    25-minute running session; and three records left out: one in kilometers at
    16:02 (no duration), one of 0 minutes at 17:02, and one with no time.
    Records 11, with a start 10, with a start and a duration 8, after duplicates 4,
    sessions 4."""
    rows = _exercise_span_rows(user_id)
    for day_index in (2, 4, 6, 8):
        rows.extend(_exercise_day_rows(user_id, day_index))
    start = _exercise_time(2, 14, 2)
    rows.append(_workout_row(user_id, start, 45, "minutes", "Running", created=_exercise_time(2, 15, 0)))
    rows.append(_workout_row(user_id, start, 2700, "seconds", "Walking", created=_exercise_time(2, 16, 0)))
    rows.append(_workout_row(user_id, start, 30, "minutes", "Cycling", created=_exercise_time(2, 20, 0)))
    rows.append(_workout_row(user_id, start.replace(microsecond=400000), 45, "minutes", "Running",
                             created=_exercise_time(2, 20, 0)))
    start = _exercise_time(4, 14, 2)
    rows.append(_workout_row(user_id, start, 40, "minutes", "Yoga"))
    rows.append(_workout_row(user_id, start, 40, "minutes", "Cycling"))
    rows.append(_workout_row(user_id, _exercise_time(6, 14, 2), 0.5, "hours", "Swimming"))
    rows.append(_workout_row(user_id, _exercise_time(8, 14, 2), {"$numberInt": "25"}, "minutes", "Running - Outdoor"))
    rows.append(_workout_row(user_id, _exercise_time(8, 16, 2), 5, "kilometers", "Running"))
    rows.append(_workout_row(user_id, _exercise_time(8, 17, 2), 0, "minutes", "Walking"))
    rows.append(_workout_row(user_id, None, 30, "minutes", "Walking", created=_exercise_time(8, 18, 0)))
    return rows


def _archetype_exercise_merging(user_id="int_user_53"):
    """Sessions from overlapping records (§7.2).

    Day 2, a chain: Running 14:02-14:32, Cycling 14:22-15:02, Walking 14:57-15:27.
    Walking overlaps Cycling only, so the three are one session, 14:02-15:27 (85
    minutes), cycling (the longest record).
    Day 4, two records that touch: Running 14:02-14:32 and Walking 14:32-15:02, two
    sessions. The second starts in the first's after window, so that window is not
    analyzed; the second is not isolated.
    Day 6, two records of equal length: Yoga 14:02-14:32 and Running 14:12-14:42, one
    session 14:02-14:42 of the earlier, mind-body and flexibility."""
    rows = _exercise_span_rows(user_id)
    for day_index in (2, 4, 6):
        rows.extend(_exercise_day_rows(user_id, day_index))
    rows.append(_workout_row(user_id, _exercise_time(2, 14, 2), 30, "minutes", "Running"))
    rows.append(_workout_row(user_id, _exercise_time(2, 14, 22), 40, "minutes", "Cycling"))
    rows.append(_workout_row(user_id, _exercise_time(2, 14, 57), 30, "minutes", "Walking"))
    rows.append(_workout_row(user_id, _exercise_time(4, 14, 2), 30, "minutes", "Running"))
    rows.append(_workout_row(user_id, _exercise_time(4, 14, 32), 30, "minutes", "Walking"))
    rows.append(_workout_row(user_id, _exercise_time(6, 14, 2), 30, "minutes", "Yoga"))
    rows.append(_workout_row(user_id, _exercise_time(6, 14, 12), 30, "minutes", "Running"))
    return rows


def _archetype_exercise_duration_bounds(user_id="int_user_54"):
    """The duration criterion and bands (§7.2): Walking sessions of 20 minutes (day 2,
    14:02), 19 (day 4, 14:02), 240 (day 6, 12:02), 241 (day 8, 12:02), and 90 (day
    10, 14:02). 20, 240, and 90 pass; 90 is in the band of 90 minutes or more. Day 12,
    14:02: a record of 0.4 seconds, whose end rounds to its start, so a session of no
    length (the first production build stopped on a division by it, 2026-12-08)."""
    rows = _exercise_span_rows(user_id)
    for day_index in (2, 4, 6, 8, 10, 12):
        rows.extend(_exercise_day_rows(user_id, day_index))
    for day_index, hour, minutes in ((2, 14, 20), (4, 14, 19), (6, 12, 240), (8, 12, 241), (10, 14, 90)):
        rows.append(_workout_row(user_id, _exercise_time(day_index, hour, 2), minutes, "minutes", "Walking"))
    rows.append(_workout_row(user_id, _exercise_time(12, 14, 2), 0.4, "seconds", "Walking"))
    return rows


def _archetype_exercise_groups(user_id="int_user_55"):
    """One session per exposure group (§7.5), each 14:02-15:02 (60 minutes) on its own day.

    Day 2   preset at the start: preset "Running" starts at 14:02, exactly at the start
            (needs 50%, target 150-170, 1 hour).
    Day 4   preset ended before the start: preset "Errands" 12:02-14:02 ends exactly at
            the start (needs 70%, no own target, 2 hours).
    Day 6   preset started during: a custom override (no name) at 14:22 (needs 80%,
            target 110-130, 30 minutes).
    Day 8   preset started during, 2 minutes after the start (the clock check): preset
            "Bike" at 14:04 (needs 60%, target 140-160, 1 hour).
    Day 10  a pre-meal override, then a preset in effect at the start: pre-meal at 13:32,
            then preset "Workout" at 13:52 (needs 60%, target 140-160, 1 hour), to 14:52.
            The two run on separate tracks, so the pre-meal runs its hour to 14:32, in
            effect in the session.
    Day 12  a preset, then a pre-meal override started while it runs: preset "Workout"
            at 13:32 (1 hour), pre-meal at 13:52. The pre-meal does not end the preset,
            which is in effect at the start to 14:32; the pre-meal is in effect in the
            session.
    Day 14  pre-meal override only: pre-meal at 13:32 (1 hour).
    Day 16  no override, with a sleep record at 13:02 (a type not from Loop, counted only;
            no scale factor and no target, so it carries no settings; 1 hour).
    Day 18  no override, with preset "Running" starting at 15:32, in the after window.
    Day 20  a pre-meal override in the lookback only, then a preset in effect at the
            start: pre-meal 12:32-13:32, ended before the start, then preset "Workout"
            at 13:52 (needs 60%, target 140-160, 1 hour). A pre-meal override counted
            (in the lookback) but not in effect in the session.
    Day 22  a pre-meal override with no duration (Loop writes none for an override set to
            run until it is turned off) at 13:32: it runs to the next pre-meal override,
            at 13:32 on day 26, so it is in effect in day 22's session and in day 24's,
            which has no override of its own; both are "pre-meal override only".
    Day 26  a dosing day with no session: a second pre-meal override with no duration at
            13:32, the last of the track, which runs to the end of the data (midnight
            after day 27, the user's last day).
    Every pre-meal override has the target 80-100 and no scale factor."""
    rows = _exercise_span_rows(user_id)
    for day_index in (2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24):
        rows.extend(_exercise_day_rows(user_id, day_index))
        rows.append(_workout_row(user_id, _exercise_time(day_index, 14, 2), 60, "minutes", "Running"))
    rows.extend(_exercise_day_rows(user_id, 26))

    def premeal(day_index, hour, minute, duration_seconds=3600):
        return _override_row(user_id, _exercise_time(day_index, hour, minute), None, br_sf=None, cr_isf_sf=None,
                             target_low_mgdl=80.0, target_high_mgdl=100.0, duration_seconds=duration_seconds,
                             override_type=OVERRIDE_TYPE_PREMEAL)

    rows += [
        _override_row(user_id, _exercise_time(2, 14, 2), "Running", br_sf=0.5, cr_isf_sf=2.0,
                      target_low_mgdl=150.0, target_high_mgdl=170.0, duration_seconds=3600),
        _override_row(user_id, _exercise_time(4, 12, 2), "Errands", br_sf=0.7, cr_isf_sf=1.0 / 0.7,
                      target_low_mgdl=None, target_high_mgdl=None, duration_seconds=7200),
        _override_row(user_id, _exercise_time(6, 14, 22), None, br_sf=0.8, cr_isf_sf=1.25,
                      target_low_mgdl=110.0, target_high_mgdl=130.0, duration_seconds=1800,
                      override_type=OVERRIDE_TYPE_CUSTOM),
        _override_row(user_id, _exercise_time(8, 14, 4), "Bike", br_sf=0.6, cr_isf_sf=1.0 / 0.6,
                      target_low_mgdl=140.0, target_high_mgdl=160.0, duration_seconds=3600),
        premeal(10, 13, 32),
        _override_row(user_id, _exercise_time(10, 13, 52), "Workout", br_sf=0.6, cr_isf_sf=1.0 / 0.6,
                      target_low_mgdl=140.0, target_high_mgdl=160.0, duration_seconds=3600),
        _override_row(user_id, _exercise_time(12, 13, 32), "Workout", br_sf=0.6, cr_isf_sf=1.0 / 0.6,
                      target_low_mgdl=140.0, target_high_mgdl=160.0, duration_seconds=3600),
        premeal(12, 13, 52),
        premeal(14, 13, 32),
        _override_row(user_id, _exercise_time(16, 13, 2), None, br_sf=None, cr_isf_sf=None,
                      target_low_mgdl=None, target_high_mgdl=None, duration_seconds=3600,
                      override_type=OVERRIDE_TYPE_SLEEP),
        _override_row(user_id, _exercise_time(18, 15, 32), "Running", br_sf=0.5, cr_isf_sf=2.0,
                      target_low_mgdl=150.0, target_high_mgdl=170.0, duration_seconds=3600),
        premeal(20, 12, 32),
        _override_row(user_id, _exercise_time(20, 13, 52), "Workout", br_sf=0.6, cr_isf_sf=1.0 / 0.6,
                      target_low_mgdl=140.0, target_high_mgdl=160.0, duration_seconds=3600),
        premeal(22, 13, 32, duration_seconds=None),
        premeal(26, 13, 32, duration_seconds=None),
    ]
    return rows


# int_user_56's presets at the start, one per day: (day, basal rate scale factor,
# target low and high in mg/dL, written in mmol/L). Needs 30% and 50% are the
# reference setting's edges and in; 29% and 51% are out. The reference setting
# does not read the target (MC, 2026-12-10); the targets differ so that the
# staged bounds are still checked.
EXERCISE_REFERENCE_EDGE_PRESETS = (
    (2, 0.30, 120.0, 140.0),
    (4, 0.50, 130.0, 150.0),
    (6, 0.29, 130.0, 140.0),
    (8, 0.51, 130.0, 140.0),
)


def _archetype_exercise_reference_edges(user_id="int_user_56"):
    """Presets at the edges of the reference setting (§7.9): on each day of
    EXERCISE_REFERENCE_EDGE_PRESETS, preset "Exercise" at 13:52 (1 hour) and a Cycling
    session 14:02-14:42, so the preset is in effect at the start for the whole session."""
    rows = _exercise_span_rows(user_id)
    for day_index, factor, target_low, target_high in EXERCISE_REFERENCE_EDGE_PRESETS:
        rows.extend(_exercise_day_rows(user_id, day_index))
        rows.append(_workout_row(user_id, _exercise_time(day_index, 14, 2), 40, "minutes", "Cycling"))
        rows.append(_override_row(user_id, _exercise_time(day_index, 13, 52), "Exercise", br_sf=factor,
                                  cr_isf_sf=1.0 / factor, target_low_mgdl=target_low,
                                  target_high_mgdl=target_high, duration_seconds=3600))
    return rows


def _archetype_exercise_loop_version(user_id="int_user_57"):
    """The override recording criterion (§7.3) and data check 8.4a. Each day a Walking
    session 14:02-14:42 with preset "Run" at 13:52 (needs 50%, target 150-170, 1 hour):
    day 2 a Loop 2.2.0 dosing day (eligible, but before Loop 3), day 4 a day with no
    dose (no row in the day table), day 6 an ordinary Loop 3.2.0 dosing day."""
    rows = _exercise_span_rows(user_id)
    rows.extend(_exercise_day_rows(user_id, 2, version=EXERCISE_BEFORE_LOOP_3_VERSION))
    rows.extend(_exercise_day_rows(user_id, 4, dosing=False))
    rows.extend(_exercise_day_rows(user_id, 6))
    for day_index in (2, 4, 6):
        rows.append(_workout_row(user_id, _exercise_time(day_index, 14, 2), 40, "minutes", "Walking"))
        rows.append(_override_row(user_id, _exercise_time(day_index, 13, 52), "Run", br_sf=0.5, cr_isf_sf=2.0,
                                  target_low_mgdl=150.0, target_high_mgdl=170.0, duration_seconds=3600))
    return rows


def _archetype_exercise_isolation(user_id="int_user_58"):
    """The isolation criterion (§7.3) and the session after a window (§7.6), 30-minute
    Walking sessions. Day 2 14:02: the user's first session, no previous one. Day 4
    10:02 and 12:31: the second starts 119 minutes after the first ends (not isolated,
    and it starts in the first's after window). Day 6 10:02 and 12:32: the second
    starts 120 minutes after the first ends (isolated, and exactly at the end of the
    first's after window, which is analyzed)."""
    rows = _exercise_span_rows(user_id)
    for day_index in (2, 4, 6):
        rows.extend(_exercise_day_rows(user_id, day_index))
    for day_index, hour, minute in ((2, 14, 2), (4, 10, 2), (4, 12, 31), (6, 10, 2), (6, 12, 32)):
        rows.append(_workout_row(user_id, _exercise_time(day_index, hour, minute), 30, "minutes", "Walking"))
    return rows


# int_user_59's day 2 around its session 14:02-14:47: (first slot, last slot, mg/dL).
EXERCISE_GLUCOSE_PROFILE = (
    (0, _exercise_slot(14, 0), 170.0),                         # up to the start: the starting glucose
    (_exercise_slot(14, 5), _exercise_slot(14, 40), 120.0),    # the session
    (_exercise_slot(14, 45), _exercise_slot(14, 45), 110.0),   # its last reading: the ending glucose
    (_exercise_slot(14, 50), _exercise_slot(14, 55), 90.0),    # the after window
    (_exercise_slot(15, 0), _exercise_slot(15, 10), 50.0),     # three below 54: a hypoglycemic event
    (_exercise_slot(15, 15), _exercise_slot(16, 45), 90.0),
)


def _archetype_exercise_glucose(user_id="int_user_59"):
    """Glucose, carbohydrate, and coverage (§7.6, §7.7). Two Running sessions 14:02-14:47.
    Day 2 follows EXERCISE_GLUCOSE_PROFILE (the rest of the day at EXERCISE_GLUCOSE_MGDL),
    with carbohydrate entries at 13:00 (40 g, before the 60 minutes), 14:00 (30 g), and
    15:00 (20 g, after the end). Day 4 has no readings from 14:15 to 14:45: 2 of the
    session window's 9 (not covered) and no ending glucose."""
    rows = _exercise_span_rows(user_id)
    profile = {}
    for first, last, mgdl in EXERCISE_GLUCOSE_PROFILE:
        profile.update({slot: mgdl for slot in range(first, last + 1)})
    rows.extend(_exercise_day_rows(user_id, 2, readings=_exercise_readings(profile)))
    gap = {slot: None for slot in range(_exercise_slot(14, 15), _exercise_slot(14, 45) + 1)}
    rows.extend(_exercise_day_rows(user_id, 4, readings=_exercise_readings(gap)))
    day = EXERCISE_START + timedelta(days=2)
    rows += [_food_row(user_id, day, 13, 40.0), _food_row(user_id, day, 14, 30.0), _food_row(user_id, day, 15, 20.0)]
    for day_index in (2, 4):
        rows.append(_workout_row(user_id, _exercise_time(day_index, 14, 2), 45, "minutes", "Running"))
    return rows


def _archetype_exercise_no_starting_glucose(user_id="int_user_60"):
    """A session with no starting glucose (§7.6): Running 14:02-14:47 on day 2, which has
    no reading from 13:35 to 14:00, the 30 minutes up to the start."""
    rows = _exercise_span_rows(user_id)
    gap = {slot: None for slot in range(_exercise_slot(13, 35), _exercise_slot(14, 0) + 1)}
    rows.extend(_exercise_day_rows(user_id, 2, readings=_exercise_readings(gap)))
    rows.append(_workout_row(user_id, _exercise_time(2, 14, 2), 45, "minutes", "Running"))
    return rows


# ---------------------------------------------------------------------------
# Top-level fixture composition
# ---------------------------------------------------------------------------


# Keys are functions (each returns rows for one user). Driving the build with a
# dict-of-callables makes it trivial to add archetypes incrementally.
ARCHETYPES = {
    "int_user_01": _archetype_tir_improver,
    "int_user_02": _archetype_tir_decliner,
    "int_user_03": _archetype_hypo_event_user,
    "int_user_04": _archetype_version_filtered,
    "int_user_05": _archetype_cbg_undercoverage,
    "int_user_06": _archetype_guardrail_violator,
    "int_user_07": _archetype_age_filtered,
    "int_user_08": _archetype_multi_preset,
    "int_user_09": _archetype_single_preset_ab_only,
    "int_user_12": _archetype_stable_carbs,
    "int_user_13": _archetype_increased_carbs,
    "int_user_14": _archetype_decreased_carbs,
    "int_user_15": _archetype_demo_child,
    "int_user_16": _archetype_demo_senior,
    "int_user_19": _archetype_stable_ab_jaeb,
    "int_user_20": _archetype_stable_ab_no_jaeb,
    "int_user_21": _archetype_adopt_sustain,
    "int_user_22": _archetype_adopt_discontinue,
    "int_user_23": _archetype_insufficient_followup,
    "int_user_24": _archetype_carb_outlier,
    "int_user_25": _archetype_day_undercoverage,
    # IR-1002 guardrail groups (PLN IR-1002). Short, disjoint window — see
    # IR1002_START. never_preset is covered by the existing archetypes above,
    # which have AB days and no overrides in that window.
    "int_user_26": _archetype_ir1002_compliant,
    "int_user_27": _archetype_ir1002_p_violator,
    "int_user_28": _archetype_ir1002_m_fallback,
    "int_user_29": _archetype_ir1002_pre_first_ab,
    "int_user_30": _archetype_ir1002_multiday_span,
    "int_user_31": _archetype_ir1002_indeterminate,
    "int_user_32": _archetype_ir1002_both,
    # IR-6B dose-response (analysis_ir-6b). All-AB disjoint window — see
    # IR6B_START. These users also flow into the IR-1002 universes (the
    # IR-2/IR-3 cohorts grow, which is safe: every IR-2/IR-3 assertion is
    # per-user or relative) and into 6-3a's Loop-user stages (relative too).
    "int_user_33": _archetype_ir6b_dose_response,
    "int_user_34": _archetype_ir6b_filter_mechanics,
    "int_user_35": _archetype_ir6b_c2_exclusions,
    # Five interchangeable single-activation users sharing the 50% needs
    # level; the lambdas exist only to bind each user id to the shared builder.
    "int_user_36": lambda: _archetype_ir6b_line_level_user("int_user_36"),
    "int_user_37": lambda: _archetype_ir6b_line_level_user("int_user_37"),
    "int_user_38": lambda: _archetype_ir6b_line_level_user("int_user_38"),
    "int_user_39": lambda: _archetype_ir6b_line_level_user("int_user_39"),
    "int_user_40": lambda: _archetype_ir6b_line_level_user("int_user_40"),
    # Plugin-only Loop 3.2 (execution plan Step 2 item 1): automated boluses
    # uploaded with subType normal. Disjoint window, see PLUGIN32_START.
    "int_user_41": _archetype_plugin32_transition,
    "int_user_42": _archetype_plugin32_autobolus_only,
    # TODO: int_user_07, 10, 11, 17, 18 — see archetypes.md for the full catalog.
}

# True leaves the insulin class users out of the fixture and the insulin step
# out of the harness, for a hold on the insulin class analysis (MC held it back
# on 2026-12-05 and included it again on 2026-12-07). A hold also needs the
# staging driver's HELD_BACK_STEPS, the analysis driver's HELD_BACK_ANALYSES,
# the test runner's HELD_BACK_TESTS, and the yml tasks;
# testing/production_runs/test_held_back_work.py keeps the five in step.
INSULIN_USERS_HELD_BACK = False

# The insulin class analysis (PLN-RFAI-0001): doses carrying a brand on the
# plugin or the Apple Health route. Disjoint window, see INSULIN_START.
INSULIN_ARCHETYPES = {
    "int_user_43": _archetype_insulin_plugin_novolog_transition,
    "int_user_44": _archetype_insulin_apple_health_lyumjev_transition,
    "int_user_45": _archetype_insulin_switch_transition,
    "int_user_46": _archetype_insulin_unbranded_first_period,
    "int_user_47": _archetype_insulin_pediatric_temp_basal_fiasp,
    "int_user_48": _archetype_insulin_day_edges,
    "int_user_49": _archetype_insulin_apidra_with_afrezza,
    "int_user_50": _archetype_insulin_type2_novolog,
    "int_user_51": _archetype_insulin_two_rapid_brands,
}
if not INSULIN_USERS_HELD_BACK:
    ARCHETYPES.update(INSULIN_ARCHETYPES)

# The exercise presets analysis (the exercise presets plan, §9): workout records
# and overrides with known answers. Disjoint window, see EXERCISE_START. Always in
# the fixture; the harness stages their tables only with the insulin tables,
# because the session staging reads dosing_day_insulin_cohort.
EXERCISE_ARCHETYPES = {
    "int_user_52": _archetype_exercise_records,
    "int_user_53": _archetype_exercise_merging,
    "int_user_54": _archetype_exercise_duration_bounds,
    "int_user_55": _archetype_exercise_groups,
    "int_user_56": _archetype_exercise_reference_edges,
    "int_user_57": _archetype_exercise_loop_version,
    "int_user_58": _archetype_exercise_isolation,
    "int_user_59": _archetype_exercise_glucose,
    "int_user_60": _archetype_exercise_no_starting_glucose,
}
ARCHETYPES.update(EXERCISE_ARCHETYPES)


def _nma_archetypes():
    """The PLN-1008 archetype module (build_synthetic_nma_bddp), imported on use so
    the two modules can read each other's constants without an import cycle."""
    try:
        from . import build_synthetic_nma_bddp as nma
    except ImportError:
        import build_synthetic_nma_bddp as nma  # type: ignore  (run or imported by bare name)
    return nma


def _build_bddp_rows():
    """Every archetype's rows: the FDA users of this module, then the PLN-1008 users
    (since 2026-11-17 one fixture serves every staging chain; in production an NMA
    user is an FDA user)."""
    rows = []
    for user_id, builder in ARCHETYPES.items():
        rows.extend(builder())
    nma = _nma_archetypes()
    rows.extend(nma.to_bddp_row(r) for r in nma.build_rows())
    return rows


def user_count():
    """Every user of the fixture, FDA and PLN-1008 archetypes together."""
    return len(ARCHETYPES) + len(_nma_archetypes().ARCHETYPES)


def build(spark, bddp_table):
    """Materialize the synthetic BDDP fixture as a Unity Catalog table."""
    rows = _build_bddp_rows()
    (
        spark.createDataFrame(rows, schema=BDDP_SCHEMA)
        .write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(bddp_table)
    )
    print(f"Wrote {len(rows):,} BDDP rows ({user_count()} users) to {bddp_table}")


# ---------------------------------------------------------------------------
# Auxiliary tables (demographics, JAEB linkage)
# ---------------------------------------------------------------------------


# Demographics for each archetype. dob is back-computed from the desired age at
# SEG1_START so analysis 8-5's age binning lands the user in the right bucket.
_DEMOGRAPHICS = {
    "int_user_01": {"gender": "F", "age_years": 30, "yld_years": 5},
    "int_user_02": {"gender": "M", "age_years": 45, "yld_years": 15},
    "int_user_03": {"gender": "M", "age_years": 12, "yld_years": 3},
    "int_user_04": {"gender": "F", "age_years": 20, "yld_years": 8},
    "int_user_05": {"gender": "M", "age_years": 50, "yld_years": 20},
    "int_user_06": {"gender": "F", "age_years": 65, "yld_years": 30},
    "int_user_07": {"gender": "M", "age_years": 5, "yld_years": 1},  # age <6 → dropped
    "int_user_08": {"gender": "F", "age_years": 35, "yld_years": 10},
    "int_user_09": {"gender": "M", "age_years": 28, "yld_years": 6},
    "int_user_12": {"gender": "M", "age_years": 30, "yld_years": 5},
    "int_user_13": {"gender": "F", "age_years": 40, "yld_years": 10},
    "int_user_14": {"gender": "M", "age_years": 25, "yld_years": 3},
    "int_user_15": {"gender": "M", "age_years": 8, "yld_years": 1},   # Children (6–<12) age bin
    "int_user_16": {"gender": "F", "age_years": 70, "yld_years": 30}, # Older Adults (≥65) age bin
    "int_user_19": {"gender": "F", "age_years": 35, "yld_years": 10},
    "int_user_20": {"gender": "M", "age_years": 35, "yld_years": 10},
    "int_user_21": {"gender": "F", "age_years": 30, "yld_years": 8},
    "int_user_22": {"gender": "M", "age_years": 30, "yld_years": 8},
    "int_user_23": {"gender": "F", "age_years": 30, "yld_years": 5},
    "int_user_24": {"gender": "M", "age_years": 30, "yld_years": 5},
    "int_user_25": {"gender": "F", "age_years": 33, "yld_years": 7},
    # IR-1002 guardrail-group archetypes — all adults, so the age gate never
    # binds and group membership is decided purely by preset configuration.
    "int_user_26": {"gender": "F", "age_years": 34, "yld_years": 9},
    "int_user_27": {"gender": "M", "age_years": 41, "yld_years": 12},
    "int_user_28": {"gender": "F", "age_years": 29, "yld_years": 6},
    "int_user_29": {"gender": "M", "age_years": 37, "yld_years": 11},
    "int_user_30": {"gender": "F", "age_years": 45, "yld_years": 20},
    "int_user_31": {"gender": "M", "age_years": 52, "yld_years": 24},
    "int_user_32": {"gender": "F", "age_years": 31, "yld_years": 8},
    # IR-6B dose-response archetypes — all adults so the age gate never binds
    # (dob is back-computed from SEG1_START, so ages read ~1y older by the
    # IR6B window; still nowhere near the <6 cutoff).
    "int_user_33": {"gender": "F", "age_years": 36, "yld_years": 12},
    "int_user_34": {"gender": "M", "age_years": 42, "yld_years": 18},
    "int_user_35": {"gender": "F", "age_years": 27, "yld_years": 5},
    "int_user_36": {"gender": "M", "age_years": 33, "yld_years": 9},
    "int_user_37": {"gender": "F", "age_years": 39, "yld_years": 14},
    "int_user_38": {"gender": "M", "age_years": 48, "yld_years": 22},
    "int_user_39": {"gender": "F", "age_years": 26, "yld_years": 4},
    "int_user_40": {"gender": "M", "age_years": 55, "yld_years": 30},
    # Plugin-only Loop 3.2 archetypes — adults, so the age gate never binds.
    "int_user_41": {"gender": "F", "age_years": 38, "yld_years": 11},
    "int_user_42": {"gender": "M", "age_years": 44, "yld_years": 16},
}

# Insulin class archetypes: adults (band 18+) except int_user_47, whose age is
# set so build_user_dates writes INSULIN_PEDIATRIC_DATE_OF_BIRTH (dob =
# SEG1_START - int(365.25 * age_years) days; the half day keeps the truncation
# on the intended whole day). In the fixture only when INSULIN_USERS_HELD_BACK
# is False.
INSULIN_DEMOGRAPHICS = {
    "int_user_43": {"gender": "F", "age_years": 32, "yld_years": 10},
    "int_user_44": {"gender": "M", "age_years": 46, "yld_years": 21},
    "int_user_45": {"gender": "F", "age_years": 29, "yld_years": 7},
    "int_user_46": {"gender": "M", "age_years": 53, "yld_years": 25},
    "int_user_47": {"gender": "F",
                    "age_years": ((SEG1_START - INSULIN_PEDIATRIC_DATE_OF_BIRTH).days + 0.5) / 365.25,
                    "yld_years": 3},
    "int_user_48": {"gender": "M", "age_years": 40, "yld_years": 13},
    "int_user_49": {"gender": "F", "age_years": 36, "yld_years": 15},
    "int_user_50": {"gender": "M", "age_years": 58, "yld_years": 9},
    "int_user_51": {"gender": "F", "age_years": 43, "yld_years": 19},
}
if not INSULIN_USERS_HELD_BACK:
    _DEMOGRAPHICS.update(INSULIN_DEMOGRAPHICS)

# Exercise archetypes: adults, so the age criterion never binds.
EXERCISE_DEMOGRAPHICS = {
    "int_user_52": {"gender": "F", "age_years": 31, "yld_years": 9},
    "int_user_53": {"gender": "M", "age_years": 27, "yld_years": 6},
    "int_user_54": {"gender": "F", "age_years": 47, "yld_years": 20},
    "int_user_55": {"gender": "M", "age_years": 35, "yld_years": 12},
    "int_user_56": {"gender": "F", "age_years": 24, "yld_years": 8},
    "int_user_57": {"gender": "M", "age_years": 51, "yld_years": 30},
    "int_user_58": {"gender": "F", "age_years": 39, "yld_years": 14},
    "int_user_59": {"gender": "M", "age_years": 42, "yld_years": 17},
    "int_user_60": {"gender": "F", "age_years": 33, "yld_years": 11},
}
_DEMOGRAPHICS.update(EXERCISE_DEMOGRAPHICS)


# The PLN-1008 archetypes carry a date of birth only; no NMA analysis reads the
# years living with diabetes, and the column has to be present for the FDA
# staging that joins user_dates, so each gets this many years before SEG1_START.
NMA_YEARS_LIVING_WITH_DIABETES = 10


def build_user_dates(spark, table_name):
    rows = []
    for user_id, d in _DEMOGRAPHICS.items():
        dob = SEG1_START - timedelta(days=int(365.25 * d["age_years"]))
        diagnosis_date = SEG1_START - timedelta(days=int(365.25 * d["yld_years"]))
        rows.append({
            "userid": user_id,
            "dob": dob,
            "diagnosis_date": diagnosis_date,
        })
    nma_diagnosis_date = SEG1_START - timedelta(days=int(365.25 * NMA_YEARS_LIVING_WITH_DIABETES))
    for user_id, d in _nma_archetypes().DEMOGRAPHICS.items():
        rows.append({"userid": user_id, "dob": d["dob"], "diagnosis_date": nma_diagnosis_date})
    pdf = pd.DataFrame(rows, columns=["userid", "dob", "diagnosis_date"])
    spark.createDataFrame(pdf).write.mode("overwrite").saveAsTable(table_name)
    print(f"Wrote {len(rows)} demographic rows to {table_name}")


def build_user_gender(spark, table_name):
    rows = [{"userid": uid, "gender": d["gender"]} for uid, d in _DEMOGRAPHICS.items()]
    rows += [{"userid": uid, "gender": g} for uid, g in _nma_archetypes().USER_GENDER.items()]
    pdf = pd.DataFrame(rows, columns=["userid", "gender"])
    spark.createDataFrame(pdf).write.mode("overwrite").saveAsTable(table_name)
    print(f"Wrote {len(rows)} gender rows to {table_name}")


def build_jaeb_link(spark, table_name):
    """One upload ↔ PtID row for int_user_19 (the JAEB-linked stable-AB
    archetype). int_user_20 shares the same BDDP shape but has no row in
    this table — 8-6's INNER JOIN on `uploadID` will exclude it.

    Schema matches production: columns are `uploadID`, `PtID` (joined to
    `bddp_sample_all_2.uploadID` per analysis_8-6_*.py:103-105 and
    analysis_8-7_*.py:85-88).
    """
    rows = [{"uploadID": "upload_19", "PtID": "ptid_19"}]
    pdf = pd.DataFrame(rows, columns=["uploadID", "PtID"])
    spark.createDataFrame(
        pdf, schema="`uploadID` string, `PtID` string"
    ).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table_name)
    print(f"Wrote {len(rows)} JAEB linkage row(s) to {table_name}")


def build_user_diagnosis_type(spark, table_name, loop_recommendations_table):
    """One row per synthetic Loop user, resolved diagnosis = 'type1'.

    Mirrors dev.fda_510k_rwd.user_diagnosis_type (data_staging/
    export_user_diagnosis_type.py): the FDA Loop-user universe is the distinct
    _userId in loop_recommendations. The §8 loaders gate every cohort on
    diagnosis_type = 'type1', so marking every synthetic user type1 keeps the
    cohorts at their pre-gate composition. Because of this, the per-analysis
    integration tests pass whether or not a given loader actually applies the
    gate — the gate's *exclusion* path is therefore exercised separately:
    test_type1_diagnosis_gate.py pins the helper (load_type1_user_ids), and
    test_type1_gate_wired_in_loaders.py pins that every cohort loader CALLS it
    (a no-type1 diagnosis table must empty every analysis cohort).

    Columns match production: _userId, diagnosis_patients, diagnosis_seagull,
    is_jaeb, is_lada, diagnosis_type, diagnosis_group (every synthetic user
    'type1', the primary group, except the users of
    INSULIN_DIAGNOSIS_TYPE_OF_USER, who carry that type as all three).
    """
    # Only the users the fixture holds: with the insulin class users held back,
    # every user is type 1, as before they were added.
    other_types = {user_id: dx for user_id, dx in INSULIN_DIAGNOSIS_TYPE_OF_USER.items() if user_id in ARCHETYPES}
    # Spark SQL refuses a CASE with no WHEN, so with no such user the column is the literal.
    diagnosis_type = ("CASE _userId " + " ".join(
        f"WHEN '{user_id}' THEN '{dx}'" for user_id, dx in other_types.items()
    ) + " ELSE 'type1' END") if other_types else "'type1'"
    spark.sql(f"""
        CREATE OR REPLACE TABLE {table_name} AS
        SELECT DISTINCT
            _userId,
            {diagnosis_type}     AS diagnosis_patients,
            CAST(NULL AS STRING) AS diagnosis_seagull,
            FALSE                AS is_jaeb,
            FALSE                AS is_lada,
            {diagnosis_type}     AS diagnosis_type,
            {diagnosis_type}     AS diagnosis_group
        FROM {loop_recommendations_table}
    """)
    n = spark.table(table_name).count()
    print(f"Wrote {n} diagnosis row(s) to {table_name} "
          f"(type1 except {sorted(other_types)})")
