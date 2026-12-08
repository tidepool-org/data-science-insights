# Synthetic User Archetypes

Catalog of synthetic `_userId`s in the integration-test fixture. Each row is one
deterministic user that exercises a specific cohort-filter branch or analysis
condition in the FDA RWD pipeline. Maintained in lockstep with
`build_synthetic_bddp.py`. The PLN-1008 archetypes (`nma_user_*`, the last
section below, defined in `build_synthetic_nma_bddp.py`) share the fixture
since 2026-11-17; one of them, `nma_user_tdd_drift`, qualifies for the
stable-autobolus and durability populations by design, and the 6-3a and 8-7
tests name it.

Transition users span a 28-day window with `seg1_start = 2024-01-01`
(seg1 = 2024-01-01..2024-01-14, seg2 = 2024-01-15..2024-01-28). Users that
also exercise seg3 (8-2 only) extend through 2024-02-11. Stable-AB and
durability users span a separate later window starting `STABLE_START =
2024-06-01`. Loop version defaults to `3.2.0` unless the archetype tests
version filtering.

**Implementation status** — implemented (in `ARCHETYPES` dict):
01, 02, 03, 04, 05, 06, 08, 09, 12, 13, 14, 15, 16, 19, 20, 21, 22, 23, 24,
25, 26–32 (IR-1002), 33–40 (IR-6B), 41–42 (dose classifier), 43–51 (insulin class),
52–60 (exercise sessions).
Every user is type 1 except `int_user_50` (type 2).
Planned but not implemented (no test currently needs them): 07, 10, 11, 17, 18.

## Transition cohort

| _userId | Archetype | What makes it interesting | Analyses exercised |
|---|---|---|---|
| `int_user_01` | TIR-improver, female 30y/5y dx | seg1 TIR ≈ 50% (frequent highs), seg2 TIR ≈ 75% (highs corrected); passes all filters | 8-1, 8-3, 8-5, 8-8 |
| `int_user_02` | TIR-decliner, male 45y/15y dx | seg1 TIR 75%, seg2 TIR 62.5% (autobolus over-corrects → mild hypos); passes all filters | 8-1, 8-5 |
| `int_user_03` | Hypo-event user, male 12y/3y dx | seg1 has 1 fully-formed hypo event (≥3 consecutive <54, exit on ≥3 consecutive >70); seg2 has 0 | 8-1 |
| `int_user_04` | Version-filtered, female 20y/8y dx | Loop version `3.5.0` (≥ 3.4.0 cutoff); should be DROPPED by analyses 8-1/8-3/8-4/8-5/8-8 | 8-1 (cohort filter check) |
| `int_user_05` | CBG-undercoverage, male 50y/20y dx | Only 2,000 cbg readings in seg1 (below 2,822 threshold); should be DROPPED | 8-1 (cohort filter check) |
| `int_user_06` | Guardrail violator, female 65y/30y dx | pumpSettings has bg_target_max = 200 (> 180 ceiling); should be DROPPED via valid_transition_guardrails | 8-1, 8-5 (cohort filter check) |
| `int_user_07` | Age-filtered, male 5y/1y dx | Age 5 at seg1_start (< 6 minimum in valid_transition_segments); should be DROPPED upstream | 8-1, 8-5 (cohort filter check) |
| `int_user_08` | Multi-preset user, female 35y/10y dx | Three preset names (`Workout`, `Sleep`, `Pre-meal`) each activated 2× in seg1, 2× in seg2, 2× in seg3 — satisfies `is_valid_name_only_seg{2,3}` for all three. Full cbg at 100% time in range on every day (since 2026-12-04, NMA decision D40: the preset analyses use the window the comparison analyzes), so the user is in the transition cohort. cr/isf scale factors 0.7, br scale 0.7, duration 1h. | 8-2 (8.2a/b/c), 8-3, 8-4 |
| `int_user_09` | Single-preset, AB-only, male 28y/6y dx | One `Workout` activation in seg2 only; fails both `is_valid_name_only_seg2` (0 in seg1) and `is_valid_name_only_seg3`. Same full cbg as 08, so also in the transition cohort. | 8-2 (validity gate), 8-3 (validity gate), 8-4 (still counted) |
| `int_user_10` | No-preset user | Zero override events in either phase; serves as 0-duration baseline | 8-4 (zero-baseline) |
| `int_user_11` | Heavy preset use | Long-duration overrides dominating seg1 (e.g. 8h/day Workout); short or no use in seg2 | 8-4 (duration extreme) |
| `int_user_12` | Stable carbs (≤25% CHO change) | Mean carb intake matched ±10% across seg1/seg2 (~150 g/day each) | 8-8 (stable-diet stratum) |
| `int_user_13` | Increased carbs (>25% CHO change) | seg1 mean ~120 g/day, seg2 mean ~180 g/day | 8-8 (increased-diet stratum) |
| `int_user_14` | Decreased carbs (>25% CHO change) | seg1 mean ~180 g/day, seg2 mean ~120 g/day | 8-8 (decreased-diet stratum) |
| `int_user_15` | Demographic: child 8y, M | Cohort representative for age 6-12 bin | 8-5 (age subgroup) |
| `int_user_16` | Demographic: senior 70y, F | Cohort representative for age ≥65 bin | 8-5 (age subgroup) |
| `int_user_17` | Demographic: 25y, F, 0.5y dx | Short YLD (<5y) representative | 8-5 (YLD subgroup) |
| `int_user_18` | Demographic: 50y, M, 25y dx | Long YLD (>15y) representative | 8-5 (YLD subgroup) |
| `int_user_24` | Carb outlier, M 30y/5y dx | Single 200 g food entry per day in seg1 and seg2 — exceeds 8-8's per-entry `carb_grams <= 150` outlier filter ([analysis_8-8_*.py:107-108]). All carb rows dropped → no surviving carb data → excluded from 8-8 via the INNER JOIN. Passes 8-1's cohort with full TIR data. | 8-8 (per-entry outlier check) |

## Stable-AB cohort

| _userId | Archetype | What makes it interesting | Analyses exercised |
|---|---|---|---|
| `int_user_19` | Sustained stable AB + JAEB-linked, F 35y/10y dx | 44 days of 100% AB starting 2024-06-01; first-AB day 2024-06-01, stable 14-day window = 2024-07-01..2024-07-14 (the earliest window of 14 autobolus days starting ≥30 days after the first). `uploadID = "upload_19"` maps to `PtID = "ptid_19"` in `jaeb_upload_to_userid`. | 8-6 (JAEB-linked output) |
| `int_user_20` | Stable AB no JAEB, M 35y/10y dx | Same 44-day shape as 19, but `uploadID` is NULL — excluded from 8-6 by INNER JOIN on JAEB | 8-6 (JAEB exclusion check) |

## Adoption / durability cohort

| _userId | Archetype | What makes it interesting | Analyses exercised |
|---|---|---|---|
| `int_user_21` | Adopt-and-sustain, F 30y/8y dx | 60 days of 100% AB starting 2024-06-01; adopts day 2 (rolling 3-day AB% ≥ 80%); follow-up = 58 days ≥ 56; final 28-day AB% = 100%. | 8-7 (sustained) |
| `int_user_22` | Adopt-and-discontinue, M 30y/8y dx | 30 days of 100% AB then 30 days of TB events only (no smb); adopts day 2; final 28-day AB% = 0% → discontinued event in KM curve. | 8-7 (event) |
| `int_user_23` | Insufficient followup, F 30y/5y dx | 35 days of 100% AB; adopts day 2 but follow-up = 33 days < 56 → dropped by min_followup gate. | 8-7 (cohort filter check) |

## IR-1002 guardrail-group cohort

All seven run 28 autobolus days (10 automated boluses/day, clearing the ≥3
AB-day threshold) with full-coverage CBG, starting `IR1002_START = 2024-09-02`
in a window disjoint from every other fixture window. The length is pinned from
both sides: ≥28 days so they anchor a candidate 28-day window (test_analysis_6_3a
pins that stage exactly against the full Loop-user count), and ≤~35 days so
they cannot produce a stable-AB segment (needs ≥44) or a durability outcome
(needs ≥56 follow-up). Being ~all-AB they also fail the window rule (the first
period needs 12 of 14 temp-basal days), so they enter no §8 analysis cohort.
`never_preset` needs no archetype: the existing users above have AB days and no
overrides in this window.

Guardrail bounds under test: target within [67, 250] mg/dL, insulin needs within
[15%, 200%]; mitigation = needs > 170% with an effective target lower bound
< 110 mg/dL.

| _userId | Archetype | What makes it interesting | Expected group |
|---|---|---|---|
| `int_user_26` | Compliant preset user, F 34y/9y dx | Two in-guardrail activations (needs 100%, target 100–120) | `compliant` |
| `int_user_27` | Preset-guardrail violator, M 41y/12y dx | Target low 40 mg/dL — below the 67 mg/dL bound; needs never above the mitigation threshold | `p_only` |
| `int_user_28` | Mitigation via settings fallback, F 29y/6y dx | Needs 180% with NO preset target, so the effective lower bound comes from the scheduled correction range (100 < 110). The only archetype that exercises `correction_range_history` end-to-end | `m_only` |
| `int_user_29` | Pre-first-AB-day violator, M 37y/11y dx | A P-violating activation on day 0 — a temp-basal day, before the first eligible AB day — plus a compliant one after. Pins the §7.3 qualifying anchor: the violation is flagged but not qualifying | `compliant` |
| `int_user_30` | Multiday span over a non-AB day, F 45y/20y dx | Day 5 is a temp-basal day; a compliant activation on day 4 at 20:00 runs 14 h into it → `is_all_days_ab` FALSE, so IR-3 drops it while IR-2 still classifies the user. A same-day activation on day 8 survives | `compliant` |
| `int_user_31` | Mitigation indeterminate, M 52y/24y dx | Needs 180%, no preset target, and no pumpSettings record at all → unresolvable lower bound; sets `is_m_indeterminate`, not `is_m_violation` | `compliant` (+ `depends_on_indeterminate`) |
| `int_user_32` | Both bounds violated, F 31y/8y dx | Separate activations: a P-violating target (40 mg/dL) and an M-violating combination (needs 180%, own target low 100). Neither violates both alone, so this pins the union-across-activations rollup | `both` |

## IR-6B dose-response cohort (C2)

All eight run `IR6B_DAYS = 28` all-autobolus days (10 automated boluses/day)
starting `IR6B_START = 2024-11-04`, in a window disjoint from every other
fixture window. The length is pinned from both sides exactly like the IR-1002
window: ≥28 days of daily dosing so every user anchors a candidate 28-day
window (test_analysis_6_3a pins that stage against the full Loop-user count),
≤~35 days so no stable-AB segment and no durability outcome can form
(test_analysis_8_7 pins eligible users at exactly 2). Being all-AB from day 0
they also fail the window rule (the first period needs 12 of 14 temp-basal
days), so they enter no §8 analysis cohort.

These users DO flow into the IR-1002 universes: each has eligible AB days, so
the IR-2 cohort and the IR-3 activation set grow (int_user_35 lands in
guardrail group `both`; 33/34/36–40 in `compliant`). That is safe because
every IR-2/IR-3 assertion is per-user (26–32 only) or relative — but any
future ABSOLUTE pin on those cohorts must count these users too. Conversely,
test_analysis_ir_6b pins the IR-6B funnel absolutely, so ANY archetype change
that adds/removes preset activations (in any window) requires re-deriving the
funnel table in that test's docstring.

C1 coverage needs no new archetype: int_user_08's 2-activations-per-day shape
supplies C1a/C1b candidates that all fail IR-6B's single-activation-day
filter, and int_user_09's lone seg2 Workout (2024-01-17, a full-CBG day) is
the fixture's single retained C1b episode — also a C2 member, pinning the
by-design series overlap.

Episode geometry: window = [t0 − 1h, t0 + duration + 3h) on a 5-minute CGM
grid (a truncated episode's window is [t0 − 1h, t0 + 24h)); activations
start on the hour so index = (hour·60 + minute)/5. Filter 4 requires FULL
window disjointness (settled 2026-08-25, MC): at least 4 h from one capped
activation end to the next start, and a clashing pair drops symmetrically.
All engineered CGM values sit ≥2 mg/dL from the 38/70/180/250/500 band
edges (mmol round-trip is inexact) and ≥54 so no hypo events form.

| _userId | Archetype | What makes it interesting | IR-6B role |
|---|---|---|---|
| `int_user_33` | Dose-response C2 user, F 36y/12y dx | Four 10:00 activations: day 2 needs 50% (six 62s ending on the 10:00 reading → anchor 62, bin <70; six post 200s → bands 6/48/6 of 60), day 5 needs 150% ×1h (0/54/6, anchor 100), day 8 needs 150% ×2h (0/54/18 of 72, six 260s → anchor 260, bin >250), day 11 needs 90% with the 09:30–10:00 readings never emitted → no anchor, filter 6 drops it at 88% coverage. The anchor is the latest reading in the 30 minutes up to and including the activation (NMA decision D46). Pooling at level 150: TAR = 24·100/132 = 18.18% ≠ 17.5% mean-of-percentages. | Cases 1–3: band counts, count-pooling, starting bins, filt6-vs-filt7 funnel |
| `int_user_34` | Filter mechanics, M 42y/18y dx | Day 3: two activations on one day → both fail filter 3. Days 6/7 (22:00 then 01:00): 2 h from capped end to next start < the 4 h disjointness floor → windows overlap on [00:00, 02:00) and filter 4 drops BOTH (symmetric; the pre-tightening rule kept the day-7 one). Days 13/14 (20:00 then 01:00, needs 60%): the boundary pair at exactly 4 h — windows touch at day-14 midnight, half-open disjoint, both survive (plan 9.A case 4). Day 20: indefinite activation (stated duration NULL) clipped to end-of-data (655,200 s > 24 h) → truncated: pre 12 / during 288 / post 0 of 300 readings. Non-boundary activations at needs 80%. CBG only on days 13/14/20/21. | Case 4: filters 3–4 (symmetric drop + 4 h boundary), 24 h truncation, no post arm |
| `int_user_35` | C2 exclusion paths, F 27y/5y dx | Day 2: P violation (own target low 40 < 67). Day 5: M violation (needs 180% with own target low 100 < 110; not a P violation). Day 8: compliant at needs 120% — the only C2 episode. The violators are qualifying + all-days-AB, so exclusion is attributable to the violation flags alone; they never enter the episode frame (membership needs in_c1 OR in_c2). IR-2 group: `both`. | Case 5: P/M exclusion from C2 |
| `int_user_36`–`int_user_40` | Line-level users (M/F, adults) | One compliant 1 h activation each on day 3 at needs 50%, flat-100 CBG that day only. With int_user_33's day-2 activation the 50% level holds 6 users ≥ MIN_USERS_FOR_LINE = 5; every other needs level has ≤3 users. | Case 6: line eligibility |

## Dose classifier (execution plan Step 2)

Two plugin-only Loop 3.2 users in their own window (`PLUGIN32_START = 2025-01-06`). Loop 3.2 uploaded
automated boluses with subType normal and a record id ending in bolus/automated; today's decision-match
rule needs a subType other than normal, so only the plugin's automated record id
(`plugin_automated_id`) recognises them. Both are CGM-free, so the loaders' coverage gate keeps them
out of every analysis cohort. `test_loop_dose_classification.py` pins both.

| _userId | Archetype | What makes it interesting | Role |
|---|---|---|---|
| `int_user_41` | Loop 3.2 transition, F 38y/11y dx | 14 temp-basal days, then 14 days of 20 automated boluses with subType normal | Forms a transition segment only through the record id |
| `int_user_42` | Loop 3.2 autobolus only, M 44y/16y dx | 28 days of 20 automated boluses with subType normal | Every day an autobolus day; no segment |

## Insulin class cohort (PLN-RFAI-0001)

Nine users whose doses carry an insulin brand, the only ones in the fixture: the plugin route writes it in
`insulinFormulation` (`$.simple.brand`, Novolog spelled "NovoLog"), the Apple Health route under the payload
key `com.loopkit.InsulinKit.MetadataKeyInsulinType`. Each runs 28 days from `INSULIN_START = 2024-03-04`
(to 2024-03-31) in a window of its own: 28 days so each anchors a candidate 28-day window (test_analysis_6_3a),
under 44 and 56 days so none forms a stable-AB segment or a durability outcome. Ten automated doses a day
unless stated, no pumpSettings record, Loop 3.2.0 on the plugin route. Every reading of a day is the value of
the day's brand (Novolog 120, Humalog 150, Fiasp 110, Lyumjev 130, Apidra 145; an unbranded day 125, the
two-brand day 160 mg/dL), all in range. Days are numbered from 0. `test_insulin_staging_tables.py` pins the
five staged tables per user (Databricks); `test_insulin_archetypes_offline.py` checks the raw rows.

| _userId | Archetype | What makes it interesting | Plan case |
|---|---|---|---|
| `int_user_43` | Plugin Novolog transition, F 32y | Days 0–13 temporary-basal days, 14–27 autobolus days, every dose NovoLog on the plugin route. One window, confirmed Novolog, class RAI, in the transition insulin cohort | 1 |
| `int_user_44` | Apple Health Lyumjev transition, M 46y | The same shape with every dose on the Apple Health route only (no plugin record, no Loop decision): the insulin-type key alone names the window's insulin, and the Loop version is unknown, judged on the dates. Confirmed Lyumjev, class URAI | 2 |
| `int_user_45` | Humalog-to-Fiasp switch, F 29y | Humalog temporary-basal days 0–12; day 13 a temporary-basal day of 12 Humalog and 8 Fiasp doses (two brands: in no population, counted as a day of more than one brand, its type Humalog by dose count); Fiasp autobolus days 14–27. Outcome days in both classes; the window's single-brand days carry two brands, so it is "multiple" | 3 and 4 |
| `int_user_46` | Unbranded first period, M 53y | Days 0–13 temporary-basal doses with no brand on either route, days 14–27 Novolog autobolus. One brand but no single-brand day in the first period: window "not confirmed"; only the autobolus days are outcome days | 5 |
| `int_user_47` | Pediatric Fiasp on temporary basal, F, born 2012-03-11 | 28 Fiasp temporary-basal days and never an autobolus day (no window). Turns 12 on day 7: age 11.9 on day 6 (band 6-11), 12.0 on day 7 (band 12-17); its subgroups split by band and join in the pediatric group 6-17 | 6 and 9 |
| `int_user_48` | Day edges, M 40y | Novolog. Day 0: a temporary basal and two automated boluses (a temporary-basal day); day 1: a temporary basal and three (an autobolus day). Day 2 holds 200 plausible readings (fails the day coverage criterion of 201), day 3 holds 201 (passes). Days 2–27 ordinary autobolus days. The day rules are pinned on hand-built tables by the staging unit tests (test_export_loop_recommendations, test_export_ab_day_cohort); this user puts them on branded days of the shared fixture | 7 and 8 |
| `int_user_49` | Apidra with logged Afrezza, F 36y | Apidra autobolus days (class "not on label"). Days 0–3 hold three Apidra automated boluses and four logged Afrezza doses (plugin boluses with no Loop decision): the inhaled doses are counted, outnumber the branded ones, and the day's type is still Apidra; the four days are not outcome days, since a day with an inhaled dose is not analyzed (MC, 2026-12-07), so the user has 24 outcome days | 10 |
| `int_user_50` | Type 2 on Novolog, M 58y | 28 Novolog autobolus days; the one user of diagnosis group type 2 (`INSULIN_DIAGNOSIS_TYPE_OF_USER`, written by `build_user_diagnosis_type`). Its outcome days are kept as rows with the group as a column; the loaders' primary groups select it out | 11 |
| `int_user_51` | Two rapid-acting brands, F 43y | Novolog autobolus days 0–13, Humalog 14–27. The RAI class subgroup covers all 28 days (mean 135); each brand subgroup its own 14 | 12 |

## Exercise sessions (the exercise presets plan, §9)

Nine users with workout records (`type = physicalActivity`, the duration a JSON object of units and value), the
only ones in the fixture, and Loop overrides typed by `overrideType` (preset, custom, pre-meal `preprandial`,
and one `sleep` record). Each spans days 0 to 27 from `EXERCISE_START = 2025-03-03` in a window of its own, with
ordinary dosing days 0 and 27 and the days named below: a candidate 28-day window and nothing longer. Every
dosing day is a temporary-basal day (ten temporary basals, Loop 3.2.0 unless stated), so none of these users
reaches an autobolus-day population or forms a transition, stable, or durability window. No pump-settings
record; every user is an adult of type 1. Every reading is 150 mg/dL unless stated, and every session starts 2
minutes after a 5-minute reading, so a session window of L minutes holds L / 5 readings and an after window 24.
`test_exercise_staging_tables.py` pins every row of the six staged tables for these users (Databricks);
`testing/data_staging/test_exercise_constants_offline.py` checks the staging SQL's expressions offline. The
harness stages their tables only with the insulin tables, since the session staging reads
`dosing_day_insulin_cohort`.

| _userId | Archetype | What makes it interesting | Plan section |
|---|---|---|---|
| `int_user_52` | Records, F 31y | Day 2: four records at 14:02 to the second (Running 45 minutes uploaded 15:00, Walking 2700 seconds uploaded 16:00, Cycling 30 minutes uploaded 20:00, and Running 45 minutes at 14:02:00.400 uploaded 20:00): the most recently created, then the longest, so one 45-minute Running session of one record. Day 4: Yoga and Cycling, 40 minutes each, one upload time: the first name, Cycling. Day 6: 0.5 hours. Day 8: 25 minutes written `{"$numberInt": "25"}`, and three records left out (kilometers, 0 minutes, no time). Eleven records, ten with a start, eight with a start and a positive duration, four sessions | 7.1 |
| `int_user_53` | Merging, M 27y | Day 2: a chain of three overlapping records, one 85-minute session typed by its longest record (Cycling). Day 4: two records that touch at 14:32, two sessions; the second starts in the first's after window and is not isolated. Day 6: two records of equal length, the session typed by the earlier (Yoga) | 7.2 |
| `int_user_54` | Duration bounds, F 47y | Walking sessions of 20 and 240 minutes (pass), 19 and 241 (fail), and 90 (the long band); a record of 0.4 seconds, a session of no length | 7.2 |
| `int_user_55` | Exposure groups, M 35y | Running 14:02–15:02 on the even days 2–24, one exposure group a day: a preset starting at the start (day 2); one ending at the start, no own target (day 4); a custom override 20 minutes in (day 6); a preset 2 minutes in, the clock check (day 8); a pre-meal override, then a preset in effect at the start (day 10); a preset in effect at the start, then a pre-meal override (day 12): a pre-meal override and a preset or custom override run on separate tracks and never end each other, so both days are "preset at the start" with a pre-meal override in effect in the session; a pre-meal override only (day 14); a sleep record in the lookback, counted only (day 16); a preset starting in the after window (day 18); a pre-meal override that ends in the lookback, then a preset at the start (day 20: a pre-meal override counted but not in effect in the session, `has_premeal_in_session` false); a pre-meal override with no duration (Loop's "until turned off") at 13:32 on day 22, which runs to the next pre-meal override at 13:32 on day 26 and so is in effect in the sessions of days 22 and 24 (both "pre-meal override only"); day 26's pre-meal override, also with no duration and with no session that day, runs to the end of the data. The sleep record (day 16) carries no settings | 7.4, 7.5, 7.6 |
| `int_user_56` | Reference edges, F 24y | Preset "Exercise" at 13:52 for an hour over a Cycling session 14:02–14:42, with needs 15% and 35% (the reference setting's edges, in) and 14% and 36% (out), and targets 120–140 and 130–150 (the edges of the two bounds) | 7.9 |
| `int_user_57` | Loop version and the day table, M 51y | Walking 14:02–14:42 under preset "Run" from 13:52: day 2 a Loop 2.2.0 day (eligible but before Loop 3), day 4 a day with no dose (no row in the day table), day 6 an ordinary day | 7.3, data check 8.4a |
| `int_user_58` | Isolation, F 39y | 30-minute Walking sessions: day 4 the second starts 119 minutes after the first ends (not isolated, and in the first's after window); day 6 the second starts 120 minutes after the first ends (isolated, and at the very end of the first's after window, which is analyzed) | 7.3, 7.6 |
| `int_user_59` | Glucose and carbohydrate, M 42y | Day 2: starting glucose 170, ending 110, a hypoglycemic event in the after window (three readings of 50), carbohydrate entries of 40 g before the counted span (from 60 minutes before the start to the end), 30 g inside it, and 20 g after it. Day 4: no reading from 14:15 to 14:45, so the session window is not covered and there is no ending glucose | 7.6, 7.7 |
| `int_user_60` | No starting glucose, F 33y | No reading in the 30 minutes up to the start, so no starting glucose and (the staging's reading of §7.6) no ending glucose | 7.6 |

## Filter-coverage matrix

| Filter | Exercised by |
|---|---|
| Loop version ≥ 3.4 (drop) | int_user_04 |
| CBG coverage < 70% (drop) | int_user_05 |
| Guardrail violation (drop) | int_user_06 |
| Age < 6 (drop) | int_user_07 |
| Window rule: fewer than 12 of 14 days of the right kind in a period (drop) | int_user_25 |
| Automated boluses found only by the plugin's automated record id (Loop 3.2) | int_user_41 (segment), int_user_42 (none) |
| `is_valid_name_only_seg2` ≥2× each phase (drop from 8-2/8-3 primary) | int_user_09 |
| `is_valid_name_only_seg3` (drop from 8-2c primary) | int_user_09 |
| Min followup for adoption (drop from 8-7) | int_user_23 |
| JAEB linkage required (drop from 8-6) | int_user_20 |
| Activation precedes first eligible AB day (not qualifying, IR-1002) | int_user_29 |
| Multiday activation spans a non-AB day (drop from IR-3) | int_user_30 |
| Mitigation lower bound unresolvable (indeterminate, IR-1002) | int_user_31 |
| Two activations on one user-day (IR-6B filter 3) | int_user_34 (also int_user_08's pairs) |
| Window disjointness < 4 h → symmetric pair drop (IR-6B filter 4) | int_user_34 days 6/7 |
| Window disjointness at exactly 4 h → both survive (IR-6B filter 4 boundary) | int_user_34 days 13/14 |
| No CGM in the 30-min starting-glucose lookback (IR-6B filter 6) | int_user_33 |
| Indefinite activation truncated at 24 h, no post arm (IR-6B) | int_user_34 |
| P / M violation excludes activation from C2 (IR-6B) | int_user_35 |
| Median-line eligibility ≥5 users at one exposure level (IR-6B) | int_user_36–40 (+33) |
| Day of two brands: in no outcome population; window "multiple" (insulin class) | int_user_45 |
| No single-brand day in the first period: window "not confirmed" (insulin class) | int_user_46 |
| Day coverage 200 (fails) against 201 (passes) on branded days (insulin class) | int_user_48 |
| Inhaled insulin never the day's type (insulin class) | int_user_49 |
| Diagnosis group other than type 1 (selected out by the loaders) | int_user_50 |
| Workout record with no time, a unit not of time, or a duration of 0 (left out, exercise) | int_user_52 |
| Session shorter than 20 or longer than 240 minutes (exercise) | int_user_54 |
| Session within 120 minutes of the previous one (not isolated, exercise) | int_user_53, int_user_58 |
| Session on a day before Loop 3 or with no row in the day table (exercise) | int_user_57 |

## The PLN-1008 archetypes

Defined in `build_synthetic_nma_bddp.py`; each is designed so a specific analytic property of the no-meal-announcement analyses is recoverable on the analysis-ready table. All start at 2024-01-01 on the fixture's calendar, Loop version 3.2.0, every user type 1. The analysis-ready table carries their ids pseudonymised (decision D16); the runners recover them through `run_pipeline.pseudonymize_uid`.

| Archetype | Days | Composition | Expected behavior on master |
|---|---|---|---|
| `nma_user_pure_be0` | 14 | All 14 days CE=0/BE=0 | All 14 rows have `is_ce0_be0=True` |
| `nma_user_mixed` | 14 | 3 × BE=0, 3 × BE=1, 3 × BE=5, 5 × CE>0 | All four day-types present |
| `nma_user_low_coverage` | 14 | All days at 50% CGM coverage | **Excluded** by §7.1 |
| `nma_user_below_min_days` | 8 | All days eligible | **User excluded** by ≥10-day rule |
| `nma_user_pediatric` | 14 | DOB=2010-01-01; mixed day types | `is_pediatric=True` on all rows |
| `nma_user_ambiguous_strategy` | 14 | 0 AB recs, 0 TB recs per day | Days excluded from Analysis 2 only |
| `nma_user_tdd_drift` | 60 | TDD rises linearly 30 → 80 U | Rolling-30d sensitivity exercise |
| `nma_user_known_paired_diff` | 20 | 10 CE=0/BE=0 days at TIR=80%, 10 CE>0 days at TIR=70% | Table 8.1a CE=0/BE=0 vs CE>0 TIR Δ ≈ +10% |
| `nma_user_known_interaction_2` | 20 | Twin of `nma_user_known_interaction` (identical design) | With the original, the §12.2 comparator's CE>0 × temp_basal_only cell has 2 users, so Table 12.2a fits (the comparator excludes the HMA days) |
| `nma_user_known_interaction` | 20 | Designed day_type × delivery_strategy interaction | Table 8.2b interaction coef matches design |
| `nma_user_known_low_high_tdd` | 30 | 15 R<1 CE=0/BE=0 days at TIR=75%, 15 R≥1 CE=0/BE=0 days at TIR=60% | Table 8.3b Low−High Δ ≈ +15% |

All archetypes use PAF=0.4 and Loop version <3.4.0 unless explicitly
flagged otherwise (cohort-edge testing).
