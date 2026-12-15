# Pipeline map: every table, export, and output behind the submission analyses

Built 2026-11-05 from the scripts themselves, not from the project documents, and brought up to date on 2026-12-09 from the code as it stood that day. The tables each staging build reads and writes in sections 1, 2, 3, 5, and 7 were recorded by running the staging driver on a stand-in session under the reuse layer's watch (`production_runs/run_reuse.py`; no data, no Databricks). The tables of each analysis are the table names in the code its entry function reaches. The map covers the PLN-1001 analyses, the interactive-review analyses (IR-1 to IR-3, IR-6, IR-6B), the insulin class analysis (PLN-RFAI-0001), the exercise preset analyses, the PLN-1008 no-meal-announcement (NMA) chain, the variant builds, the one-click runs, the exploratory exports, the vintage snapshot, and the simulator hand-offs. Section 6 lists the duplicated logic and the orphan tables the map exposes. Section 7 shows the cohort tables.

Reading the figures: a rectangle is a Databricks table in `dev.fda_510k_rwd` unless its name carries a catalog; a rectangle with a dotted border is a table built in another figure; a rounded node is a raw input; a hexagon is an analysis script; a parallelogram is an output folder or an exported file set; a cylinder is a document. An asterisk on a table name means the table is built once per window build (no suffix, `_box070`, `_box090`); a dagger means once per durability build (no suffix, `_cov070`, `_cov090`, `_allversions`). The script that writes a table labels the edge from its main input; a dotted edge is another table the script reads. `loop_user_records` is read by nearly every staging build, and only its labelled edges are drawn; section 5 lists every input of every table. An output folder sits under `analysis/outputs/` and holds CSV tables and PNG figures; `production_runs/package_run_outputs.py` zips the folders of a run, and the zip is filed on Drive (section 4). The figures are rendered from the Mermaid source in this file by `docs/render_pipeline_map.py` (Quarto with Chrome) into `docs/figures/`.

## 1. Base tables and the PLN-1001 subtrees

![](figures/pipeline_map_1_pln1001.png)

Every staging build reads device data from `loop_user_records`, the copy of every Loop user's records out of the raw table. The analyses read the cohort tables (`transition_cohort`, `transition_activation_cohort`, `stable_cohort`, `autobolus_durability`), whose own inputs are in section 7.

```mermaid
flowchart LR
  classDef raw fill:#f4f4f4,stroke:#888,color:#222
  classDef table fill:#e8eefc,stroke:#4f59be,color:#222
  classDef analysis fill:#fff4e0,stroke:#c78a00,color:#222
  classDef output fill:#eaf7ee,stroke:#2e8b57,color:#222
  classDef doc fill:#f3e8fc,stroke:#7046cc,color:#222
  classDef unused fill:#fde8e8,stroke:#c0392b,color:#222,stroke-dasharray: 4 3
  classDef context fill:#ffffff,stroke:#4f59be,color:#222,stroke-dasharray: 2 2

  subgraph RAW["raw inputs"]
    bddp(["dev.default.bddp_sample_all_2"]):::raw
    dates(["dev.default.bddp_user_dates"]):::raw
    gender(["dev.default.user_gender"]):::raw
    jaeb(["dev.default.jaeb_upload_to_userid"]):::raw
    patients(["prod.default.patients + seagull_profiles"]):::raw
  end

  subgraph BASE["base tables"]
    t_loop_user_records["loop_user_records"]:::table
    t_jaeb_user_link["jaeb_user_link"]:::table
    t_loop_dose_classification["loop_dose_classification"]:::table
    t_loop_recommendations["loop_recommendations"]:::table
    t_loop_cbg["loop_cbg"]:::table
    t_user_diagnosis_type["user_diagnosis_type"]:::table
    t_pump_settings_in_effect["pump_settings_in_effect"]:::table
  end

  subgraph TRANS["transition subtree *"]
    t_valid_transition_segments["valid_transition_segments *"]:::table
    t_valid_transition_cbg["valid_transition_cbg *"]:::table
    t_glycemic_endpoints_transition["glycemic_endpoints_transition *"]:::table
    t_valid_transition_guardrails["valid_transition_guardrails *"]:::table
    t_valid_transition_carbs["valid_transition_carbs *"]:::table
    t_transition_cohort["transition_cohort *"]:::table
    t_overrides_by_segment["overrides_by_segment *"]:::table
    t_valid_override_cbg["valid_override_cbg *"]:::table
    t_glycemic_endpoints_override["glycemic_endpoints_override *"]:::table
    t_transition_activation_cohort["transition_activation_cohort *"]:::table
  end

  subgraph STABLE["stable-autobolus subtree"]
    t_stable_autobolus_segments["stable_autobolus_segments"]:::table
    t_stable_autobolus_cbg["stable_autobolus_cbg"]:::table
    t_glycemic_endpoints_stable_autobolus["glycemic_endpoints_stable_autobolus"]:::table
    t_valid_stable_guardrails["valid_stable_guardrails"]:::table
    t_stable_cohort["stable_cohort"]:::table
  end

  subgraph DUR["durability subtree †"]
    t_autobolus_durability["autobolus_durability †"]:::table
    t_autobolus_event_times["autobolus_event_times †"]:::table
  end

  t_loop_user_records -- "export_loop_dose_classification" --> t_loop_dose_classification
  t_loop_dose_classification -- "export_loop_recommendations" --> t_loop_recommendations
  t_loop_recommendations -.-> t_loop_cbg
  t_loop_user_records -- "export_cbg_from_loop" --> t_loop_cbg
  jaeb -.-> t_user_diagnosis_type
  t_loop_dose_classification -.-> t_user_diagnosis_type
  patients -- "export_user_diagnosis_type" --> t_user_diagnosis_type
  t_loop_recommendations -.-> t_pump_settings_in_effect
  t_loop_user_records -- "export_pump_settings_in_effect" --> t_pump_settings_in_effect
  dates -.-> t_valid_transition_segments
  gender -.-> t_valid_transition_segments
  t_loop_recommendations -- "export_valid_transition_segments" --> t_valid_transition_segments
  t_loop_cbg -.-> t_valid_transition_cbg
  t_valid_transition_segments -- "export_cbg_from_transitions" --> t_valid_transition_cbg
  t_valid_transition_segments -- "export_segments_within_guardrails --mode transition" --> t_valid_transition_guardrails
  t_valid_transition_segments -- "export_carbohydrates_from_transitions" --> t_valid_transition_carbs
  t_glycemic_endpoints_transition -.-> t_transition_cohort
  t_loop_cbg -.-> t_transition_cohort
  t_pump_settings_in_effect -.-> t_transition_cohort
  t_user_diagnosis_type -.-> t_transition_cohort
  t_valid_transition_carbs -.-> t_transition_cohort
  t_valid_transition_guardrails -.-> t_transition_cohort
  t_valid_transition_segments -- "export_transition_cohort" --> t_transition_cohort
  t_loop_cbg -.-> t_overrides_by_segment
  t_transition_cohort -.-> t_overrides_by_segment
  t_valid_transition_segments -- "export_overrides_from_transitions" --> t_overrides_by_segment
  t_loop_cbg -.-> t_valid_override_cbg
  t_overrides_by_segment -- "export_cbg_from_overrides" --> t_valid_override_cbg
  t_overrides_by_segment -- "export_transition_activation_cohort" --> t_transition_activation_cohort
  t_transition_cohort -.-> t_transition_activation_cohort
  dates -.-> t_stable_autobolus_segments
  gender -.-> t_stable_autobolus_segments
  t_loop_cbg -.-> t_stable_autobolus_segments
  t_loop_recommendations -- "export_stable_autobolus_segments" --> t_stable_autobolus_segments
  t_pump_settings_in_effect -.-> t_stable_autobolus_segments
  t_loop_cbg -.-> t_stable_autobolus_cbg
  t_stable_autobolus_segments -- "export_cbg_from_stable" --> t_stable_autobolus_cbg
  t_stable_autobolus_segments -- "export_segments_within_guardrails --mode stable" --> t_valid_stable_guardrails
  dates -.-> t_autobolus_durability
  gender -.-> t_autobolus_durability
  t_jaeb_user_link -.-> t_autobolus_durability
  t_loop_recommendations -- "export_autobolus_durability" --> t_autobolus_durability
  t_pump_settings_in_effect -.-> t_autobolus_durability
  t_user_diagnosis_type -.-> t_autobolus_durability
  t_autobolus_durability -- "export_autobolus_event_times" --> t_autobolus_event_times
  t_loop_recommendations -.-> t_autobolus_event_times
  t_glycemic_endpoints_stable_autobolus -.-> t_stable_cohort
  t_jaeb_user_link -.-> t_stable_cohort
  t_pump_settings_in_effect -.-> t_stable_cohort
  t_stable_autobolus_segments -- "export_stable_cohort" --> t_stable_cohort
  t_user_diagnosis_type -.-> t_stable_cohort
  t_valid_stable_guardrails -.-> t_stable_cohort
  bddp -- "export_loop_user_records" --> t_loop_user_records
  bddp -.-> t_jaeb_user_link
  jaeb -- "export_loop_user_records" --> t_jaeb_user_link
  t_valid_transition_cbg -- "compute_glycemic_endpoints --mode transition" --> t_glycemic_endpoints_transition
  t_valid_override_cbg -- "compute_glycemic_endpoints --mode override" --> t_glycemic_endpoints_override
  t_stable_autobolus_cbg -- "compute_glycemic_endpoints --mode stable" --> t_glycemic_endpoints_stable_autobolus

  subgraph AN["PLN-1001 analyses"]
    a63{{"analysis_6-3a cohort flow"}}:::analysis
    a81{{"analysis_8-1 outcomes temp basal vs autobolus"}}:::analysis
    a82{{"analysis_8-2 outcomes during presets"}}:::analysis
    a83{{"analysis_8-3 preset parameter changes"}}:::analysis
    a84{{"analysis_8-4 preset activation duration"}}:::analysis
    a85{{"analysis_8-5 demographic subgroups"}}:::analysis
    a86{{"analysis_8-6 socioeconomic subgroups"}}:::analysis
    a87{{"analysis_8-7 adoption durability"}}:::analysis
    a88{{"analysis_8-8 carbohydrate consistency"}}:::analysis
    ir1{{"analysis_ir-1 preset characterization"}}:::analysis
  end

  t_autobolus_durability --> a63
  bddp --> a63
  t_glycemic_endpoints_transition --> a63
  t_loop_recommendations --> a63
  t_stable_cohort --> a63
  t_transition_activation_cohort --> a63
  t_transition_cohort --> a63
  t_user_diagnosis_type --> a63
  t_glycemic_endpoints_transition --> a81
  t_transition_cohort --> a81
  t_glycemic_endpoints_override --> a82
  t_overrides_by_segment --> a82
  t_transition_activation_cohort --> a82
  t_valid_override_cbg --> a82
  t_overrides_by_segment --> a83
  t_transition_activation_cohort --> a83
  t_overrides_by_segment --> a84
  t_transition_activation_cohort --> a84
  t_transition_cohort --> a84
  t_glycemic_endpoints_transition --> a85
  t_transition_cohort --> a85
  t_glycemic_endpoints_stable_autobolus --> a86
  t_stable_cohort --> a86
  t_user_diagnosis_type --> a86
  t_autobolus_durability --> a87
  t_autobolus_event_times --> a87
  t_glycemic_endpoints_transition --> a88
  t_transition_cohort --> a88
  t_valid_transition_carbs --> a88
  t_glycemic_endpoints_transition --> ir1
  t_overrides_by_segment --> ir1
  t_transition_activation_cohort --> ir1
  t_transition_cohort --> ir1

  subgraph OUT["output folders"]
    o63[/"cohort_6_3 *"/]:::output
    o81[/"analysis_8_1 * (and _daily_coverage)"/]:::output
    o82[/"analysis_8_2 *"/]:::output
    o83[/"analysis_8_3 *"/]:::output
    o84[/"analysis_8_4 *"/]:::output
    o85[/"analysis_8_5 *"/]:::output
    o86[/"analysis_8_6 → JAEB partner CSV"/]:::output
    o87[/"analysis_8_7 † (and _allversions) → JAEB partner CSV"/]:::output
    o88[/"analysis_8_8 *"/]:::output
    oir1[/"analysis_ir_1 *"/]:::output
  end

  a63 --> o63
  a81 --> o81
  a82 --> o82
  a83 --> o83
  a84 --> o84
  a85 --> o85
  a86 --> o86
  a87 --> o87
  a88 --> o88
  ir1 --> oir1

  rpt[("RPT-1001 and the compiled report: documents built by reports/build_report.py from a filed run (sources on Drive rebuild/reports/sources/)")]:::doc
  o63 --> rpt
  o81 --> rpt
  o82 --> rpt
  o83 --> rpt
  o84 --> rpt
  o85 --> rpt
  o87 --> rpt
  o88 --> rpt
```

## 2. The interactive-review chains, the insulin class analysis, and the exercise preset analyses

![](figures/pipeline_map_2_interactive_review.png)

```mermaid
flowchart LR
  classDef raw fill:#f4f4f4,stroke:#888,color:#222
  classDef table fill:#e8eefc,stroke:#4f59be,color:#222
  classDef analysis fill:#fff4e0,stroke:#c78a00,color:#222
  classDef output fill:#eaf7ee,stroke:#2e8b57,color:#222
  classDef doc fill:#f3e8fc,stroke:#7046cc,color:#222
  classDef unused fill:#fde8e8,stroke:#c0392b,color:#222,stroke-dasharray: 4 3
  classDef context fill:#ffffff,stroke:#4f59be,color:#222,stroke-dasharray: 2 2

  subgraph RAW["raw input"]
    dates(["dev.default.bddp_user_dates"]):::raw
  end

  subgraph CTX7["tables of figure 1"]
    t_loop_user_records["loop_user_records"]:::context
    t_loop_recommendations["loop_recommendations"]:::context
    t_loop_cbg["loop_cbg"]:::context
    t_user_diagnosis_type["user_diagnosis_type"]:::context
    t_pump_settings_in_effect["pump_settings_in_effect"]:::context
    t_valid_transition_segments["valid_transition_segments *"]:::context
    t_glycemic_endpoints_transition["glycemic_endpoints_transition *"]:::context
    t_overrides_by_segment["overrides_by_segment *"]:::context
    t_transition_cohort["transition_cohort *"]:::context
    t_transition_activation_cohort["transition_activation_cohort *"]:::context
  end

  subgraph IR1002["autobolus-day chain"]
    t_overrides_all["overrides_all"]:::table
    t_correction_range_history["correction_range_history"]:::table
    t_ab_day_cohort["ab_day_cohort"]:::table
    t_override_guardrail_flags["override_guardrail_flags"]:::table
    t_user_guardrail_groups["user_guardrail_groups"]:::table
    t_ab_day_cbg["ab_day_cbg"]:::table
    t_glycemic_endpoints_ab_days["glycemic_endpoints_ab_days"]:::table
  end

  subgraph IR6["preset staging"]
    t_extreme_preset_cohort["extreme_preset_cohort"]:::table
    t_extreme_preset_activations["extreme_preset_activations"]:::table
    t_dose_response_candidates["dose_response_candidates"]:::table
    t_dose_response_episodes["dose_response_episodes"]:::table
  end

  t_loop_recommendations -.-> t_overrides_all
  t_loop_user_records -- "export_overrides_all" --> t_overrides_all
  t_loop_user_records -- "export_correction_range_history" --> t_correction_range_history
  dates -.-> t_ab_day_cohort
  t_loop_cbg -.-> t_ab_day_cohort
  t_loop_recommendations -- "export_ab_day_cohort" --> t_ab_day_cohort
  t_pump_settings_in_effect -.-> t_ab_day_cohort
  t_user_diagnosis_type -.-> t_ab_day_cohort
  t_ab_day_cohort -.-> t_override_guardrail_flags
  t_correction_range_history -.-> t_override_guardrail_flags
  t_overrides_all -- "export_override_guardrail_flags" --> t_override_guardrail_flags
  t_ab_day_cohort -.-> t_user_guardrail_groups
  t_correction_range_history -.-> t_user_guardrail_groups
  t_overrides_all -- "export_override_guardrail_flags" --> t_user_guardrail_groups
  t_ab_day_cohort -- "export_cbg_from_ab_days" --> t_ab_day_cbg
  t_loop_cbg -.-> t_ab_day_cbg
  t_glycemic_endpoints_transition -.-> t_extreme_preset_activations
  t_overrides_by_segment -- "export_extreme_preset_cohort" --> t_extreme_preset_activations
  t_transition_activation_cohort -.-> t_extreme_preset_activations
  t_valid_transition_segments -.-> t_extreme_preset_activations
  t_glycemic_endpoints_transition -.-> t_extreme_preset_cohort
  t_overrides_by_segment -- "export_extreme_preset_cohort" --> t_extreme_preset_cohort
  t_transition_activation_cohort -.-> t_extreme_preset_cohort
  t_valid_transition_segments -.-> t_extreme_preset_cohort
  t_loop_cbg -.-> t_dose_response_candidates
  t_override_guardrail_flags -.-> t_dose_response_candidates
  t_overrides_all -- "export_dose_response_episodes" --> t_dose_response_candidates
  t_transition_cohort -.-> t_dose_response_candidates
  t_user_diagnosis_type -.-> t_dose_response_candidates
  t_valid_transition_segments -.-> t_dose_response_candidates
  t_ab_day_cbg -- "compute_glycemic_endpoints --mode ab_days" --> t_glycemic_endpoints_ab_days
  t_loop_cbg -.-> t_dose_response_episodes
  t_override_guardrail_flags -.-> t_dose_response_episodes
  t_overrides_all -- "export_dose_response_episodes" --> t_dose_response_episodes
  t_transition_cohort -.-> t_dose_response_episodes
  t_user_diagnosis_type -.-> t_dose_response_episodes
  t_valid_transition_segments -.-> t_dose_response_episodes

  subgraph IRAN["interactive-review analyses"]
    ir2{{"analysis_ir-2 outcomes by guardrail group"}}:::analysis
    ir3{{"analysis_ir-3 preset characterization on autobolus days"}}:::analysis
    ir6{{"analysis_ir-6 extreme-preset outcomes"}}:::analysis
    ir6b{{"analysis_ir-6b preset dose response"}}:::analysis
  end

  t_ab_day_cohort --> ir2
  t_glycemic_endpoints_ab_days --> ir2
  t_override_guardrail_flags --> ir2
  t_user_guardrail_groups --> ir2
  t_ab_day_cohort --> ir3
  t_override_guardrail_flags --> ir3
  t_extreme_preset_activations --> ir6
  t_extreme_preset_cohort --> ir6
  t_loop_cbg --> ir6
  t_ab_day_cohort --> ir6b
  t_dose_response_candidates --> ir6b
  t_dose_response_episodes --> ir6b
  t_override_guardrail_flags --> ir6b
  t_overrides_by_segment --> ir6b

  oir2[/"analysis_ir_2"/]:::output
  oir3[/"analysis_ir_3"/]:::output
  oir6[/"analysis_ir_6"/]:::output
  oir6b[/"analysis_ir_6b"/]:::output
  ir2 --> oir2
  ir3 --> oir3
  ir6 --> oir6
  ir6b --> oir6b

  rpt[("the compiled report: documents built by reports/build_report.py from a filed run (sources on Drive rebuild/reports/sources/)")]:::doc
  oir2 --> rpt
  dir[("the interactive-review response documents (IR-1002, IR-6, IR-6B), issued before the report build and not built by it")]:::doc
  oir3 --> dir
  oir6 --> dir
  oir6b --> dir
```

The insulin class analysis and the exercise preset analyses have run on Databricks since 2026-12-08.

![](figures/pipeline_map_2b_insulin_and_exercise.png)

```mermaid
flowchart LR
  classDef raw fill:#f4f4f4,stroke:#888,color:#222
  classDef table fill:#e8eefc,stroke:#4f59be,color:#222
  classDef analysis fill:#fff4e0,stroke:#c78a00,color:#222
  classDef output fill:#eaf7ee,stroke:#2e8b57,color:#222
  classDef doc fill:#f3e8fc,stroke:#7046cc,color:#222
  classDef unused fill:#fde8e8,stroke:#c0392b,color:#222,stroke-dasharray: 4 3
  classDef context fill:#ffffff,stroke:#4f59be,color:#222,stroke-dasharray: 2 2

  subgraph RAW["raw input"]
    dates(["dev.default.bddp_user_dates"]):::raw
  end

  subgraph CTX7["tables of figure 1"]
    t_loop_user_records["loop_user_records"]:::context
    t_loop_dose_classification["loop_dose_classification"]:::context
    t_loop_recommendations["loop_recommendations"]:::context
    t_loop_cbg["loop_cbg"]:::context
    t_transition_cohort["transition_cohort *"]:::context
    t_glycemic_endpoints_transition["glycemic_endpoints_transition *"]:::context
  end

  subgraph CTX16["tables of figure 2"]
    t_ab_day_cohort["ab_day_cohort"]:::context
    t_glycemic_endpoints_ab_days["glycemic_endpoints_ab_days"]:::context
  end

  subgraph INS["insulin class staging"]
    t_insulin_type_by_day["insulin_type_by_day"]:::table
    t_dosing_day_insulin_cohort["dosing_day_insulin_cohort"]:::table
    t_dosing_day_insulin_cbg["dosing_day_insulin_cbg"]:::table
    t_glycemic_endpoints_dosing_days_insulin["glycemic_endpoints_dosing_days_insulin"]:::table
    t_transition_insulin_cohort["transition_insulin_cohort"]:::table
  end

  subgraph EX["exercise preset staging"]
    t_exercise_overrides["exercise_overrides"]:::table
    t_exercise_sessions["exercise_sessions"]:::table
    t_exercise_override_recording["exercise_override_recording"]:::table
    t_exercise_record_counts["exercise_record_counts"]:::table
    t_glycemic_endpoints_exercise_sessions["glycemic_endpoints_exercise_sessions"]:::table
    t_exercise_glucose_trace["exercise_glucose_trace"]:::table
  end

  t_loop_dose_classification -- "export_insulin_type_by_day" --> t_insulin_type_by_day
  dates -.-> t_dosing_day_insulin_cohort
  t_ab_day_cohort -.-> t_dosing_day_insulin_cohort
  t_insulin_type_by_day -- "export_dosing_day_insulin_cohort" --> t_dosing_day_insulin_cohort
  t_loop_recommendations -.-> t_dosing_day_insulin_cohort
  t_dosing_day_insulin_cohort -- "export_cbg_from_dosing_days" --> t_dosing_day_insulin_cbg
  t_loop_cbg -.-> t_dosing_day_insulin_cbg
  t_loop_recommendations -.-> t_exercise_overrides
  t_loop_user_records -- "export_exercise_overrides" --> t_exercise_overrides
  t_dosing_day_insulin_cohort -.-> t_exercise_override_recording
  t_exercise_overrides -- "export_exercise_sessions" --> t_exercise_override_recording
  t_loop_cbg -.-> t_exercise_override_recording
  t_loop_recommendations -.-> t_exercise_override_recording
  t_dosing_day_insulin_cohort -.-> t_exercise_record_counts
  t_exercise_overrides -- "export_exercise_sessions" --> t_exercise_record_counts
  t_loop_cbg -.-> t_exercise_record_counts
  t_loop_recommendations -.-> t_exercise_record_counts
  t_dosing_day_insulin_cohort -.-> t_exercise_sessions
  t_exercise_overrides -- "export_exercise_sessions" --> t_exercise_sessions
  t_loop_cbg -.-> t_exercise_sessions
  t_loop_recommendations -.-> t_exercise_sessions
  t_dosing_day_insulin_cbg -- "compute_glycemic_endpoints --mode dosing_days_insulin" --> t_glycemic_endpoints_dosing_days_insulin
  t_transition_cohort -- "export_transition_insulin_cohort" --> t_transition_insulin_cohort
  t_insulin_type_by_day -.-> t_transition_insulin_cohort
  t_exercise_sessions -- "export_exercise_endpoints" --> t_glycemic_endpoints_exercise_sessions
  t_loop_cbg -.-> t_glycemic_endpoints_exercise_sessions
  t_exercise_sessions -- "export_exercise_endpoints" --> t_exercise_glucose_trace
  t_loop_cbg -.-> t_exercise_glucose_trace

  subgraph INSAN["insulin class analysis"]
    rfai{{"analysis_rfai_insulin_class_outcomes"}}:::analysis
  end

  t_ab_day_cohort --> rfai
  t_dosing_day_insulin_cohort --> rfai
  t_glycemic_endpoints_ab_days --> rfai
  t_glycemic_endpoints_dosing_days_insulin --> rfai
  t_glycemic_endpoints_transition --> rfai
  t_transition_cohort --> rfai
  t_transition_insulin_cohort --> rfai

  subgraph EXAN["exercise preset analyses"]
    ex1{{"analysis_exercise_8-1 preset use"}}:::analysis
    ex2{{"analysis_exercise_8-2 outcomes with and without presets"}}:::analysis
    ex3{{"analysis_exercise_8-3 reference setting"}}:::analysis
  end

  t_exercise_override_recording --> ex1
  t_exercise_record_counts --> ex1
  t_exercise_sessions --> ex1
  t_exercise_glucose_trace --> ex2
  t_exercise_sessions --> ex2
  t_glycemic_endpoints_exercise_sessions --> ex2
  t_exercise_sessions --> ex3
  t_glycemic_endpoints_exercise_sessions --> ex3

  o81[/"analysis_8_1: its Table 8.1a, which the insulin analysis must reproduce (hard check)"/]:::output
  o81 --> rfai
  orfai[/"analysis_rfai_insulin_class_outcomes"/]:::output
  rfai --> orfai
  oex[/"exercise/analysis_8_1, analysis_8_2, analysis_8_3"/]:::output
  ex1 --> oex
  ex2 --> oex
  ex3 --> oex

  rpt[("the compiled report, section Outcomes by Confirmed Insulin Class: documents built by reports/build_report.py from a filed run (sources on Drive rebuild/reports/sources/)")]:::doc
  orfai --> rpt
  dex[("the exercise presets methods-and-results document (Drive rebuild/reports/compiled/exercise_held_out/), kept out of the compiled report")]:::doc
  oex --> dex
```

## 3. The NMA (PLN-1008) chain

![](figures/pipeline_map_3_nma.png)

Since the merge of 2026-11-06 the meal announcement analyses run on Databricks with the others and read the analysis-ready table. Its compressed CSV snapshots remain for a local run. The staging chain is built three times: on the midnight day, and on a day that starts 3 and 6 hours later (`_dayshift3h`, `_dayshift6h`; section 4), which the day boundary sensitivity reads. Each analysis runs for four age groups (all ages, pediatric, adult, age unknown).

```mermaid
flowchart LR
  classDef raw fill:#f4f4f4,stroke:#888,color:#222
  classDef table fill:#e8eefc,stroke:#4f59be,color:#222
  classDef analysis fill:#fff4e0,stroke:#c78a00,color:#222
  classDef output fill:#eaf7ee,stroke:#2e8b57,color:#222
  classDef doc fill:#f3e8fc,stroke:#7046cc,color:#222
  classDef unused fill:#fde8e8,stroke:#c0392b,color:#222,stroke-dasharray: 4 3
  classDef context fill:#ffffff,stroke:#4f59be,color:#222,stroke-dasharray: 2 2

  subgraph RAW["raw inputs"]
    dates(["dev.default.bddp_user_dates"]):::raw
    gender(["dev.default.user_gender"]):::raw
  end

  subgraph CTX8["tables of figure 1"]
    t_loop_user_records["loop_user_records"]:::context
    t_loop_dose_classification["loop_dose_classification"]:::context
    t_loop_recommendations["loop_recommendations"]:::context
    t_loop_cbg["loop_cbg"]:::context
    t_user_diagnosis_type["user_diagnosis_type"]:::context
  end

  subgraph CTX16["table of figure 2"]
    t_ab_day_cohort["ab_day_cohort"]:::context
  end

  subgraph NMAST["meal announcement staging"]
    t_nma_user_day_age["nma_user_day_age"]:::table
    t_nma_user_day_carbs["nma_user_day_carbs"]:::table
    t_nma_user_day_bolus_classification["nma_user_day_bolus_classification"]:::table
    t_nma_user_day_bolus_counts["nma_user_day_bolus_counts"]:::table
    t_nma_user_day_glycemic_endpoints["nma_user_day_glycemic_endpoints"]:::table
    t_nma_user_day_tdd["nma_user_day_tdd"]:::table
    t_nma_user_day_classification["nma_user_day_classification"]:::table
    t_nma_user_day_analysis_ready["nma_user_day_analysis_ready (pseudonymized _userId)"]:::table
  end

  t_loop_dose_classification -- "export_nma_user_day_bolus_classification" --> t_nma_user_day_bolus_classification
  t_loop_recommendations -.-> t_nma_user_day_bolus_classification
  t_nma_user_day_bolus_classification -- "export_nma_user_day_bolus_counts" --> t_nma_user_day_bolus_counts
  t_loop_recommendations -.-> t_nma_user_day_carbs
  t_loop_user_records -- "export_nma_user_day_carbs" --> t_nma_user_day_carbs
  t_loop_user_records -- "export_nma_user_day_tdd" --> t_nma_user_day_tdd
  dates -.-> t_nma_user_day_age
  t_loop_recommendations -- "export_nma_user_day_age" --> t_nma_user_day_age
  t_ab_day_cohort -.-> t_nma_user_day_classification
  t_loop_recommendations -.-> t_nma_user_day_classification
  t_nma_user_day_bolus_counts -.-> t_nma_user_day_classification
  t_nma_user_day_carbs -- "export_nma_user_day_classification" --> t_nma_user_day_classification
  gender -.-> t_nma_user_day_analysis_ready
  t_loop_recommendations -.-> t_nma_user_day_analysis_ready
  t_nma_user_day_age -.-> t_nma_user_day_analysis_ready
  t_nma_user_day_bolus_classification -.-> t_nma_user_day_analysis_ready
  t_nma_user_day_classification -- "export_nma_user_day_analysis_ready" --> t_nma_user_day_analysis_ready
  t_nma_user_day_glycemic_endpoints -.-> t_nma_user_day_analysis_ready
  t_nma_user_day_tdd -.-> t_nma_user_day_analysis_ready
  t_user_diagnosis_type -.-> t_nma_user_day_analysis_ready
  t_loop_cbg -- "compute_nma_user_day_glycemic_endpoints" --> t_nma_user_day_glycemic_endpoints
  t_loop_recommendations -.-> t_nma_user_day_glycemic_endpoints

  csv[/"outputs/nma/nma_user_day_analysis_ready*.csv.gz (snapshots for a local run, pseudonymized)"/]:::output
  t_nma_user_day_analysis_ready --> csv

  subgraph NMAAN["PLN-1008 analyses"]
    n71{{"analysis_nma_7-1 cohort flow"}}:::analysis
    n81{{"analysis_nma_8-1 outcomes vs carb entry"}}:::analysis
    n82{{"analysis_nma_8-2 by dosing strategy"}}:::analysis
    n83{{"analysis_nma_8-3 TDD stratified"}}:::analysis
    n84{{"analysis_nma_8-4 strategy × stratum"}}:::analysis
    nsupp{{"analysis_nma_8-supp finding explanation"}}:::analysis
    n116{{"analysis_nma_11-6 day boundary sensitivity"}}:::analysis
  end

  t_loop_recommendations --> n71
  t_nma_user_day_analysis_ready --> n71
  t_nma_user_day_analysis_ready --> n81
  t_nma_user_day_analysis_ready --> n82
  t_nma_user_day_analysis_ready --> n83
  t_nma_user_day_analysis_ready --> n84
  t_nma_user_day_analysis_ready --> nsupp
  t_nma_user_day_analysis_ready --> n116

  onma[/"analysis/outputs/nma/analysis_7_1, analysis_8_1 to analysis_8_4, analysis_8_supp, analysis_11_6, one folder per age group"/]:::output
  n71 --> onma
  n81 --> onma
  n82 --> onma
  n83 --> onma
  n84 --> onma
  nsupp --> onma
  n116 --> onma
  rpt1008[("RPT-1008 and the compiled report: documents built by reports/build_report.py from a filed run (sources on Drive rebuild/reports/sources/)")]:::doc
  onma --> rpt1008
```

## 4. Exports, variants, the one-click runs, the snapshot, and the simulator hand-offs

![](figures/pipeline_map_4_exports.png)

Brought up to date on 2026-12-09 for the variant builds and the one-click runs. The exploratory, snapshot, and simulator parts are as written on 2026-11-06 and were not checked again.

The groups of the figure: the variant builds run the same scripts and write suffixed tables; the one-click runs are the drivers in `production_runs/`; the vintage snapshot was taken by `production_runs/snapshot_vintage.py` on 2026-10-29; the exploratory SQL files run through `export_sql_results_to_csv`, which writes `result_<label>.csv` files and a manifest; the exploratory scripts run from the Run button; the documents are bound to the exports; the simulator hand-offs are per-person files under aliases, on Drive only.

```mermaid
flowchart LR
  classDef raw fill:#f4f4f4,stroke:#888,color:#222
  classDef table fill:#e8eefc,stroke:#4f59be,color:#222
  classDef analysis fill:#fff4e0,stroke:#c78a00,color:#222
  classDef output fill:#eaf7ee,stroke:#2e8b57,color:#222
  classDef doc fill:#f3e8fc,stroke:#7046cc,color:#222
  classDef scratch fill:#ffffff,stroke:#888,color:#222,stroke-dasharray: 4 3

  prod["every production table above"]:::table
  rawin(["raw inputs"]):::raw

  subgraph SNAP["vintage snapshot"]
    vint["&lt;name&gt;_vintage_2026_10_29, one copy beside each source (raw inputs not copied)"]:::table
    vman[/"Drive rebuild/data/snapshot_vintage_2026_10_29/ manifest + Delta history"/]:::output
  end
  prod --> vint
  vint --> vman

  subgraph VAR["variant builds"]
    box["_box070, _box090: the transition subtree with its cohort tables at 10 and 13 of 14 days"]:::table
    cov["_cov070, _cov090, _allversions: durability and event times at 0.70 and 0.90 coverage, and with no version gate"]:::table
    shift["_dayshift3h, _dayshift6h: the day table, the pump settings, the autobolus-day cohort, and the meal announcement chain on a day that starts 3 and 6 hours after midnight"]:::table
    issued["transition_cohort_issued *: the transition cohort on the 2026-10-29 vintage copies"]:::table
    rkw["_rate_key_withheld: day table, transition subtree, analysis 8-1 (run_rate_key_withheld)"]:::table
  end
  prod --> box
  prod --> cov
  prod --> shift
  vint --> issued
  prod --> rkw

  subgraph RUN["one-click runs"]
    drivers{{"run_everything (test catalog, tests, staging, analyses, output checks, package); run_insulin, run_exercise, run_insulin_and_exercise for those analyses alone"}}:::analysis
    reuse["run_reuse_record: one row per build that ran, with what it read and wrote (run_reuse.py keeps a build whose code and inputs are unchanged)"]:::table
    zip[/"outputs/run_package/analysis_results_&lt;time&gt;.zip: results/, run_records/ (manifest, run times, run log, warnings)"/]:::output
    reruns[/"Drive rebuild/data/reruns/analysis_results_&lt;time&gt;/ (a filed run)"/]:::output
    reports[("RPT-1001, RPT-1008, the Test Methods, the compiled report (reports/build_report.py; sources on Drive rebuild/reports/sources/)")]:::doc
  end
  prod --> drivers
  drivers --> reuse
  drivers --> zip
  zip --> reruns
  reruns --> reports

  subgraph EXP["exploratory SQL"]
    e1{{"dose_marker_census, dose_rule_estimate, transition_cohort_version_gate_check, classification_walkthrough"}}:::analysis
    e2{{"bddp_extract_columns, gate_b_check (over gate_b_* tables from gate_b_build), day_rule_cross_check"}}:::analysis
    e3{{"transition_* probes and exports (validity work), dosing_decision_recommended_bolus_probe"}}:::analysis
    e4{{"rfai_* (by_age, temp_basal_day_capture, coverage, dedup_delta, class_outcomes_counts)"}}:::analysis
    e5{{"ir-6 counts and summary, ir-6b episode counts, preset_counts, cohort_* and guardrail_group_counts"}}:::analysis
    gb["gate_b_* (scratch build)"]:::scratch
    tmp["rfai_tmp_*, ir6b_tmp_*, cwt_*, dre_*, dmc_* (scratch, dropped at the end of a run)"]:::scratch
  end
  prod --> e1
  rawin --> e1
  prod --> e2
  gb --> e2
  prod --> e3
  rawin --> e3
  prod --> e4
  rawin --> e4
  prod --> e5
  e4 -.-> tmp
  e5 -.-> tmp
  e1 -.-> tmp

  subgraph EXPY["exploratory scripts"]
    s1{{"transition_cohort_rate_key_sensitivity (dose table, segments, vintage copies)"}}:::analysis
    s2{{"day_pattern_classifier (dose table, day table)"}}:::analysis
  end
  prod --> s1
  vint --> s1
  prod --> s2

  drive[/"Drive 510k/claude/&lt;project&gt;/data/&lt;stem&gt;/ (runs of record; superseded/ and reruns/)"/]:::output
  e1 --> drive
  e2 --> drive
  e3 --> drive
  e4 --> drive
  e5 --> drive
  s1 --> drive
  s2 --> drive

  subgraph DOCS["documents"]
    dS1[("Supplement S1, PLN-RFAI-0001, the RFAI tables (code-bound Quarto)")]:::doc
    dFN[("Transition-cohort validity findings note (code-bound Quarto)")]:::doc
    dMD[("Classifying Loop dosing, drafts 1 to 3 (code-bound Quarto)")]:::doc
  end
  drive --> dS1
  drive --> dFN
  drive --> dMD

  subgraph SIM["simulator hand-offs"]
    sim{{"simulation/export: scenario JSON for the data-science simulator"}}:::analysis
    le{{"loopeval_export: LoopEval ETL on Databricks, per-person inputs"}}:::analysis
    osim[/"Drive loopeval_export/exports/, simulator scenario files"/]:::output
  end
  prod --> sim
  rawin --> sim
  prod --> le
  rawin --> le
  sim --> osim
  le --> osim
```

## 5. Table inventory

One row per table the production run writes in its base build, generated on 2026-12-09 from the recorded lineage. "Read by" lists the staging scripts and the analyses of the production run that read it. The variant builds (section 4) write the same tables under a suffix. The exploratory SQL files are not listed per table; section 4 names them.

| Table | Written by | Inputs | Read by |
|---|---|---|---|
| `loop_user_records` | `export_loop_user_records` | `bddp_sample_all_2` | `export_carbohydrates_from_transitions`, `export_cbg_from_loop`, `export_correction_range_history`, `export_exercise_overrides`, `export_exercise_sessions`, `export_loop_dose_classification`, `export_loop_recommendations`, `export_nma_user_day_carbs`, `export_nma_user_day_tdd`, `export_override_guardrail_flags`, `export_overrides_all`, `export_overrides_from_transitions`, `export_pump_settings_in_effect`, `export_segments_within_guardrails`, `export_user_diagnosis_type` |
| `jaeb_user_link` | `export_loop_user_records` | `bddp_sample_all_2`, `jaeb_upload_to_userid` | `export_autobolus_durability`, `export_stable_cohort` |
| `loop_dose_classification` | `export_loop_dose_classification` | `loop_user_records` | `export_insulin_type_by_day`, `export_loop_recommendations`, `export_nma_user_day_bolus_classification`, `export_user_diagnosis_type` |
| `loop_recommendations` | `export_loop_recommendations` | `loop_dose_classification`, `loop_user_records` | `compute_nma_user_day_glycemic_endpoints`, `export_ab_day_cohort`, `export_autobolus_durability`, `export_autobolus_event_times`, `export_cbg_from_loop`, `export_dosing_day_insulin_cohort`, `export_exercise_overrides`, `export_exercise_sessions`, `export_nma_user_day_age`, `export_nma_user_day_analysis_ready`, `export_nma_user_day_bolus_classification`, `export_nma_user_day_carbs`, `export_nma_user_day_classification`, `export_overrides_all`, `export_pump_settings_in_effect`, `export_stable_autobolus_segments`, `export_valid_transition_segments`, 6-3a, nma_7-1 |
| `loop_cbg` | `export_cbg_from_loop` | `loop_recommendations`, `loop_user_records` | `compute_nma_user_day_glycemic_endpoints`, `export_ab_day_cohort`, `export_cbg_from_ab_days`, `export_cbg_from_dosing_days`, `export_cbg_from_overrides`, `export_cbg_from_stable`, `export_cbg_from_transitions`, `export_dose_response_episodes`, `export_exercise_endpoints`, `export_exercise_sessions`, `export_overrides_from_transitions`, `export_stable_autobolus_segments`, `export_transition_cohort`, ir-6 |
| `user_diagnosis_type` | `export_user_diagnosis_type` | `jaeb_upload_to_userid`, `loop_dose_classification`, `loop_user_records`, `patients`, `seagull_profiles` | `export_ab_day_cohort`, `export_autobolus_durability`, `export_dose_response_episodes`, `export_nma_user_day_analysis_ready`, `export_stable_cohort`, `export_transition_cohort`, 6-3a, 8-6 |
| `pump_settings_in_effect` | `export_pump_settings_in_effect` | `loop_recommendations`, `loop_user_records` | `export_ab_day_cohort`, `export_autobolus_durability`, `export_stable_autobolus_segments`, `export_stable_cohort`, `export_transition_cohort` |
| `valid_transition_segments` * | `export_valid_transition_segments` | `bddp_user_dates`, `user_gender`, `loop_recommendations` | `export_carbohydrates_from_transitions`, `export_cbg_from_transitions`, `export_dose_response_episodes`, `export_extreme_preset_cohort`, `export_overrides_from_transitions`, `export_segments_within_guardrails`, `export_transition_cohort` |
| `valid_transition_cbg` * | `export_cbg_from_transitions` | `loop_cbg`, `valid_transition_segments` | `compute_glycemic_endpoints` |
| `glycemic_endpoints_transition` * | `compute_glycemic_endpoints --mode transition` | `valid_transition_cbg` | `export_extreme_preset_cohort`, `export_transition_cohort`, 6-3a, 8-1, 8-5, 8-8, ir-1, rfai_insulin_class_outcomes |
| `valid_transition_guardrails` * | `export_segments_within_guardrails --mode transition` | `loop_user_records`, `valid_transition_segments` | `export_transition_cohort` |
| `valid_transition_carbs` * | `export_carbohydrates_from_transitions` | `loop_user_records`, `valid_transition_segments` | `export_transition_cohort`, 8-8 |
| `transition_cohort` * | `export_transition_cohort` | `glycemic_endpoints_transition`, `loop_cbg`, `pump_settings_in_effect`, `user_diagnosis_type`, `valid_transition_carbs`, `valid_transition_guardrails`, `valid_transition_segments` | `export_dose_response_episodes`, `export_overrides_from_transitions`, `export_transition_activation_cohort`, `export_transition_insulin_cohort`, 6-3a, 8-1, 8-4, 8-5, 8-8, ir-1, rfai_insulin_class_outcomes |
| `overrides_by_segment` * | `export_overrides_from_transitions` | `loop_cbg`, `loop_user_records`, `transition_cohort`, `valid_transition_segments` | `export_cbg_from_overrides`, `export_extreme_preset_cohort`, `export_transition_activation_cohort`, 8-2, 8-3, 8-4, ir-1, ir-6b |
| `valid_override_cbg` * | `export_cbg_from_overrides` | `loop_cbg`, `overrides_by_segment` | `compute_glycemic_endpoints`, 8-2 |
| `glycemic_endpoints_override` * | `compute_glycemic_endpoints --mode override` | `valid_override_cbg` | 8-2 |
| `transition_activation_cohort` * | `export_transition_activation_cohort` | `overrides_by_segment`, `transition_cohort` | `export_extreme_preset_cohort`, 6-3a, 8-2, 8-3, 8-4, ir-1 |
| `stable_autobolus_segments` | `export_stable_autobolus_segments` | `bddp_user_dates`, `user_gender`, `loop_cbg`, `loop_recommendations`, `pump_settings_in_effect` | `export_cbg_from_stable`, `export_segments_within_guardrails`, `export_stable_cohort` |
| `stable_autobolus_cbg` | `export_cbg_from_stable` | `loop_cbg`, `stable_autobolus_segments` | `compute_glycemic_endpoints` |
| `glycemic_endpoints_stable_autobolus` | `compute_glycemic_endpoints --mode stable` | `stable_autobolus_cbg` | `export_stable_cohort`, 8-6 |
| `valid_stable_guardrails` | `export_segments_within_guardrails --mode stable` | `loop_user_records`, `stable_autobolus_segments` | `export_stable_cohort` |
| `stable_cohort` | `export_stable_cohort` | `glycemic_endpoints_stable_autobolus`, `jaeb_user_link`, `pump_settings_in_effect`, `stable_autobolus_segments`, `user_diagnosis_type`, `valid_stable_guardrails` | 6-3a, 8-6 |
| `autobolus_durability` † | `export_autobolus_durability` | `bddp_user_dates`, `user_gender`, `jaeb_user_link`, `loop_recommendations`, `pump_settings_in_effect`, `user_diagnosis_type` | `export_autobolus_event_times`, 6-3a, 8-7 |
| `autobolus_event_times` † | `export_autobolus_event_times` | `autobolus_durability`, `loop_recommendations` | 8-7 |
| `overrides_all` | `export_overrides_all` | `loop_recommendations`, `loop_user_records` | `export_dose_response_episodes`, `export_override_guardrail_flags` |
| `correction_range_history` | `export_correction_range_history` | `loop_user_records` | `export_override_guardrail_flags` |
| `ab_day_cohort` | `export_ab_day_cohort` | `bddp_user_dates`, `loop_cbg`, `loop_recommendations`, `pump_settings_in_effect`, `user_diagnosis_type` | `export_cbg_from_ab_days`, `export_dosing_day_insulin_cohort`, `export_nma_user_day_classification`, `export_override_guardrail_flags`, ir-2, ir-3, ir-6b, rfai_insulin_class_outcomes |
| `override_guardrail_flags` | `export_override_guardrail_flags` | `ab_day_cohort`, `correction_range_history`, `loop_user_records`, `overrides_all` | `export_dose_response_episodes`, ir-2, ir-3, ir-6b |
| `user_guardrail_groups` | `export_override_guardrail_flags` | `ab_day_cohort`, `correction_range_history`, `loop_user_records`, `overrides_all` | ir-2 |
| `ab_day_cbg` | `export_cbg_from_ab_days` | `ab_day_cohort`, `loop_cbg` | `compute_glycemic_endpoints` |
| `glycemic_endpoints_ab_days` | `compute_glycemic_endpoints --mode ab_days` | `ab_day_cbg` | ir-2, rfai_insulin_class_outcomes |
| `extreme_preset_cohort` | `export_extreme_preset_cohort` | `glycemic_endpoints_transition`, `overrides_by_segment`, `transition_activation_cohort`, `valid_transition_segments` | ir-6 |
| `extreme_preset_activations` | `export_extreme_preset_cohort` | `glycemic_endpoints_transition`, `overrides_by_segment`, `transition_activation_cohort`, `valid_transition_segments` | ir-6 |
| `dose_response_candidates` | `export_dose_response_episodes` | `loop_cbg`, `override_guardrail_flags`, `overrides_all`, `transition_cohort`, `user_diagnosis_type`, `valid_transition_segments` | ir-6b |
| `dose_response_episodes` | `export_dose_response_episodes` | `loop_cbg`, `override_guardrail_flags`, `overrides_all`, `transition_cohort`, `user_diagnosis_type`, `valid_transition_segments` | ir-6b |
| `insulin_type_by_day` | `export_insulin_type_by_day` | `loop_dose_classification` | `export_dosing_day_insulin_cohort`, `export_transition_insulin_cohort` |
| `dosing_day_insulin_cohort` | `export_dosing_day_insulin_cohort` | `bddp_user_dates`, `ab_day_cohort`, `insulin_type_by_day`, `loop_recommendations` | `export_cbg_from_dosing_days`, `export_exercise_sessions`, rfai_insulin_class_outcomes |
| `dosing_day_insulin_cbg` | `export_cbg_from_dosing_days` | `dosing_day_insulin_cohort`, `loop_cbg` | `compute_glycemic_endpoints` |
| `glycemic_endpoints_dosing_days_insulin` | `compute_glycemic_endpoints --mode dosing_days_insulin` | `dosing_day_insulin_cbg` | rfai_insulin_class_outcomes |
| `transition_insulin_cohort` | `export_transition_insulin_cohort` | `transition_cohort`, `insulin_type_by_day` | rfai_insulin_class_outcomes |
| `exercise_overrides` | `export_exercise_overrides` | `loop_recommendations`, `loop_user_records` | `export_exercise_sessions` |
| `exercise_sessions` | `export_exercise_sessions` | `dosing_day_insulin_cohort`, `exercise_overrides`, `loop_cbg`, `loop_recommendations`, `loop_user_records` | `export_exercise_endpoints`, exercise_8-1, exercise_8-2, exercise_8-3 |
| `exercise_override_recording` | `export_exercise_sessions` | `dosing_day_insulin_cohort`, `exercise_overrides`, `loop_cbg`, `loop_recommendations`, `loop_user_records` | exercise_8-1 |
| `exercise_record_counts` | `export_exercise_sessions` | `dosing_day_insulin_cohort`, `exercise_overrides`, `loop_cbg`, `loop_recommendations`, `loop_user_records` | exercise_8-1 |
| `glycemic_endpoints_exercise_sessions` | `export_exercise_endpoints` | `exercise_sessions`, `loop_cbg` | exercise_8-2, exercise_8-3 |
| `exercise_glucose_trace` | `export_exercise_endpoints` | `exercise_sessions`, `loop_cbg` | exercise_8-2 |
| `nma_user_day_age` | `export_nma_user_day_age` | `bddp_user_dates`, `loop_recommendations` | `export_nma_user_day_analysis_ready` |
| `nma_user_day_carbs` | `export_nma_user_day_carbs` | `loop_recommendations`, `loop_user_records` | `export_nma_user_day_classification` |
| `nma_user_day_bolus_classification` | `export_nma_user_day_bolus_classification` | `loop_dose_classification`, `loop_recommendations` | `export_nma_user_day_analysis_ready`, `export_nma_user_day_bolus_counts` |
| `nma_user_day_bolus_counts` | `export_nma_user_day_bolus_counts` | `nma_user_day_bolus_classification` | `export_nma_user_day_classification` |
| `nma_user_day_glycemic_endpoints` | `compute_nma_user_day_glycemic_endpoints` | `loop_cbg`, `loop_recommendations` | `export_nma_user_day_analysis_ready` |
| `nma_user_day_tdd` | `export_nma_user_day_tdd` | `loop_user_records` | `export_nma_user_day_analysis_ready` |
| `nma_user_day_classification` | `export_nma_user_day_classification` | `ab_day_cohort`, `loop_recommendations`, `nma_user_day_bolus_counts`, `nma_user_day_carbs` | `export_nma_user_day_analysis_ready` |
| `nma_user_day_analysis_ready` | `export_nma_user_day_analysis_ready` | `user_gender`, `loop_recommendations`, `nma_user_day_age`, `nma_user_day_bolus_classification`, `nma_user_day_classification`, `nma_user_day_glycemic_endpoints`, `nma_user_day_tdd`, `user_diagnosis_type` | nma_11-6, nma_7-1, nma_8-1, nma_8-2, nma_8-3, nma_8-4, nma_8-supp |

Tables in the catalog (and in the 2026-10-29 snapshot) that **no current script writes** (as listed on 2026-11-05, not checked again): `loop_recommendation_day`, `loop_recommendation_healthkit_day`, `valid_transition_segments_day`, `valid_transition_segments_healthkit_day`, `nma_user_day_master` (no producer anywhere in the repository); `loop_user_carbs`, `user_days_closed_loop` (`closed_loop_rwd_analysis/`), `loop_user_tir_unfiltered` (`power_analysis/`), `behavior_trace_candidates`, `behavior_trace_candidates_b` (`behavior_model/`, `forecast_uncertainty/`). None is read by any submission analysis.

## 6. What the map exposes: duplicated logic and orphan tables

Each item names where the same thing is computed more than once, or a table that nothing reads. The depth-first order (MC, 2026-11-05) resolves the PLN-1001 items first and carries the standard outward. The list is as written on 2026-11-05 and 2026-11-17. On 2026-12-09 it was checked against the recorded lineage only, and each item the lineage settles carries a dated note; the others were not checked again.

**Duplicated logic**

1. **The transition-cohort predicate** is applied in `analysis/utils/data_loading.py` (version gate, age gate, guardrails, CGM coverage, pairing, best window) and restated inline by analysis 8-2's Table 8.2a path (version gate without the age term, rank 1, a guardrail anti-join in PySpark), by IR-6B (an inline copy of the version gate), by the NMA analysis-ready export (its own version gate), and by eight exploratory SQL files held to the loader by drift tests. The rebuild's cohort tables carry the predicate once, as columns.
2. **The dose classifier** exists in the FDA dose table and again in the NMA's `export_user_day_bolus_classification.py` (its own rules off the raw extract; since the move of 2026-11-06 `data_staging/export_nma_user_day_bolus_classification.py`) and `export_bolus_classification.py` (event grain, never wired). The migration design of 2026-10-30 retires both in favour of the FDA dose table. **2026-12-09: resolved in staging.** `nma_user_day_bolus_classification` is built from `loop_dose_classification`, and `nma_bolus_classification` is no longer staged.
3. **The autobolus-day threshold** lives in the day projection and again in the NMA analysis-ready export (`MIN_AUTOBOLUS_COUNT = 3`).
4. **Starting glucose at preset activation** is staged on `overrides_by_segment` (`is_starting_glucose_in_range`, from `loop_cbg`) and recomputed by analysis 8-3 from `valid_transition_cbg` with the same 30-minute window and bounds. Two sources, one flag.
5. **The JAEB identifier join** (`jaeb_upload_to_userid` to `bddp_sample_all_2` on upload id) is written inline in analyses 8-6 and 8-7, and again in `export_user_diagnosis_type`. **2026-12-09: the join is staged once** as `jaeb_user_link`, which the durability and stable cohort tables read; `export_user_diagnosis_type` still reads `jaeb_upload_to_userid` itself.
6. **The age gate** (6 years) is a loader constant, is restated inline in analysis 8-6 against the stable segments, and is hard-coded in the durability staging's `is_age_eligible`.
7. **Demographics for 8-5** are taken from any segment row of the user, not from the selected window; the cohort table carries the selected window's age, gender, and years with diabetes once.
8. **Carbohydrate plausibility bounds** (1 to 150 g per entry) are literals in analysis 8-8; the carb-availability criterion belongs on the transition cohort table with the bounds as named constants.
9. **The stacked range bar** was drawn by nine functions across 8-1, IR-2, IR-6, 8-7, the RFAI outcomes, IR-6B, and three NMA analyses; `analysis/utils/figures.py` now draws it; 8-1 uses it, and the three NMA analyses since 2026-11-17 (merge plan step 3). The others move when next refreshed.
10. **The diagnosis-group rule** (type 1, type 1 with LADA label, LADA, type 2, other, unknown) is a SQL CASE in the exploratory files and a Python twin in the loader, pinned by a test; the lookup table itself does not carry the group. **2026-12-09: `user_diagnosis_type` carries `diagnosis_group`**, written from `cohort_constants.diagnosis_group_sql`.

**Orphan or unused tables**

- `valid_stable_guardrails` was staged in every production run and read by nothing. **2026-12-09: it is read by `export_stable_cohort`**, which carries it on `stable_cohort` as an informational column.
- `nma_carb_events` and `nma_bolus_classification` were staged by scripts in the NMA chain and read by no staging script or analysis. **2026-12-09: neither is built by the production run**; `data_staging/export_nma_carb_events.py` remains for exploratory use.
- The five legacy tables with no producer, and the four from other subprojects, sit in the same schema as the submission tables and were copied by the snapshot.
- **2026-12-09, from the recorded lineage:** every table the production run writes in its base build is read by a staging build or an analysis of the run.

## 7. The cohort tables (built 2026-11-05; staged in every production run)

![](figures/pipeline_map_5_rebuild.png)

Each cohort table holds one row per unit, a boolean per criterion, and the diagnosis group.

```mermaid
flowchart LR
  classDef raw fill:#f4f4f4,stroke:#888,color:#222
  classDef table fill:#e8eefc,stroke:#4f59be,color:#222
  classDef analysis fill:#fff4e0,stroke:#c78a00,color:#222
  classDef output fill:#eaf7ee,stroke:#2e8b57,color:#222
  classDef doc fill:#f3e8fc,stroke:#7046cc,color:#222
  classDef unused fill:#fde8e8,stroke:#c0392b,color:#222,stroke-dasharray: 4 3
  classDef context fill:#ffffff,stroke:#4f59be,color:#222,stroke-dasharray: 2 2

  subgraph CTX3["tables of figure 1"]
    t_valid_transition_segments["valid_transition_segments *"]:::context
    t_glycemic_endpoints_transition["glycemic_endpoints_transition *"]:::context
    t_valid_transition_guardrails["valid_transition_guardrails *"]:::context
    t_valid_transition_carbs["valid_transition_carbs *"]:::context
    t_loop_cbg["loop_cbg"]:::context
    t_pump_settings_in_effect["pump_settings_in_effect"]:::context
    t_user_diagnosis_type["user_diagnosis_type"]:::context
    t_jaeb_user_link["jaeb_user_link"]:::context
    t_overrides_by_segment["overrides_by_segment *"]:::context
    t_stable_autobolus_segments["stable_autobolus_segments"]:::context
    t_glycemic_endpoints_stable_autobolus["glycemic_endpoints_stable_autobolus"]:::context
    t_valid_stable_guardrails["valid_stable_guardrails"]:::context
    t_loop_recommendations["loop_recommendations"]:::context
  end

  subgraph RAW["raw inputs"]
    dates(["dev.default.bddp_user_dates"]):::raw
    gender(["dev.default.user_gender"]):::raw
  end

  subgraph COHORT["cohort tables"]
    t_transition_cohort["transition_cohort *"]:::table
    t_transition_activation_cohort["transition_activation_cohort *"]:::table
    t_stable_cohort["stable_cohort"]:::table
    t_autobolus_durability["autobolus_durability †"]:::table
  end

  t_glycemic_endpoints_transition -.-> t_transition_cohort
  t_loop_cbg -.-> t_transition_cohort
  t_pump_settings_in_effect -.-> t_transition_cohort
  t_user_diagnosis_type -.-> t_transition_cohort
  t_valid_transition_carbs -.-> t_transition_cohort
  t_valid_transition_guardrails -.-> t_transition_cohort
  t_valid_transition_segments -- "export_transition_cohort" --> t_transition_cohort
  t_overrides_by_segment -- "export_transition_activation_cohort" --> t_transition_activation_cohort
  t_transition_cohort -.-> t_transition_activation_cohort
  dates -.-> t_autobolus_durability
  gender -.-> t_autobolus_durability
  t_jaeb_user_link -.-> t_autobolus_durability
  t_loop_recommendations -- "export_autobolus_durability" --> t_autobolus_durability
  t_pump_settings_in_effect -.-> t_autobolus_durability
  t_user_diagnosis_type -.-> t_autobolus_durability
  t_glycemic_endpoints_stable_autobolus -.-> t_stable_cohort
  t_jaeb_user_link -.-> t_stable_cohort
  t_pump_settings_in_effect -.-> t_stable_cohort
  t_stable_autobolus_segments -- "export_stable_cohort" --> t_stable_cohort
  t_user_diagnosis_type -.-> t_stable_cohort
  t_valid_stable_guardrails -.-> t_stable_cohort

  vint["the 2026-10-29 vintage copies of the transition subtree, one set per window build, and of user_diagnosis_type"]:::table
  tci["transition_cohort_issued * : the same columns on the vintage copies"]:::table
  vint -- "export_transition_cohort (issued vintage)" --> tci
  t_loop_cbg -.-> tci
  t_pump_settings_in_effect -.-> tci

  flows{{"analysis_6-3a_cohort_flow: one flow table per population, split by diagnosis group, both vintages side by side"}}:::analysis
  t_transition_cohort --> flows
  tci --> flows
  t_transition_activation_cohort --> flows
  t_stable_cohort --> flows
  t_autobolus_durability --> flows
  oflow[/"cohort_6_3 * : table_6_3a_cohort_flow and the per-population flows"/]:::output
  flows --> oflow

  loaders{{"analysis/utils/data_loading: the loaders read the cohort tables and assert the predicate; 8-1 to 8-8 and IR-1 read through them"}}:::analysis
  t_transition_cohort --> loaders
  t_transition_activation_cohort --> loaders
  t_stable_cohort --> loaders
  t_autobolus_durability --> loaders
```

The durability population takes no table of its own: `autobolus_durability` holds one row per user with a boolean per criterion, the diagnosis group, and the JAEB linkage, and is the cohort table. The activation cohort table carries keys and flags only; the activation parameters stay on `overrides_by_segment`. `transition_cohort_issued` is the transition cohort computed on the vintage copies, so the cohort flow shows both vintages side by side.

## 8. Changes to make

**Status on 2026-12-09, as far as the lineage and the code show it:** the cohort tables of item 1 are staged, with the issued-vintage counterpart, and the analyses read them (whether each inline copy listed there is gone was not checked); the constants module of item 2 is `data_staging/cohort_constants.py`; `user_diagnosis_type` carries `diagnosis_group` (item 3); the run manifest carries the tree hash (item 5, `production_runs/tree_manifest.py`); and `valid_stable_guardrails` is carried on `stable_cohort` (the default of item 6). The items marked built say so themselves. The others were not checked again on that date.

Ordered as the depth-first pass takes them (MC, 2026-11-05: PLN-1001 first and set the standard, then the same standard outward, returning when a later analysis improves it). An item marked **MC** needs a decision; the default stated is the one taken until MC says otherwise.

**In the PLN-1001 pass**

1. Stage the cohort tables of section 7 and the Rev 02 counterpart; the loaders read them and assert the predicate instead of applying it. With that, the inline copies go: 8-2's Table 8.2a path, 8-3's starting-glucose recomputation, 8-5's any-row demographics, 8-8's carbohydrate literals, the age gate restated in 8-6 and in the durability staging, and the JAEB join written twice.
2. One constants module in `data_staging/` holds the cohort thresholds (the version cutoff and its date, the age floor, the CGM coverage floor, the carbohydrate bounds); the staging and the loaders import it. No threshold is typed twice.
3. `user_diagnosis_type` carries `diagnosis_group`; one SQL expression, imported wherever a diagnosis group is derived; the Python twin stays pinned to it. `load_type1_user_ids` retires, and every analysis reads the group from its cohort table.
4. **MC, default yes:** Table 8.2a takes the full cohort gate, the age term included. The 2026-07-30 decision to keep its numbers stable and disclose the deviation no longer applies, since every number regenerates on the corrected classifier.
5. Every analysis wipes its own output folder, and the analysis driver writes a manifest with the Workspace tree hash so a run of record names its code.
6. **MC, default keep:** `valid_stable_guardrails` is staged and read by nothing. Either analysis 8-6 applies it, as the transition analyses apply theirs, or its staging step is dropped. Default: it is carried as a column on `stable_cohort`, 8-6 keeps not applying it, and the flow table shows how many segments it would remove.
7. **MC, default change:** the 8-7 JAEB export carries an exact adoption date beside the partner's identifier. A date is quasi-identifying; the default replaces it with days since the user's first observed day, unless the partner's protocol needs the calendar date.

**When the standard goes outward**

8. **Built 2026-11-05 (evening).** The NMA chain reads the FDA dose and day tables (the 2026-10-30 migration design): its own bolus classifier, its strategy threshold, its version gate, and `export_bolus_classification.py` retired; `nma_bolus_classification` stops being staged (`nma_carb_events` is still written by `export_carb_events.py`, read by exploratory scripts only).
9. **Built 2026-11-05 (evening).** IR-6B's inline version gate reads the cohort table; IR-2's Table IR-2a is produced from the autobolus-day cohort table by the same flow code; the IR-2 and IR-6 stacked bars draw through `analysis/utils/figures.py`. Still to move: 8-7's, the RFAI outcomes', IR-6B's, and the NMA figures' stacked bars, when those reports are refreshed.
10. The remaining literals become named constants: 8-2's minimum of three paired groups per preset (open); the IR-6B episode-window geometry (named 2026-11-05 in `export_dose_response_episodes.py`); the NMA's plausibility bounds (open).
11. **Built 2026-11-06.** The transition CGM cut and its endpoints carry the third period, so IR-6's whole-period outcomes read the shared `glycemic_endpoints_transition` instead of recomputing the first two periods from the CGM table and cross-checking them; one endpoint computation per window (MC: "Go ahead and do that").

**Databricks housekeeping (MC's hand; nothing is dropped by the rebuild)**

11. The five legacy tables with no producer (`loop_recommendation_day`, `loop_recommendation_healthkit_day`, `valid_transition_segments_day`, `valid_transition_segments_healthkit_day`, `nma_user_day_master`) and their vintage copies can be dropped. The four tables from other subprojects belong in those subprojects' own schemas, so the submission schema holds only what the submission reads.
12. The `_box080` tables stay until the RFAI response is out (execution plan §5 item 9); the vintage copies stay until the parity gates have run on them.
12. **Built 2026-11-17 (NMA decisions D24 to D26; the review of the NMA chain against the FDA machinery).** The NMA's day CGM slice and coverage table retire: the endpoints read `loop_cbg` with the reading's date as the day, and `day_eligible` is the autobolus-day cohort's `is_coverage_ok` (201 of 288, the FDA convention; the NMA had 202). A carbohydrate entry is 1 to 150 g in every plan, read through `cohort_constants.carb_entries_sql` by both carbohydrate exports (one dedup, one pair of bounds). Every staging age comes from `cohort_constants.age_years_sql`, NULL for a corrupt date of birth; the transition-segment export's `> 6` is the shared gate's `>= 6`. The pediatric cutoff, the age bound, the user-day minimum, and the two source markers the dose classifier and the TDD export share live in the constants module. The figures of section 3 show the retired tables until the map is re-rendered (`docs/render_pipeline_map.py`).
