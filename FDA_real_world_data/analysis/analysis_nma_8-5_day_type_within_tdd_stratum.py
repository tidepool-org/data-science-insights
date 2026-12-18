#!/usr/bin/env python
"""Analysis 8.5: days without carbohydrate entries against days with carbohydrate entries,
within the same person and within a stratum of that person's total daily insulin (PLN-1008;
added 2026-12-17 at MC's request; the issued plan has no Section 8.5, as it has no Section 8.4).

Why. Analysis 8.1 pairs the two kinds of day within a person over all of the person's days,
whatever the day's total daily insulin (TDD). Analysis 8.3 holds TDD to a stratum (a third or a
half of a person's days, by the rank of the day's TDD among all of the person's eligible days),
but it sets the day types side by side across people: in Table 8.3d each day type's mean rests
on its own set of people (utils.strata._same_user_set_gate is applied one day type at a time).
Neither analysis compares the two kinds of day of the same person inside one stratum. This one
does, and puts the across-people difference of Table 8.3d beside it, so that a reader sees how
much of that difference is still there when the same person supplies both kinds of day.

Terms. A *stratum* is one part of a person's eligible days when they are ranked by TDD: Low,
Mid, and High for the tercile split, Low and High for the binary split (utils.strata._rank_strata,
overall reference: the rank is taken over every eligible day of the person, of either kind, and a
tie goes to the earlier day, NMA decision D56). A *classification* is one of the three nested
definitions of a day without carbohydrate entries (CE=0/BE=0, CE=0/BE<=1, CE=0/BE<=inf;
utils.data_loading.CLASSIFICATIONS). The comparator is the days with at least one carbohydrate
entry (CE>0). A *subgroup* is one age cohort, classification, and stratum. A *per-user
observation* is one person's mean of an endpoint over their days of one kind in one stratum.

Estimand (Method A, equal weight per person, NMA decision D5). For a person and a stratum, the
person's mean of an endpoint on the days without carbohydrate entries minus their mean on the
days with carbohydrate entries of the same stratum. A person is included in a subgroup only when
they have at least MINIMUM_DAYS_OF_EACH_KIND days of each kind in that stratum, and contributes
one paired difference to it. The differences of a subgroup are summarized by
utils.statistics.paired_within_user (mean and median difference, bootstrap 95% confidence
intervals, paired t-test, Wilcoxon signed-rank test), with the t interval of the mean and the
Hodges-Lehmann estimate analysis 8.1 reports for the same contrast (NMA decision D48).

Sign convention: days without carbohydrate entries minus days with carbohydrate entries, as in
analysis 8.1. A positive time-in-range difference is more time in range on the days without
carbohydrate entries.

Stages, for each age cohort (utils.data_loading.NMA_AGE_COHORTS):
  1. Read the cohort table (the local snapshot under outputs/nma/, or the table when a Spark
     session is given) through the loader, keep the age cohort and the primary diagnosis groups,
     and restrict the comparator days to people with at least one day without carbohydrate
     entries, exactly as analyses 8.1 and 8.3 do. Produces the day-level frame.
  2. For each split, label every day of each classification and of the comparator with its
     stratum (utils.strata._rank_strata, overall reference). Produces one labeled frame per day type.
  3. Method A: per-user observations of the two kinds of day side by side for every person and
     stratum that has both, then the paired statistics of each subgroup and endpoint for each
     minimum number of days. Produces the within-person columns of Table 8.5a.
  4. The across-people difference as the report presents it: the across-user means of
     utils.strata.table_rank_across_user (Table 8.3d for the terciles, Table 12.3h for the binary
     split), each day type on its own gated set of people, and the classification's mean minus
     the comparator's. It does not depend on the minimum number of days. Produces the
     across-people columns of Table 8.5a.
  5. The same pairing for the day's TDD and its within-user rank, which says how far the two
     kinds of day still differ in TDD inside one stratum. Produces Table 8.5e (descriptive).
  6. Method B (supportive, NMA decision D5), the day-level mixed models, on every day of the
     classification and of the comparator whose person has a TDD rank, one model at a time
     (MC, 2026-12-17: "use the model to determine if, when correcting for user and TDD, the
     decrease in TIR due to not announcing is significant"):
       a. the main-effect model outcome ~ day type + TDD band + (1 | user), the band being the
          tercile of step 2 or the decile of the same within-user rank, and the same model with
          no band, on the same days, so that what the adjustment for TDD does is visible. Fitted
          by utils.statistics.fit_random_intercept. Produces Table 8.5b; its day-type coefficient
          is the answer to MC's question.
       b. the interaction model outcome ~ day type x stratum + (1 | user), fitted by the same
          function once with each stratum as the reference level, so that the day-type
          coefficient of each fit is the difference inside that stratum with its own standard
          error. It says where in the range of insulin the difference sits. Produces Table 8.5c.
       c. the sensitivity of the main-effect model to a day-type difference that varies from
          person to person: outcome ~ day type + TDD band + (1 + day type | user). The pipeline's
          function fits a random intercept only, so this one model is fitted by statsmodels
          MixedLM (restricted maximum likelihood), called in this file. Produces Table 8.5d, with
          the standard deviation of the per-person difference; a fit that does not converge is
          written as such, with the optimizer's warnings.
  7. Draw, for time in range and the tercile split, the within-person difference with its 95%
     confidence interval beside the across-people difference, one panel per classification, from
     the rows of Table 8.5a just written.
  8. The main figure's two curves on the same people (MC, 2026-12-17): the mean time in range in
     each within-user TDD decile for the days of the strictest classification and the days with
     carbohydrate entries, on three sets of people (each line on its own people as Figure 8.3e
     draws it, the people with days of both kinds, and the same people in each decile with each
     person counted once). Produces Table 8.5f and Figure 8.5b.
  9. Each person's two means joined by a line, inside each TDD tercile, for a random sample of the
     people paired, with the mean of all of them. Produces Figure 8.5c. And each person's means
     joined across the three terciles, one line per kind of day, for the people paired in every
     tercile: a few people each in their own colour, to see how a person's two lines run together,
     and a larger sample coloured by the kind of day. Produces Figure 8.5d.
 10. The paired difference inside each decile (MC, 2026-12-18): the third set of people of step 8
     as a paired analysis. In each decile, each paired person's mean on their days without
     carbohydrate entries minus their mean on their days with them, and the paired statistics of
     those differences; then every decile together with each person counted once; and how many of
     a decile's people are paired in that decile only. Produces Table 8.5g and Figure 8.5e.

Outputs (analysis/outputs/nma/analysis_8_5/<cohort>/):
  table_8_5a_within_person_and_across_people.csv
        one row per split, minimum number of days, classification, stratum, and endpoint: the
        people and days paired, the two means of the paired people, the paired difference with
        its intervals and tests, and beside it the across-people means, people, days, and
        difference of Table 8.3d or 12.3h, and the within-person difference as a share of the
        across-people difference
  table_8_5b_mixed_model_day_type_adjusted_for_tdd.csv
        one row per classification, endpoint, and adjustment (none, tercile, decile): the
        day-type coefficient of the main-effect model (days without carbohydrate entries minus
        days with them), its 95% confidence interval and p-value, and the people and days fitted
  table_8_5c_mixed_model_day_type_by_stratum.csv
        one row per split, classification, endpoint, and stratum: the day-type difference inside
        the stratum from the interaction model, and the stratum's difference from the first
        stratum's (the interaction)
  table_8_5d_mixed_model_day_type_difference_by_person.csv
        one row per classification, endpoint of RANDOM_SLOPE_ENDPOINTS, and band (tercile,
        decile): the day-type coefficient of the model whose day-type difference varies by
        person, its interval and p-value, the standard deviation of the per-person difference,
        and whether the fit converged
  table_8_5e_tdd_of_the_paired_days.csv
        the layout of the within-person columns of Table 8.5a, for the day's TDD (U/day) and its
        within-user rank (percent)
  figure_8_5a_within_person_and_across_people_time_in_range.png
  table_8_5f_time_in_range_by_tdd_decile_and_set_of_people.csv
        one row per set of people, day type, and within-user TDD decile: the mean time in range
        and the days and people behind it
  figure_8_5b_time_in_range_by_tdd_decile_same_people.png
  figure_8_5c_time_in_range_of_each_person_by_day_type.png
  figure_8_5d_time_in_range_of_each_person_across_tdd_terciles.png
  table_8_5g_paired_difference_by_tdd_decile.csv
        one row per minimum number of days of each kind (1, 3) and within-user TDD decile, and
        one for every decile together with each person counted once: the people and days paired,
        the people paired in that decile only, the two means of the paired people, and the paired
        difference with its intervals and tests
  figure_8_5e_paired_difference_by_tdd_decile.png

A subgroup with fewer than utils.diagnosis_series.MIN_USERS_PER_SERIES people keeps its counts
and means; its intervals, medians, and tests are withheld and the row is flagged (STYLE.md
section 2), and the figure draws it as a small open marker with no interval (STYLE.md section 4).
No user id is written to any file.

Run locally (no Spark), every age cohort:
  python analysis/analysis_nma_8-5_day_type_within_tdd_stratum.py
One cohort: add --cohort {all,pediatric,adult,age_unknown}. The models of step 6c take most of
the run's time; --skip-random-slope leaves Table 8.5d out.
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
import warnings

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402

try:
    _ANALYSIS_DIR = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _ANALYSIS_DIR = (
        "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/"
        "FDA_real_world_data/analysis"
    )
if _ANALYSIS_DIR not in sys.path:
    sys.path.insert(0, _ANALYSIS_DIR)

from utils import statistics  # noqa: E402
from utils.data_loading import (  # noqa: E402
    CATALOG,
    CLASSIFICATIONS,
    COMPARATOR_FLAG,
    COMPARATOR_LABEL,
    DELIVERY_STRATEGY_COLUMN,
    FIGURE_ARMS,
    NMA_AGE_COHORTS,
    NMA_ANALYSIS_READY_TABLE,
    NMA_CRITERION_COLUMNS,
    NMA_ENDPOINTS,
    NMA_PREDICATE_COLUMNS,
    SUPPLEMENT_ARMS,
    analysis_dir,
    load_nma_day_level,
    nma_snapshot_csv,
    prepare_nma_day_level,
    restrict_nma_comparator,
    select_nma_cohort,
)
from utils.diagnosis_series import MIN_USERS_PER_SERIES  # noqa: E402
from utils.figures import save_figure  # noqa: E402
from utils.nma_plotting import (  # noqa: E402
    LABEL_FS,
    LEGEND_FS,
    TICK_FS,
    TITLE_FS,
    day_type_colors,
)
from utils.strata import _rank_strata, table_rank_across_user  # noqa: E402

# ---------------------------------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------------------------------
ANALYSIS_READY_TABLE = f"{CATALOG}.{NMA_ANALYSIS_READY_TABLE}"
OUTPUT_FOLDER = "analysis_8_5"
WITHIN_AND_ACROSS_TABLE = "table_8_5a_within_person_and_across_people.csv"
MAIN_EFFECT_MODEL_TABLE = "table_8_5b_mixed_model_day_type_adjusted_for_tdd.csv"
INTERACTION_MODEL_TABLE = "table_8_5c_mixed_model_day_type_by_stratum.csv"
RANDOM_SLOPE_MODEL_TABLE = "table_8_5d_mixed_model_day_type_difference_by_person.csv"
TDD_OF_PAIRED_DAYS_TABLE = "table_8_5e_tdd_of_the_paired_days.csv"
TIME_IN_RANGE_FIGURE = "figure_8_5a_within_person_and_across_people_time_in_range.png"

# The reference of the within-user TDD rank: every eligible day of the person, of either kind (the
# primary reference of analysis 8.3 since the rework of NMA decision D12; Table 8.3d).
TDD_RANK_REFERENCE = "overall"
# The splits of the rank and the strata of each, in the order they are reported; the first stratum
# is the one the mixed model's interaction terms are read against. The labels are those
# utils.strata._rank_strata writes.
STRATA_OF_SPLIT = {"tercile": ("Low", "Mid", "High"), "binary": ("Low", "High")}
# A person is included in a subgroup with at least this many days of each kind in the stratum. One day
# of each kind is the rule of every within-user contrast of analyses 8.1, 8.3, and 8.4 (a person with
# a day in both groups is paired) and is the primary setting; 3 and 5 are the sensitivity settings
# (MC, 2026-12-17).
MINIMUM_DAYS_OF_EACH_KIND = (1, 3, 5)
PRIMARY_MINIMUM_DAYS = MINIMUM_DAYS_OF_EACH_KIND[0]

USER_COLUMN = "_userId"
STRATUM_COLUMN = "tdd_stratum"          # written by utils.strata._rank_strata
TDD_RANK_COLUMN = "tdd_pct"             # written by utils.strata._rank_strata: the within-user rank, 0 to 1
DAY_TYPE_COLUMN = "day_type"
# The two kinds of day, as they are named in column names and in the mixed model's terms. The
# comparator is the model's reference level, so its day-type coefficient is days without
# carbohydrate entries minus days with carbohydrate entries.
NO_CARB_ENTRY = "no_carb_entry"
CARB_ENTRY = "carb_entry"
DAY_TYPE_TERM = f"{DAY_TYPE_COLUMN}[T.{NO_CARB_ENTRY}]"
# Two fits of one model with different reference strata must agree on a stratum's day-type
# difference to this absolute tolerance (the search for the variance ratio stops at 1e-10).
REPARAMETERIZATION_TOLERANCE = 1e-5

# The TDD bands of the main-effect models (MC, 2026-12-17). The tercile is the stratum of
# utils.strata._rank_strata. The decile is cut on the same within-user rank at these points, a day
# at a cut point going to the lower band, as _rank_strata cuts its terciles.
TDD_DECILE_COLUMN = "tdd_decile"
TDD_DECILE_CUTS = tuple(tenth / 10 for tenth in range(1, 10))
# The adjustments of Table 8.5b: the name written in the table, and the band column the model takes
# beside the day type (None: no band, the model of analysis 8.1's Table 8.1b on these days).
TDD_ADJUSTMENTS = {"none": None, "tercile": STRATUM_COLUMN, "decile": TDD_DECILE_COLUMN}
# Table 8.5d, the model whose day-type difference varies by person: the endpoints MC named, in his
# order (time in range, mean glucose, time above 250 mg/dL, time below 70 mg/dL), and the bands.
# statsmodels fits it from the day rows, so it is kept to these endpoints.
RANDOM_SLOPE_ENDPOINTS = ("tir", "mean_glucose", "tar_very_high", "tbr")
RANDOM_SLOPE_BANDS = ("tercile", "decile")
# The day type as a number in that model: 1 on a day without carbohydrate entries, 0 on a day with.
NO_CARB_ENTRY_INDICATOR = "no_carb_entry_day"
RANDOM_SLOPE_OPTIMIZERS = ["lbfgs"]     # the optimizer of the pipeline's statsmodels cross-checks

# The columns read from the snapshot: what the loader's predicates need, the age cohort and the
# diagnosis group, the day-type flags of the five day types of Table 8.3d, the endpoints, and TDD.
COLUMNS_READ = (
    [USER_COLUMN, "local_day", "diagnosis_group", "is_pediatric", DELIVERY_STRATEGY_COLUMN,
     "tdd_units", "n_eligible_days_for_tdd"]
    + list(NMA_CRITERION_COLUMNS) + list(NMA_PREDICATE_COLUMNS)
    + [flag for flag, _ in SUPPLEMENT_ARMS]
    + [endpoint for endpoint, _ in NMA_ENDPOINTS]
)
# The columns kept once the cohort is selected: the ranking, the day types, and the endpoints.
COLUMNS_ANALYZED = (
    [USER_COLUMN, "local_day", "tdd_units", "n_eligible_days_for_tdd"]
    + [flag for flag, _ in SUPPLEMENT_ARMS]
    + [endpoint for endpoint, _ in NMA_ENDPOINTS]
)
# Table 8.5e: the day's TDD and its within-user rank as a percent, paired as the endpoints are.
TDD_RANK_PERCENT_COLUMN = "tdd_rank_percent"
TDD_COLUMNS = [("tdd_units", "Total daily insulin (U/day)"),
               (TDD_RANK_PERCENT_COLUMN, "Within-user rank of total daily insulin (%)")]
# A column that names a person never reaches a written table.
IDENTIFIER_COLUMNS = (USER_COLUMN,)

# The figure: time in range, the tercile split, the primary minimum number of days.
FIGURE_ENDPOINT = "tir"
FIGURE_SPLIT = "tercile"
FIGURE_SIZE_INCHES = (13.0, 5.6)        # three panels in one row do not carry a page (STYLE.md section 4)
# The two estimates of a stratum sit side by side around its tick: within person on the left,
# across people on the right. They are told apart by the shape of the marker; the colour is the
# classification's shade of the endpoint's glucose range (utils.nma_plotting.day_type_colors).
MARKER_OFFSET = 0.16
WITHIN_PERSON_MARKER = "o"
ACROSS_PEOPLE_MARKER = "D"
MARKER_SIZE = 9
OPEN_MARKER_SIZE = 5                    # fewer than MIN_USERS_PER_SERIES people: open, no interval
MARKER_EDGE_COLOR = "#333333"
INTERVAL_LINE_WIDTH = 2.0
INTERVAL_CAP_SIZE = 4.5
REFERENCE_LINE_COLOR = "#888888"        # the zero line (STYLE.md section 4, reference lines)
SEPARATOR_COLOR = "#DDDDDD"             # the light line between two strata
LEGEND_MARKER_COLOR = "#333333"         # the legend's markers are neutral: a panel's colour is its classification's
LEGEND_HEIGHT_FRACTION = 0.14           # the share of the figure's height kept under the panels for the legend
DIFFERENCE_AXIS_LABEL = ("Time 70-180 mg/dL (percentage points):\ndays without carbohydrate entries\n"
                         "minus days with carbohydrate entries")
STRATUM_AXIS_LABEL = "within-user TDD tercile"
WITHIN_PERSON_LABEL = "Within person: mean paired difference (95% confidence interval)"
ACROSS_PEOPLE_LABEL = "Across people: difference of the two across-user means"
ZERO_LABEL = "Zero"
FEW_USERS_LABEL = f"Fewer than {MIN_USERS_PER_SERIES} users (no interval)"


# Figures 8.5b and 8.5c (MC, 2026-12-17: the main figure "with people who are represented in both
# relevant groups so the curves have the same people", and one that "connects people with lines").
# Both are drawn for time in range and the strictest classification against the comparator.
CURVES_TABLE = "table_8_5f_time_in_range_by_tdd_decile_and_set_of_people.csv"
CURVES_FIGURE = "figure_8_5b_time_in_range_by_tdd_decile_same_people.png"
CONNECTED_FIGURE = "figure_8_5c_time_in_range_of_each_person_by_day_type.png"
CURVES_CLASSIFICATION = CLASSIFICATIONS[0][1]
# The second panel keeps a person who has at least this many days of each kind over all deciles.
CURVES_MINIMUM_DAYS_OF_EACH_KIND = 5
# The three sets of people the two curves are drawn on, one panel each: (name, panel heading).
OWN_PEOPLE = "each_line_on_its_own_people"
PEOPLE_WITH_BOTH_KINDS = "people_with_both_kinds_of_day"
SAME_PEOPLE_IN_EACH_DECILE = "same_people_in_each_decile"
SETS_OF_PEOPLE = (
    (OWN_PEOPLE, "Each line on its own people,\nevery day counted once"),
    (PEOPLE_WITH_BOTH_KINDS, f"People with at least {CURVES_MINIMUM_DAYS_OF_EACH_KIND} days of each kind,\nevery day counted once"),
    (SAME_PEOPLE_IN_EACH_DECILE, "The same people in each decile,\neach person counted once"),
)
CURVES_FIGURE_SIZE_INCHES = (13.0, 5.4)
CURVES_AXIS_LABEL = "within-user TDD decile (all eligible days)"
TIME_IN_RANGE_AXIS_LABEL = "Time 70-180 mg/dL (%)"
# Figure 8.5c: a person is drawn in a tercile with at least this many days of each kind there; a
# random sample of the people paired is drawn, with a fixed seed, and the mean is of all of them.
CONNECTED_MINIMUM_DAYS_OF_EACH_KIND = 3
CONNECTED_PEOPLE_DRAWN = 150
CONNECTED_SAMPLE_SEED = 20261217
CONNECTED_FIGURE_SIZE_INCHES = (13.0, 5.6)
CONNECTED_PERSON_COLOR = "#777777"
CONNECTED_PERSON_ALPHA = 0.22
CONNECTED_DAY_TYPE_LABELS = ("Days with\ncarbohydrate entries", "Days without\ncarbohydrate entries")
ONE_PERSON_LABEL = "One person (a random sample of the people paired)"
MEAN_OF_PEOPLE_LABEL = "Mean of all the people paired"
# Figure 8.5d (MC, 2026-12-17: "one with individual users connected together to see how they
# cluster"): a person's means in the three terciles joined by a line, one line per kind of day, for
# the people paired in every tercile. A number that stands for a person in the drawing only.
PERSON_NUMBER_COLUMN = "person_number"
PEOPLE_ACROSS_TERCILES_FIGURE = "figure_8_5d_time_in_range_of_each_person_across_tdd_terciles.png"
PEOPLE_IN_THEIR_OWN_COLOR = 14
PEOPLE_ACROSS_TERCILES_FIGURE_SIZE_INCHES = (13.0, 5.8)
WITH_ENTRIES_LINE_STYLE = "-"
WITHOUT_ENTRIES_LINE_STYLE = "--"
WITH_ENTRIES_LABEL = "Days with carbohydrate entries"
WITHOUT_ENTRIES_LABEL = "Days without carbohydrate entries"
OWN_COLOR_HEADING = "A random sample of people,\none colour per person"
MANY_PEOPLE_HEADING = "A larger random sample,\none colour per kind of day"
# Table 8.5g and Figure 8.5e (MC, 2026-12-18: "a paired analysis with panel 3"): the third panel of
# Figure 8.5b as a paired difference. In each decile the difference is taken within each person
# paired there and then averaged over those people. The people behind one decile's point are not
# the people behind the next, so the table and the figure also say how many of a decile's people
# are paired in that decile alone.
PAIRED_BY_DECILE_TABLE = "table_8_5g_paired_difference_by_tdd_decile.csv"
PAIRED_BY_DECILE_FIGURE = "figure_8_5e_paired_difference_by_tdd_decile.png"
# A person is paired in a decile with at least this many days of each kind there. One day is the
# rule of the third panel of Figure 8.5b and the setting whose people the lower panel counts;
# three days is the sensitivity setting, the minimum of Figure 8.5c.
PAIRED_BY_DECILE_MINIMUM_DAYS = (1, 3)
PAIRED_BY_DECILE_MARKERS = {1: "o", 3: "D"}
PAIRED_BY_DECILE_MARKER_OFFSETS = {1: -0.16, 3: 0.16}
TDD_DECILES = tuple(f"D{number:02d}" for number in range(1, 11))
# The row, and the position at the right of the figure, of every decile together with each person
# counted once: the person's days without carbohydrate entries in the deciles they are paired in,
# against their days with carbohydrate entries in the same deciles, each decile weighted by the
# person's days without carbohydrate entries there.
ALL_DECILES = "all_deciles_each_person_once"
ALL_DECILES_POSITION = len(TDD_DECILES) + 1.6
ALL_DECILES_TICK_LABEL = "All deciles,\neach user once"
PAIRED_BY_DECILE_FIGURE_SIZE_INCHES = (11.0, 9.0)
PAIRED_BY_DECILE_HEIGHT_RATIOS = (3, 2)
PAIRED_BY_DECILE_LEGEND_HEIGHT_FRACTION = 0.13
PAIRED_DIFFERENCE_LABEL = "Mean paired difference (95% confidence interval), at least {days} of each kind in the decile"
# The lower panel counts the people of the first minimum, drawn as round markers in the upper panel.
PEOPLE_PAIRED_AXIS_LABEL = "Users behind\nthe round markers"
ONE_DECILE_ONLY_LABEL = "Users paired in this decile only"
OTHER_DECILES_TOO_LABEL = "Users also paired in another decile"
OTHER_DECILES_TOO_ALPHA = 0.35
PEOPLE_BAR_WIDTH = 0.62

# ---------------------------------------------------------------------------------------------------
# Stage 1: the day-level frame
# ---------------------------------------------------------------------------------------------------

def read_day_level(spark=None, analysis_ready_table=ANALYSIS_READY_TABLE, csv_path=None):
    """Stage 1, the read: the analysis cohort's rows of the cohort table through the loader. With
    no Spark session the local snapshot is read, only the columns of COLUMNS_READ, and handed to
    the loader's pure half, which asserts the staged predicates and keeps the analysis cohort."""
    if csv_path is None and spark is None:
        csv_path = nma_snapshot_csv(analysis_ready_table)
        print(f"no Spark session; reading analysis-ready snapshot: {csv_path}")
    if csv_path is None:
        return load_nma_day_level(spark, analysis_ready_table)
    if not os.path.exists(csv_path):
        raise FileNotFoundError(
            f"analysis-ready CSV not found at {csv_path}. Run "
            "data_staging/export_nma_user_day_analysis_ready.py first, or pass --csv_path.")
    return prepare_nma_day_level(pd.read_csv(csv_path, usecols=COLUMNS_READ, low_memory=False))


def select_days(day_level, cohort):
    """Stage 1, the selection: the age cohort with the primary diagnosis groups, the comparator
    restriction of analysis 8.1, and only the columns the analysis works on."""
    days = restrict_nma_comparator(select_nma_cohort(day_level, cohort=cohort))
    return days[COLUMNS_ANALYZED]   # an age group no user is in gives an empty frame


# ---------------------------------------------------------------------------------------------------
# Stage 2: the strata
# ---------------------------------------------------------------------------------------------------

def label_strata(days, split):
    """Stage 2: {day type label: its days labeled with their stratum}, for the three
    classifications and the comparator. Each day's stratum is the one utils.strata._rank_strata
    gives it under the overall reference, so a day has the same stratum in every frame it is in.
    Two columns are added from the same within-user rank: the rank as a percent, for Table 8.5e,
    and its decile (D01 the lowest tenth of the person's days by TDD, D10 the highest), for the
    main-effect models."""
    labeled = {}
    for flag, label in FIGURE_ARMS:
        frame = _rank_strata(days, flag, reference=TDD_RANK_REFERENCE, split=split)
        frame[TDD_RANK_PERCENT_COLUMN] = 100.0 * frame[TDD_RANK_COLUMN]
        frame[TDD_DECILE_COLUMN] = tdd_decile(frame[TDD_RANK_COLUMN])
        labeled[label] = frame
    return labeled


def tdd_decile(within_user_rank):
    """The decile of a within-user rank between 0 and 1, as a label D01 to D10: a rank at or below
    one tenth is D01, above one tenth and at or below two tenths D02, and so on."""
    band = np.searchsorted(np.asarray(TDD_DECILE_CUTS), np.asarray(within_user_rank, dtype=float), side="left")
    return [f"D{number + 1:02d}" for number in band]


# ---------------------------------------------------------------------------------------------------
# Stage 3: Method A, the paired difference within person and stratum
# ---------------------------------------------------------------------------------------------------

def per_user_observations(days_of_one_kind, columns, kind):
    """One row per person and stratum: the mean of each column over the person's days of this kind
    in the stratum (`<column>__<kind>_mean`) and the number of those days that have a value
    (`<column>__<kind>_days`)."""
    grouped = days_of_one_kind.groupby([USER_COLUMN, STRATUM_COLUMN], observed=True)[list(columns)]
    means = grouped.mean().rename(columns={column: f"{column}__{kind}_mean" for column in columns})
    day_counts = grouped.count().rename(columns={column: f"{column}__{kind}_days" for column in columns})
    return means.join(day_counts)


def pair_day_types(no_carb_entry_days, carb_entry_days, columns):
    """Stage 3, the pairing: the per-user observations of the two kinds of day side by side, one
    row per person and stratum in which the person has days of both kinds. A person with days of
    one kind only in a stratum has no row for that stratum, and keeps their rows for the others."""
    columns = [column for column, _ in columns]
    without_entries = per_user_observations(no_carb_entry_days, columns, NO_CARB_ENTRY)
    with_entries = per_user_observations(carb_entry_days, columns, CARB_ENTRY)
    return without_entries.join(with_entries, how="inner")


def pairs_of_subgroup(pairs, stratum, column, minimum_days):
    """The rows of one stratum whose person has at least `minimum_days` days of each kind with a
    value of `column` there."""
    in_stratum = pairs[pairs.index.get_level_values(STRATUM_COLUMN) == stratum]
    enough = ((in_stratum[f"{column}__{NO_CARB_ENTRY}_days"] >= minimum_days)
              & (in_stratum[f"{column}__{CARB_ENTRY}_days"] >= minimum_days))
    return in_stratum[enough]


def paired_statistics(without_entries, with_entries, stats_module):
    """The paired statistics of one subgroup and endpoint from its per-user observations, the
    difference being days without carbohydrate entries minus days with them. The bundle is
    utils.statistics.paired_within_user (the statistic of the within-user tables of analyses 8.3
    and 8.4); the t interval of the mean and the Hodges-Lehmann estimate are those analysis 8.1
    reports for this contrast. A subgroup with fewer than MIN_USERS_PER_SERIES people keeps its
    means and its mean difference, and its intervals, medians, and tests are withheld."""
    row = {
        "n_users_paired": int(len(without_entries)),
        "small_subgroup": bool(len(without_entries) < MIN_USERS_PER_SERIES),
        "no_carb_entry_mean_paired_users": without_entries.mean() if len(without_entries) else np.nan,
        "carb_entry_mean_paired_users": with_entries.mean() if len(with_entries) else np.nan,
        "within_person_difference": (without_entries - with_entries).mean() if len(without_entries) else np.nan,
    }
    withheld = ["within_person_ci_lo", "within_person_ci_hi", "within_person_t_ci_lo", "within_person_t_ci_hi",
                "median_difference", "median_difference_ci_lo", "median_difference_ci_hi",
                "hl_median", "hl_ci_lo", "hl_ci_hi", "t_p", "wilcoxon_p", "shapiro_p"]
    row.update({name: np.nan for name in withheld})
    if row["small_subgroup"]:
        return row
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")   # a constant difference makes scipy warn; the result is a NaN p-value
        bundle = stats_module.paired_within_user(without_entries, with_entries)          # first minus second
        # compute_paired_statistics and hodges_lehmann_ci take the second minus the first
        summary = stats_module.compute_paired_statistics(with_entries, without_entries)
        hodges_lehmann = stats_module.hodges_lehmann_ci(with_entries, without_entries)
    assert bundle["n_pairs"] == row["n_users_paired"], "a per-user observation is missing on one side of a pair"
    assert np.isclose(bundle["mean_diff"], row["within_person_difference"]), "the sign convention is broken"
    row.update({
        "within_person_ci_lo": bundle["mean_diff_ci_lo"], "within_person_ci_hi": bundle["mean_diff_ci_hi"],
        "within_person_t_ci_lo": summary["diff_ci_low"], "within_person_t_ci_hi": summary["diff_ci_hi"],
        "median_difference": bundle["median_diff"],
        "median_difference_ci_lo": bundle["median_diff_ci_lo"], "median_difference_ci_hi": bundle["median_diff_ci_hi"],
        "hl_median": hodges_lehmann["hl"], "hl_ci_lo": hodges_lehmann["ci_low"], "hl_ci_hi": hodges_lehmann["ci_hi"],
        "t_p": bundle["t_p"], "wilcoxon_p": bundle["wilcoxon_p"], "shapiro_p": bundle["shapiro_p"],
    })
    return row


def within_person_rows(labeled, split, columns, stats_module=statistics):
    """Stage 3: one row per minimum number of days, classification, stratum, and column of
    `columns` ((column, label) pairs): the people paired, their days of each kind in the stratum,
    and the paired statistics. `labeled` is label_strata's result for `split`."""
    rows = []
    for _, classification in CLASSIFICATIONS:
        pairs = pair_day_types(labeled[classification], labeled[COMPARATOR_LABEL], columns)
        for minimum_days in MINIMUM_DAYS_OF_EACH_KIND:
            for stratum in STRATA_OF_SPLIT[split]:
                for column, label in columns:
                    kept = pairs_of_subgroup(pairs, stratum, column, minimum_days)
                    row = {"reference": TDD_RANK_REFERENCE, "split": split,
                           "minimum_days_of_each_kind": minimum_days, "classification": classification,
                           "stratum": stratum, "endpoint": column, "label": label,
                           "n_days_no_carb_entry": int(kept[f"{column}__{NO_CARB_ENTRY}_days"].sum()),
                           "n_days_carb_entry": int(kept[f"{column}__{CARB_ENTRY}_days"].sum())}
                    row.update(paired_statistics(kept[f"{column}__{NO_CARB_ENTRY}_mean"],
                                                 kept[f"{column}__{CARB_ENTRY}_mean"], stats_module))
                    rows.append(row)
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------------------------------
# Stage 4: the across-people difference of the rank table
# ---------------------------------------------------------------------------------------------------

def across_people_rows(days, split):
    """Stage 4: one row per classification, stratum, and endpoint: the classification's across-user
    mean and the comparator's, as utils.strata.table_rank_across_user writes them (Table 8.3d for
    the terciles, Table 12.3h for the binary split; each day type gated to the people with days in
    every stratum, one day type at a time), their people and days, and the first minus the second."""
    table = table_rank_across_user(days, TDD_RANK_REFERENCE, split)
    keys = ["endpoint", "stratum"]
    values = ["mean", "n_users", "n_days"]
    comparator = table.loc[table["classification"] == COMPARATOR_LABEL, keys + values].rename(
        columns={name: f"across_carb_entry_{name}" for name in values})
    rows = []
    for _, classification in CLASSIFICATIONS:
        of_classification = table.loc[table["classification"] == classification, keys + values].rename(
            columns={name: f"across_no_carb_entry_{name}" for name in values})
        side_by_side = of_classification.merge(comparator, on=keys, how="left", validate="one_to_one")
        side_by_side.insert(0, "classification", classification)
        rows.append(side_by_side)
    across = pd.concat(rows, ignore_index=True)
    across.insert(0, "split", split)
    across["across_people_difference"] = across["across_no_carb_entry_mean"] - across["across_carb_entry_mean"]
    return across


def set_side_by_side(within, across):
    """Table 8.5a: the across-people columns beside the within-person rows of the same split,
    classification, stratum, and endpoint (the same values for every minimum number of days), and
    the within-person difference as a share of the across-people difference."""
    keys = ["split", "classification", "stratum", "endpoint"]
    table = within.merge(across, on=keys, how="left", validate="many_to_one")
    assert table["across_no_carb_entry_n_users"].notna().all(), "a subgroup has no row in the rank table"
    nonzero = table["across_people_difference"].abs() > 0
    table["within_person_share_of_across_people_difference"] = (
        table["within_person_difference"] / table["across_people_difference"].where(nonzero))
    return table


# ---------------------------------------------------------------------------------------------------
# Stage 6: Method B, the day-level mixed models
# ---------------------------------------------------------------------------------------------------

def model_days(labeled, classification):
    """The day-level frame of one classification's models: its days without carbohydrate entries
    and the comparator's days, of the people who have a TDD rank, each day with its day type (the
    comparator the reference level), its stratum, and its decile. `labeled` is label_strata's result."""
    day_level = pd.concat([labeled[classification].assign(**{DAY_TYPE_COLUMN: NO_CARB_ENTRY}),
                           labeled[COMPARATOR_LABEL].assign(**{DAY_TYPE_COLUMN: CARB_ENTRY})], ignore_index=True)
    day_level[DAY_TYPE_COLUMN] = pd.Categorical(day_level[DAY_TYPE_COLUMN], categories=[CARB_ENTRY, NO_CARB_ENTRY])
    return day_level


def days_and_users_by_day_type(of_endpoint):
    """The people and days of each kind in a model's frame, as columns of a table row."""
    counts = {}
    for kind in (NO_CARB_ENTRY, CARB_ENTRY):
        of_kind = of_endpoint[of_endpoint[DAY_TYPE_COLUMN] == kind]
        counts[f"n_users_{kind}"] = int(of_kind[USER_COLUMN].nunique())
        counts[f"n_days_{kind}"] = int(len(of_kind))
    return counts


def main_effect_model_rows(labeled, stats_module=statistics):
    """Stage 6a, Table 8.5b: one row per classification, endpoint, and adjustment of
    TDD_ADJUSTMENTS. The model is outcome ~ day type + TDD band + (1 | user), or with no band,
    fitted by utils.statistics.fit_random_intercept on the same days whatever the adjustment;
    `coef_no_carb_entry_minus_carb_entry` is its day-type coefficient. `labeled` is label_strata's
    result for the tercile split. A model is attempted only when each day type has at least two
    people and the outcome varies; a model that is not attempted or fails is written with
    converged False."""
    rows = []
    for _, classification in CLASSIFICATIONS:
        day_level = model_days(labeled, classification)
        for endpoint, label in NMA_ENDPOINTS:
            columns = [USER_COLUMN, DAY_TYPE_COLUMN, STRATUM_COLUMN, TDD_DECILE_COLUMN, endpoint]
            of_endpoint = day_level[columns].dropna(subset=[endpoint])
            counts = days_and_users_by_day_type(of_endpoint)
            fittable = (min(counts[f"n_users_{NO_CARB_ENTRY}"], counts[f"n_users_{CARB_ENTRY}"]) >= 2
                        and of_endpoint[endpoint].nunique() >= 2)
            for adjustment, band_column in TDD_ADJUSTMENTS.items():
                row = {"reference": TDD_RANK_REFERENCE, "classification": classification, "endpoint": endpoint,
                       "label": label, "tdd_adjustment": adjustment, "converged": False,
                       "coef_no_carb_entry_minus_carb_entry": np.nan, "standard_error": np.nan,
                       "ci_lo": np.nan, "ci_hi": np.nan, "pvalue": np.nan,
                       "between_user_variance": np.nan, "residual_variance": np.nan,
                       "n_users_model": int(of_endpoint[USER_COLUMN].nunique()), "n_days_model": int(len(of_endpoint))}
                row.update(counts)
                if fittable:
                    factors = [DAY_TYPE_COLUMN] + ([band_column] if band_column else [])
                    try:
                        with warnings.catch_warnings():
                            warnings.simplefilter("ignore")
                            fit = stats_module.fit_random_intercept(of_endpoint, endpoint, factors=factors,
                                                                    user_col=USER_COLUMN)
                        row.update({"converged": True,
                                    "coef_no_carb_entry_minus_carb_entry": float(fit["params"][DAY_TYPE_TERM]),
                                    "standard_error": float(fit["bse"][DAY_TYPE_TERM]),
                                    "ci_lo": float(fit["ci_lo"][DAY_TYPE_TERM]), "ci_hi": float(fit["ci_hi"][DAY_TYPE_TERM]),
                                    "pvalue": float(fit["pvalues"][DAY_TYPE_TERM]),
                                    "between_user_variance": fit["user_variance"], "residual_variance": fit["scale"],
                                    "n_users_model": fit["n_users"], "n_days_model": fit["n_days"]})
                    except Exception as error:  # noqa: BLE001  (a degenerate slice does not abort the table)
                        print(f"  analysis 8.5 main-effect model failed for {classification} / {endpoint} / "
                              f"{adjustment}: {error}")
                else:
                    print(f"  analysis 8.5 main-effect model skipped (a day type with fewer than two people, or a "
                          f"constant outcome) for {classification} / {endpoint} / {adjustment}")
                rows.append(row)
    return pd.DataFrame(rows)


def fit_day_type_difference_by_person(of_endpoint, outcome, band_column):
    """outcome ~ day type + TDD band + (1 + day type | user) by statsmodels MixedLM, restricted
    maximum likelihood: a random intercept and a random day-type difference for each person, free
    to be correlated. utils.statistics.fit_random_intercept has no random slope, so statsmodels is
    called here (MC, 2026-12-17). The day type enters as NO_CARB_ENTRY_INDICATOR, and the lowest
    band is the reference. Returns the statsmodels result and the warnings raised while fitting."""
    from statsmodels.regression.mixed_linear_model import MixedLM

    indicator = (of_endpoint[DAY_TYPE_COLUMN] == NO_CARB_ENTRY).to_numpy(float)
    fixed = {"Intercept": np.ones(len(of_endpoint)), NO_CARB_ENTRY_INDICATOR: indicator}
    bands = of_endpoint[band_column].astype(object).to_numpy()
    for band in sorted(set(bands))[1:]:
        fixed[f"{band_column}[T.{band}]"] = (bands == band).astype(float)
    fixed = pd.DataFrame(fixed)
    by_person = fixed[["Intercept", NO_CARB_ENTRY_INDICATOR]]
    model = MixedLM(of_endpoint[outcome].to_numpy(float), fixed, groups=of_endpoint[USER_COLUMN].to_numpy(),
                    exog_re=by_person)
    with warnings.catch_warnings(record=True) as raised:
        warnings.simplefilter("always")
        result = model.fit(reml=True, method=RANDOM_SLOPE_OPTIMIZERS)
    return result, sorted({f"{warning.category.__name__}: {warning.message}" for warning in raised})


def random_slope_model_rows(labeled):
    """Stage 6c, Table 8.5d: one row per classification, endpoint of RANDOM_SLOPE_ENDPOINTS, and band
    of RANDOM_SLOPE_BANDS, on the days of Table 8.5b's models. `coef_no_carb_entry_minus_carb_entry`
    is the mean day-type difference over people, and `sd_of_the_difference_by_person` the standard
    deviation of the per-person difference around it. `converged` is statsmodels' own flag and
    `fit_warnings` the warnings it raised; a fit that raises an error is written with its message
    and no estimate. The specification is never changed to make a fit converge."""
    rows = []
    for _, classification in CLASSIFICATIONS:
        day_level = model_days(labeled, classification)
        for endpoint, label in NMA_ENDPOINTS:
            if endpoint not in RANDOM_SLOPE_ENDPOINTS:
                continue
            of_endpoint = day_level[[USER_COLUMN, DAY_TYPE_COLUMN, STRATUM_COLUMN, TDD_DECILE_COLUMN, endpoint]].dropna(
                subset=[endpoint])
            counts = days_and_users_by_day_type(of_endpoint)
            fittable = (min(counts[f"n_users_{NO_CARB_ENTRY}"], counts[f"n_users_{CARB_ENTRY}"]) >= 2
                        and of_endpoint[endpoint].nunique() >= 2)
            for band in RANDOM_SLOPE_BANDS:
                row = {"reference": TDD_RANK_REFERENCE, "classification": classification, "endpoint": endpoint,
                       "label": label, "tdd_adjustment": band, "fitted": False, "converged": False,
                       "coef_no_carb_entry_minus_carb_entry": np.nan, "standard_error": np.nan,
                       "ci_lo": np.nan, "ci_hi": np.nan, "pvalue": np.nan,
                       "sd_of_the_difference_by_person": np.nan, "sd_of_the_level_by_person": np.nan,
                       "correlation_of_level_and_difference": np.nan, "residual_variance": np.nan,
                       "n_users_model": int(of_endpoint[USER_COLUMN].nunique()), "n_days_model": int(len(of_endpoint)),
                       "fit_warnings": ""}
                row.update(counts)
                if not fittable:
                    row["fit_warnings"] = "not attempted: a day type with fewer than two people, or a constant outcome"
                    rows.append(row)
                    continue
                try:
                    result, raised = fit_day_type_difference_by_person(of_endpoint, endpoint, TDD_ADJUSTMENTS[band])
                except Exception as error:  # noqa: BLE001  (reported in the table, never hidden)
                    row["fit_warnings"] = f"failed: {type(error).__name__}: {error}"
                    print(f"  analysis 8.5 random-slope model failed for {classification} / {endpoint} / {band}: {error}")
                    rows.append(row)
                    continue
                covariance = np.asarray(result.cov_re, dtype=float)       # the level, then the day-type difference
                interval = result.conf_int().loc[NO_CARB_ENTRY_INDICATOR]
                sd_level, sd_difference = np.sqrt(max(covariance[0, 0], 0.0)), np.sqrt(max(covariance[1, 1], 0.0))
                row.update({
                    "fitted": True, "converged": bool(result.converged),
                    "coef_no_carb_entry_minus_carb_entry": float(result.fe_params[NO_CARB_ENTRY_INDICATOR]),
                    "standard_error": float(result.bse_fe[NO_CARB_ENTRY_INDICATOR]),
                    "ci_lo": float(interval[0]), "ci_hi": float(interval[1]),
                    "pvalue": float(result.pvalues[NO_CARB_ENTRY_INDICATOR]),
                    "sd_of_the_difference_by_person": float(sd_difference), "sd_of_the_level_by_person": float(sd_level),
                    "correlation_of_level_and_difference": (float(covariance[0, 1] / (sd_level * sd_difference))
                                                            if sd_level > 0 and sd_difference > 0 else np.nan),
                    "residual_variance": float(result.scale), "fit_warnings": " | ".join(raised)})
                if not result.converged:
                    print(f"  analysis 8.5 random-slope model did not converge for {classification} / {endpoint} / {band}")
                rows.append(row)
    return pd.DataFrame(rows)


def fit_day_type_by_stratum(day_level, outcome, strata, reference_stratum, stats_module=statistics):
    """outcome ~ day type x stratum + (1 | user), fitted by utils.statistics.fit_random_intercept
    with the comparator as the reference day type and `reference_stratum` as the reference
    stratum. The day-type coefficient (DAY_TYPE_TERM) is then days without carbohydrate entries
    minus days with them inside `reference_stratum`, with its own standard error."""
    frame = day_level[[USER_COLUMN, DAY_TYPE_COLUMN, STRATUM_COLUMN, outcome]].copy()
    frame[DAY_TYPE_COLUMN] = pd.Categorical(frame[DAY_TYPE_COLUMN], categories=[CARB_ENTRY, NO_CARB_ENTRY])
    frame[STRATUM_COLUMN] = pd.Categorical(
        frame[STRATUM_COLUMN], categories=[reference_stratum] + [s for s in strata if s != reference_stratum])
    return stats_module.fit_random_intercept(frame, outcome, factors=[DAY_TYPE_COLUMN, STRATUM_COLUMN],
                                             interaction=True, user_col=USER_COLUMN)


def interaction_model_rows(labeled, split, stats_module=statistics):
    """Stage 6b, Table 8.5c: one row per classification, endpoint, and stratum. The model is fitted on every
    day of the classification and of the comparator that has a stratum, with no minimum number of
    days, once with each stratum as the reference: `coef_no_carb_entry_minus_carb_entry` is the
    day-type difference inside the row's stratum, and the interaction columns are that difference
    minus the first stratum's (empty for the first stratum). A model is attempted only when every
    day type and stratum has at least two people and the outcome varies; otherwise the rows are
    written with converged False, as the other PLN-1008 mixed-model tables do."""
    strata = STRATA_OF_SPLIT[split]
    first_stratum = strata[0]
    rows = []
    for _, classification in CLASSIFICATIONS:
        day_level = model_days(labeled, classification)
        for endpoint, label in NMA_ENDPOINTS:
            of_endpoint = day_level[[USER_COLUMN, DAY_TYPE_COLUMN, STRATUM_COLUMN, endpoint]].dropna(subset=[endpoint])
            users = of_endpoint.groupby([DAY_TYPE_COLUMN, STRATUM_COLUMN], observed=True)[USER_COLUMN].nunique()
            day_counts = of_endpoint.groupby([DAY_TYPE_COLUMN, STRATUM_COLUMN], observed=True).size()
            fittable = (all(users.get((kind, stratum), 0) >= 2 for kind in (NO_CARB_ENTRY, CARB_ENTRY) for stratum in strata)
                        and of_endpoint[endpoint].nunique() >= 2)
            fits = {}
            if fittable:
                try:
                    with warnings.catch_warnings():
                        warnings.simplefilter("ignore")
                        fits = {stratum: fit_day_type_by_stratum(of_endpoint, endpoint, strata, stratum, stats_module)
                                for stratum in strata}
                except Exception as error:  # noqa: BLE001  (a degenerate slice does not abort the table)
                    print(f"  analysis 8.5 interaction model failed for {classification} / {endpoint}: {error}")
                    fits = {}
            else:
                print(f"  analysis 8.5 interaction model skipped (a day type and stratum with fewer than two people, "
                      f"or a constant outcome) for {classification} / {endpoint}")
            for stratum in strata:
                row = {"reference": TDD_RANK_REFERENCE, "split": split, "classification": classification,
                       "endpoint": endpoint, "label": label, "stratum": stratum, "converged": bool(fits),
                       "coef_no_carb_entry_minus_carb_entry": np.nan, "ci_lo": np.nan, "ci_hi": np.nan, "pvalue": np.nan,
                       "interaction_with_first_stratum_coef": np.nan, "interaction_ci_lo": np.nan,
                       "interaction_ci_hi": np.nan, "interaction_p": np.nan,
                       "n_users_no_carb_entry_in_stratum": int(users.get((NO_CARB_ENTRY, stratum), 0)),
                       "n_days_no_carb_entry_in_stratum": int(day_counts.get((NO_CARB_ENTRY, stratum), 0)),
                       "n_users_carb_entry_in_stratum": int(users.get((CARB_ENTRY, stratum), 0)),
                       "n_days_carb_entry_in_stratum": int(day_counts.get((CARB_ENTRY, stratum), 0)),
                       "n_users_model": int(of_endpoint[USER_COLUMN].nunique()), "n_days_model": int(len(of_endpoint))}
                if fits:
                    fit = fits[stratum]
                    row.update({"coef_no_carb_entry_minus_carb_entry": float(fit["params"][DAY_TYPE_TERM]),
                                "ci_lo": float(fit["ci_lo"][DAY_TYPE_TERM]), "ci_hi": float(fit["ci_hi"][DAY_TYPE_TERM]),
                                "pvalue": float(fit["pvalues"][DAY_TYPE_TERM]),
                                "n_users_model": fit["n_users"], "n_days_model": fit["n_days"]})
                    if stratum != first_stratum:
                        first_fit = fits[first_stratum]
                        term = f"{DAY_TYPE_TERM}:{STRATUM_COLUMN}[T.{stratum}]"
                        # hard check: the fits are one model written with different reference strata
                        rebuilt = float(first_fit["params"][DAY_TYPE_TERM] + first_fit["params"][term])
                        if abs(rebuilt - row["coef_no_carb_entry_minus_carb_entry"]) > REPARAMETERIZATION_TOLERANCE:
                            raise AssertionError(
                                f"analysis 8.5 interaction model, {classification} / {endpoint} / {stratum}: the fit with "
                                f"this stratum as the reference disagrees with the fit with {first_stratum} as the reference")
                        row.update({"interaction_with_first_stratum_coef": float(first_fit["params"][term]),
                                    "interaction_ci_lo": float(first_fit["ci_lo"][term]),
                                    "interaction_ci_hi": float(first_fit["ci_hi"][term]),
                                    "interaction_p": float(first_fit["pvalues"][term])})
                rows.append(row)
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------------------------------
# Stage 7: the figure
# ---------------------------------------------------------------------------------------------------

def draw_classification_panel(ax, rows, classification, strata):
    """One classification: for each stratum, the within-person mean paired difference as a round
    marker with its 95% confidence interval as a whisker, and beside it the across-people
    difference as a diamond, both read from the rows of Table 8.5a. A subgroup with fewer than
    MIN_USERS_PER_SERIES paired people is a small open marker with no interval. Returns whether
    such a marker was drawn."""
    color = day_type_colors(FIGURE_ENDPOINT)[classification]
    of_classification = rows[rows["classification"] == classification].set_index("stratum")
    drew_open_marker = False
    ax.axhline(0, color=REFERENCE_LINE_COLOR, lw=1.2, zorder=1)
    for position, stratum in enumerate(strata):
        row = of_classification.loc[stratum]
        difference = row["within_person_difference"]
        if pd.notna(difference) and not row["small_subgroup"]:
            below = difference - row["within_person_ci_lo"]
            above = row["within_person_ci_hi"] - difference
            ax.errorbar([position - MARKER_OFFSET], [difference], yerr=[[below], [above]], fmt=WITHIN_PERSON_MARKER,
                        color=color, ecolor=color, mec=MARKER_EDGE_COLOR, mew=0.8, ms=MARKER_SIZE,
                        lw=INTERVAL_LINE_WIDTH, capsize=INTERVAL_CAP_SIZE, capthick=INTERVAL_LINE_WIDTH, zorder=3)
        elif pd.notna(difference):
            ax.plot([position - MARKER_OFFSET], [difference], WITHIN_PERSON_MARKER, mfc="none", mec=color, mew=1.4,
                    ms=OPEN_MARKER_SIZE, zorder=3)
            drew_open_marker = True
        across = row["across_people_difference"]
        if pd.notna(across):
            enough_users = min(row["across_no_carb_entry_n_users"], row["across_carb_entry_n_users"]) >= MIN_USERS_PER_SERIES
            if enough_users:
                ax.plot([position + MARKER_OFFSET], [across], ACROSS_PEOPLE_MARKER, color=color, mec=MARKER_EDGE_COLOR,
                        mew=0.8, ms=MARKER_SIZE, zorder=3)
            else:
                ax.plot([position + MARKER_OFFSET], [across], ACROSS_PEOPLE_MARKER, mfc="none", mec=color, mew=1.4,
                        ms=OPEN_MARKER_SIZE, zorder=3)
                drew_open_marker = True
    for boundary in range(1, len(strata)):
        ax.axvline(boundary - 0.5, color=SEPARATOR_COLOR, lw=0.8, zorder=0)
    ax.set_xlim(-0.5, len(strata) - 0.5)
    ax.set_xticks(range(len(strata)))
    ax.set_xticklabels(strata, fontsize=TICK_FS)
    ax.tick_params(axis="x", length=0)
    ax.grid(axis="y", alpha=0.3)
    ax.set_xlabel(STRATUM_AXIS_LABEL, fontsize=LABEL_FS)
    ax.set_title(classification, fontsize=TITLE_FS)   # the panel's name; save_figure letters it
    return drew_open_marker


def make_time_in_range_figure(table):
    """Stage 7: Figure 8.5a from Table 8.5a: time in range, the tercile split, the primary minimum
    number of days; one panel per classification on a shared y axis. No title and no statistic is
    written in the image (STYLE.md section 4): the legend under the panels names the two markers,
    the zero line, and the open marker where one is drawn."""
    strata = STRATA_OF_SPLIT[FIGURE_SPLIT]
    rows = table[(table["endpoint"] == FIGURE_ENDPOINT) & (table["split"] == FIGURE_SPLIT)
                 & (table["minimum_days_of_each_kind"] == PRIMARY_MINIMUM_DAYS)]
    fig, axes = plt.subplots(1, len(CLASSIFICATIONS), figsize=FIGURE_SIZE_INCHES, sharey=True)
    drew_open_marker = False
    for ax, (_, classification) in zip(axes, CLASSIFICATIONS):
        drew_open_marker |= draw_classification_panel(ax, rows, classification, strata)
    axes[0].set_ylabel(DIFFERENCE_AXIS_LABEL, fontsize=LABEL_FS)
    entries = [
        Line2D([], [], marker=WITHIN_PERSON_MARKER, ls="none", color=LEGEND_MARKER_COLOR, ms=MARKER_SIZE,
               label=WITHIN_PERSON_LABEL),
        Line2D([], [], marker=ACROSS_PEOPLE_MARKER, ls="none", color=LEGEND_MARKER_COLOR, ms=MARKER_SIZE,
               label=ACROSS_PEOPLE_LABEL),
        Line2D([], [], color=REFERENCE_LINE_COLOR, lw=1.2, label=ZERO_LABEL),
    ]
    if drew_open_marker:
        entries.append(Line2D([], [], marker="o", ls="none", mfc="none", mec=LEGEND_MARKER_COLOR, mew=1.4,
                              ms=OPEN_MARKER_SIZE, label=FEW_USERS_LABEL))
    fig.tight_layout(rect=(0, LEGEND_HEIGHT_FRACTION, 1, 1))
    fig.legend(handles=entries, loc="lower center", bbox_to_anchor=(0.5, 0.0), ncol=2, fontsize=LEGEND_FS, frameon=False)
    return fig


# ---------------------------------------------------------------------------------------------------
# Stages 8 and 9: the two curves on the same people, and each person's two means joined by a line
# ---------------------------------------------------------------------------------------------------

def time_in_range_by_decile(labeled, classification=CURVES_CLASSIFICATION, endpoint=FIGURE_ENDPOINT):
    """Stage 8, the table: the mean of the endpoint in each within-user TDD decile for the days
    without carbohydrate entries and the days with them, on three sets of people.

      each line on its own people     every day of the day type, each day counted once: the way
                                      Figure 8.3e draws its lines (that figure centres its bins
                                      on the tens; these are the deciles of the same rank)
      people with both kinds of day   the same, keeping only a person who has at least
                                      CURVES_MINIMUM_DAYS_OF_EACH_KIND days of each kind
      same people in each decile      a person enters a decile only when they have days of both
                                      kinds in it; each person's mean of each kind is taken first,
                                      then the mean over people, so the two curves of a decile
                                      rest on exactly the same people, each counted once
    One row per set of people, day type, and decile, with the days and the people behind it."""
    frames = {NO_CARB_ENTRY: labeled[classification], CARB_ENTRY: labeled[COMPARATOR_LABEL]}
    frames = {kind: frame.dropna(subset=[endpoint]) for kind, frame in frames.items()}
    days_of_person = {kind: frame.groupby(USER_COLUMN).size() for kind, frame in frames.items()}
    enough = [days_of_person[kind][days_of_person[kind] >= CURVES_MINIMUM_DAYS_OF_EACH_KIND].index for kind in frames]
    people_with_both = enough[0].intersection(enough[1])

    per_person = {kind: frame.groupby([USER_COLUMN, TDD_DECILE_COLUMN], observed=True)[endpoint].agg(["mean", "size"])
                  for kind, frame in frames.items()}
    in_both = per_person[NO_CARB_ENTRY].join(per_person[CARB_ENTRY], how="inner", lsuffix=f"_{NO_CARB_ENTRY}", rsuffix=f"_{CARB_ENTRY}")

    rows = []
    for kind, frame in frames.items():
        for name, days in ((OWN_PEOPLE, frame), (PEOPLE_WITH_BOTH_KINDS, frame[frame[USER_COLUMN].isin(people_with_both)])):
            for decile, of_decile in days.groupby(TDD_DECILE_COLUMN, observed=True):
                rows.append({"set_of_people": name, "day_type": kind, "tdd_decile": decile, "mean": of_decile[endpoint].mean(),
                             "days": len(of_decile), "people": of_decile[USER_COLUMN].nunique()})
        for decile, of_decile in in_both.groupby(level=TDD_DECILE_COLUMN, observed=True):
            rows.append({"set_of_people": SAME_PEOPLE_IN_EACH_DECILE, "day_type": kind, "tdd_decile": decile,
                         "mean": of_decile[f"mean_{kind}"].mean(), "days": int(of_decile[f"size_{kind}"].sum()), "people": len(of_decile)})
    table = pd.DataFrame(rows, columns=["set_of_people", "day_type", "tdd_decile", "mean", "days", "people"])
    table.insert(0, "endpoint", endpoint)
    table.insert(1, "classification", classification)
    return table.sort_values(["set_of_people", "day_type", "tdd_decile"]).reset_index(drop=True)


def make_curves_figure(table):
    """Stage 8, the figure: Figure 8.5b from Table 8.5f, one panel per set of people on a shared y
    axis, the two day types as two lines over the within-user TDD deciles. A decile with fewer
    than MIN_USERS_PER_SERIES people behind a line is not drawn. No title and no statistic is
    written in the image; the panel heading names the set of people."""
    colors = day_type_colors(FIGURE_ENDPOINT)
    lines = ((NO_CARB_ENTRY, CURVES_CLASSIFICATION, colors[CURVES_CLASSIFICATION]), (CARB_ENTRY, COMPARATOR_LABEL, colors[COMPARATOR_LABEL]))
    deciles = [f"D{number:02d}" for number in range(1, 11)]
    fig, axes = plt.subplots(1, len(SETS_OF_PEOPLE), figsize=CURVES_FIGURE_SIZE_INCHES, sharey=True)
    for ax, (name, heading) in zip(axes, SETS_OF_PEOPLE):
        for kind, label, color in lines:
            rows = table[(table["set_of_people"] == name) & (table["day_type"] == kind) & (table["people"] >= MIN_USERS_PER_SERIES)]
            positions = [deciles.index(decile) + 1 for decile in rows["tdd_decile"]]
            ax.plot(positions, rows["mean"], marker="o", ms=6, lw=2.2, color=color, label=label)
        ax.set_title(heading, fontsize=LABEL_FS)
        ax.set_xticks(range(1, 11))
        ax.set_xlabel(CURVES_AXIS_LABEL, fontsize=LABEL_FS)
        ax.tick_params(labelsize=TICK_FS)
        ax.grid(axis="y", color="#000000", alpha=0.12, lw=0.5)
    axes[0].set_ylabel(TIME_IN_RANGE_AXIS_LABEL, fontsize=LABEL_FS)
    axes[0].legend(loc="lower left", fontsize=LEGEND_FS, frameon=False)
    fig.tight_layout()
    return fig


def means_of_paired_people(labeled, classification=CURVES_CLASSIFICATION, endpoint=FIGURE_ENDPOINT,
                           minimum_days=CONNECTED_MINIMUM_DAYS_OF_EACH_KIND):
    """Stage 9, the pairs: one row per person and tercile in which the person has at least
    `minimum_days` days of each kind, with the person's mean of the endpoint on each kind of day.
    The frame carries no column that names a person; it is drawn, never written."""
    pairs = pair_day_types(labeled[classification], labeled[COMPARATOR_LABEL], [(endpoint, "")])
    enough = (pairs[f"{endpoint}__{NO_CARB_ENTRY}_days"] >= minimum_days) & (pairs[f"{endpoint}__{CARB_ENTRY}_days"] >= minimum_days)
    pairs = pairs[enough].reset_index()
    # A person is known in the drawing by a number that says nothing about who they are.
    return pd.DataFrame({PERSON_NUMBER_COLUMN: pd.factorize(pairs[USER_COLUMN])[0],
                         STRATUM_COLUMN: pairs[STRATUM_COLUMN].astype(str),
                         CARB_ENTRY: pairs[f"{endpoint}__{CARB_ENTRY}_mean"], NO_CARB_ENTRY: pairs[f"{endpoint}__{NO_CARB_ENTRY}_mean"]})


def make_connected_people_figure(pairs):
    """Stage 9, the figure: Figure 8.5c, one panel per TDD tercile. Each thin line joins one
    person's mean time in range on their days with carbohydrate entries (left) to their mean on
    their days without (right), inside that tercile. At most CONNECTED_PEOPLE_DRAWN people are
    drawn, a random sample with a fixed seed; the bold line joins the means of all the people
    paired in the tercile. A tercile with fewer than MIN_USERS_PER_SERIES people is left empty."""
    strata = STRATA_OF_SPLIT[FIGURE_SPLIT]
    color = day_type_colors(FIGURE_ENDPOINT)[CURVES_CLASSIFICATION]
    fig, axes = plt.subplots(1, len(strata), figsize=CONNECTED_FIGURE_SIZE_INCHES, sharey=True)
    for ax, stratum in zip(axes, strata):
        of_stratum = pairs[pairs[STRATUM_COLUMN] == stratum]
        if len(of_stratum) >= MIN_USERS_PER_SERIES:
            drawn = of_stratum.sample(n=min(CONNECTED_PEOPLE_DRAWN, len(of_stratum)), random_state=CONNECTED_SAMPLE_SEED)
            for with_entries, without_entries in zip(drawn[CARB_ENTRY], drawn[NO_CARB_ENTRY]):
                ax.plot([0, 1], [with_entries, without_entries], color=CONNECTED_PERSON_COLOR, alpha=CONNECTED_PERSON_ALPHA, lw=0.8)
            ax.plot([0, 1], [of_stratum[CARB_ENTRY].mean(), of_stratum[NO_CARB_ENTRY].mean()], color=color, lw=3.2, marker="o", ms=9,
                    mec=MARKER_EDGE_COLOR)
        ax.set_title(f"{stratum} TDD tercile", fontsize=LABEL_FS)
        ax.set_xlim(-0.25, 1.25)
        ax.set_xticks([0, 1])
        ax.set_xticklabels(CONNECTED_DAY_TYPE_LABELS, fontsize=TICK_FS)
        ax.tick_params(axis="y", labelsize=TICK_FS)
        ax.grid(axis="y", color="#000000", alpha=0.12, lw=0.5)
    axes[0].set_ylabel(TIME_IN_RANGE_AXIS_LABEL, fontsize=LABEL_FS)
    axes[0].set_ylim(0, 100)
    entries = [Line2D([], [], color=CONNECTED_PERSON_COLOR, lw=1.2, label=ONE_PERSON_LABEL),
               Line2D([], [], color=color, lw=3.2, marker="o", ms=9, mec=MARKER_EDGE_COLOR, label=MEAN_OF_PEOPLE_LABEL)]
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    fig.legend(handles=entries, loc="lower center", bbox_to_anchor=(0.5, 0.0), ncol=2, fontsize=LEGEND_FS, frameon=False)
    return fig


def people_paired_in_every_tercile(pairs):
    """The rows of the people who are paired in all three terciles, one column of means per kind
    of day and tercile: index the person's number, columns (kind of day, tercile)."""
    strata = list(STRATA_OF_SPLIT[FIGURE_SPLIT])
    wide = pairs.pivot(index=PERSON_NUMBER_COLUMN, columns=STRATUM_COLUMN, values=[CARB_ENTRY, NO_CARB_ENTRY])
    wide = wide.reindex(columns=pd.MultiIndex.from_product([[CARB_ENTRY, NO_CARB_ENTRY], strata]))
    return wide.dropna()


def make_people_across_terciles_figure(pairs):
    """Figure 8.5d: on the axes of the main figure with the terciles for the deciles, a person's
    mean time in range in each TDD tercile joined by a line, a solid line for their days with
    carbohydrate entries and a dashed one for their days without. Only the people paired in every
    tercile are drawn. Left: PEOPLE_IN_THEIR_OWN_COLOR people, each in their own colour, so that a
    person's two lines can be seen to run together while people sit far apart. Right: up to
    CONNECTED_PEOPLE_DRAWN people, coloured by the kind of day, with the mean of all the people
    paired in every tercile in bold. Both samples are random with a fixed seed. Fewer than
    MIN_USERS_PER_SERIES such people leaves the figure empty."""
    strata = list(STRATA_OF_SPLIT[FIGURE_SPLIT])
    positions = list(range(len(strata)))
    colors = day_type_colors(FIGURE_ENDPOINT)
    kinds = ((CARB_ENTRY, WITH_ENTRIES_LINE_STYLE, colors[COMPARATOR_LABEL]), (NO_CARB_ENTRY, WITHOUT_ENTRIES_LINE_STYLE, colors[CURVES_CLASSIFICATION]))
    people = people_paired_in_every_tercile(pairs)
    fig, (own_color_axis, many_axis) = plt.subplots(1, 2, figsize=PEOPLE_ACROSS_TERCILES_FIGURE_SIZE_INCHES, sharey=True)
    if len(people) >= MIN_USERS_PER_SERIES:
        in_own_color = people.sample(n=min(PEOPLE_IN_THEIR_OWN_COLOR, len(people)), random_state=CONNECTED_SAMPLE_SEED)
        palette = plt.get_cmap("tab20")
        for number, (_, person) in enumerate(in_own_color.iterrows()):
            for kind, line_style, _ in kinds:
                own_color_axis.plot(positions, person[kind].to_numpy(), line_style, color=palette(number % 20), lw=1.9, marker="o", ms=4.5)
        many = people.sample(n=min(CONNECTED_PEOPLE_DRAWN, len(people)), random_state=CONNECTED_SAMPLE_SEED)
        for kind, line_style, color in kinds:
            for _, person in many.iterrows():
                many_axis.plot(positions, person[kind].to_numpy(), line_style, color=color, alpha=0.20, lw=0.8)
        for kind, line_style, color in kinds:
            many_axis.plot(positions, people[kind].mean().to_numpy(), line_style, color=color, lw=3.4, marker="o", ms=9, mec=MARKER_EDGE_COLOR)
    for ax, heading in ((own_color_axis, OWN_COLOR_HEADING), (many_axis, MANY_PEOPLE_HEADING)):
        ax.set_title(heading, fontsize=LABEL_FS)
        ax.set_xlim(-0.3, len(strata) - 0.7)
        ax.set_xticks(positions)
        ax.set_xticklabels(strata, fontsize=TICK_FS)
        ax.set_xlabel(STRATUM_AXIS_LABEL, fontsize=LABEL_FS)
        ax.tick_params(axis="y", labelsize=TICK_FS)
        ax.grid(axis="y", color="#000000", alpha=0.12, lw=0.5)
    own_color_axis.set_ylabel(TIME_IN_RANGE_AXIS_LABEL, fontsize=LABEL_FS)
    own_color_axis.set_ylim(0, 100)
    entries = [Line2D([], [], color=LEGEND_MARKER_COLOR, ls=WITH_ENTRIES_LINE_STYLE, lw=2.0, label=WITH_ENTRIES_LABEL),
               Line2D([], [], color=LEGEND_MARKER_COLOR, ls=WITHOUT_ENTRIES_LINE_STYLE, lw=2.0, label=WITHOUT_ENTRIES_LABEL),
               Line2D([], [], color=LEGEND_MARKER_COLOR, lw=3.4, marker="o", ms=9, mec=MARKER_EDGE_COLOR, label=MEAN_OF_PEOPLE_LABEL)]
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    fig.legend(handles=entries, loc="lower center", bbox_to_anchor=(0.5, 0.0), ncol=3, fontsize=LEGEND_FS, frameon=False)
    return fig


# ---------------------------------------------------------------------------------------------------
# Stage 10: the paired difference inside each decile
# ---------------------------------------------------------------------------------------------------

def paired_difference_by_decile(labeled, classification=CURVES_CLASSIFICATION, endpoint=FIGURE_ENDPOINT,
                                minimum_days_settings=PAIRED_BY_DECILE_MINIMUM_DAYS, stats_module=statistics):
    """Stage 10, the table: the third panel of Figure 8.5b as a paired difference. Reads the days
    without carbohydrate entries of the classification and the days with carbohydrate entries, each
    labeled with its within-user TDD decile.

    A person is paired in a decile when they have at least the minimum number of days of each kind
    in it. Their difference there is their mean on the days without carbohydrate entries minus
    their mean on the days with them, and the decile's row holds the paired statistics of those
    differences over its people (paired_statistics, the statistics of Table 8.5a). A person enters
    each decile on its own, so a decile's people are not the next decile's:
    `n_users_paired_in_this_decile_only` counts the people of the row who are paired in no other.

    The row ALL_DECILES counts each person once. The person's mean on each kind of day is taken
    over the deciles they are paired in, each decile weighted by the person's days without
    carbohydrate entries there, so the person's days without carbohydrate entries are set against
    their days with carbohydrate entries of the same deciles. In that row
    `n_users_paired_in_this_decile_only` counts the people paired in one decile only.

    One row per minimum number of days and decile, and one for every decile together. No column
    names a person."""
    frames = {NO_CARB_ENTRY: labeled[classification], CARB_ENTRY: labeled[COMPARATOR_LABEL]}
    per_person = {kind: frame.dropna(subset=[endpoint]).groupby([USER_COLUMN, TDD_DECILE_COLUMN], observed=True)[endpoint].agg(["mean", "size"])
                  for kind, frame in frames.items()}
    in_both = per_person[NO_CARB_ENTRY].join(per_person[CARB_ENTRY], how="inner", lsuffix=f"_{NO_CARB_ENTRY}", rsuffix=f"_{CARB_ENTRY}")
    mean_without, mean_with = f"mean_{NO_CARB_ENTRY}", f"mean_{CARB_ENTRY}"
    days_without, days_with = f"size_{NO_CARB_ENTRY}", f"size_{CARB_ENTRY}"

    rows = []
    for minimum_days in minimum_days_settings:
        paired = in_both[(in_both[days_without] >= minimum_days) & (in_both[days_with] >= minimum_days)]
        person_of_row = paired.index.get_level_values(USER_COLUMN)
        decile_of_row = paired.index.get_level_values(TDD_DECILE_COLUMN)
        deciles_of_person = paired.groupby(level=USER_COLUMN).size()
        in_one_decile_only = person_of_row.map(deciles_of_person).to_numpy() == 1

        def row_of(decile, of_rows, in_this_decile_only, without_entries, with_entries):
            row = {"endpoint": endpoint, "classification": classification, "minimum_days_of_each_kind": minimum_days,
                   "tdd_decile": decile, "n_users_paired_in_this_decile_only": int(in_this_decile_only),
                   "n_days_no_carb_entry": int(of_rows[days_without].sum()), "n_days_carb_entry": int(of_rows[days_with].sum())}
            row.update(paired_statistics(without_entries, with_entries, stats_module))
            return row

        for decile in TDD_DECILES:
            in_decile = decile_of_row == decile
            of_decile = paired[in_decile]
            rows.append(row_of(decile, of_decile, (in_decile & in_one_decile_only).sum(),
                               of_decile[mean_without].droplevel(TDD_DECILE_COLUMN), of_decile[mean_with].droplevel(TDD_DECILE_COLUMN)))

        # every decile together: each person once, their deciles weighted by their days without carbohydrate entries
        weighted = pd.DataFrame({"without_entries": paired[mean_without] * paired[days_without],
                                 "with_entries": paired[mean_with] * paired[days_without],
                                 "weight": paired[days_without]}).groupby(level=USER_COLUMN).sum()
        rows.append(row_of(ALL_DECILES, paired, (deciles_of_person == 1).sum(),
                           weighted["without_entries"] / weighted["weight"], weighted["with_entries"] / weighted["weight"]))
    return pd.DataFrame(rows)


def make_paired_by_decile_figure(table):
    """Stage 10, the figure: Figure 8.5e from Table 8.5g, two panels on one x axis: the deciles, and
    at the right every decile together with each person counted once.

    Upper panel: the mean paired difference with its 95% confidence interval as a whisker, a round
    marker for the people with at least one day of each kind in the decile and a diamond for those
    with at least three. A point with fewer than MIN_USERS_PER_SERIES people is a small open marker
    with no interval. Lower panel: the people behind the round markers, as a bar in two parts, those
    paired in that decile only and those also paired in another. No title and no statistic is
    written in the image; the legend under the panels names the markers and the parts of a bar."""
    color = day_type_colors(FIGURE_ENDPOINT)[CURVES_CLASSIFICATION]
    position_of = {decile: float(number) for number, decile in enumerate(TDD_DECILES, start=1)}
    position_of[ALL_DECILES] = ALL_DECILES_POSITION
    fig, (difference_axis, people_axis) = plt.subplots(2, 1, figsize=PAIRED_BY_DECILE_FIGURE_SIZE_INCHES, sharex=True,
                                                       gridspec_kw={"height_ratios": PAIRED_BY_DECILE_HEIGHT_RATIOS})
    difference_axis.axhline(0, color=REFERENCE_LINE_COLOR, lw=1.2, zorder=1)
    drew_open_marker = False
    for minimum_days in PAIRED_BY_DECILE_MINIMUM_DAYS:
        marker, offset = PAIRED_BY_DECILE_MARKERS[minimum_days], PAIRED_BY_DECILE_MARKER_OFFSETS[minimum_days]
        for _, row in table[table["minimum_days_of_each_kind"] == minimum_days].iterrows():
            difference = row["within_person_difference"]
            if pd.isna(difference):
                continue
            position = position_of[row["tdd_decile"]] + offset
            if row["small_subgroup"]:
                difference_axis.plot([position], [difference], marker, mfc="none", mec=color, mew=1.4, ms=OPEN_MARKER_SIZE, zorder=3)
                drew_open_marker = True
            else:
                below, above = difference - row["within_person_ci_lo"], row["within_person_ci_hi"] - difference
                difference_axis.errorbar([position], [difference], yerr=[[below], [above]], fmt=marker, color=color, ecolor=color,
                                         mec=MARKER_EDGE_COLOR, mew=0.8, ms=MARKER_SIZE, lw=INTERVAL_LINE_WIDTH,
                                         capsize=INTERVAL_CAP_SIZE, capthick=INTERVAL_LINE_WIDTH, zorder=3)
    difference_axis.set_ylabel(DIFFERENCE_AXIS_LABEL, fontsize=LABEL_FS)

    counted = table[table["minimum_days_of_each_kind"] == PAIRED_BY_DECILE_MINIMUM_DAYS[0]]
    positions = [position_of[decile] for decile in counted["tdd_decile"]]
    one_decile_only = counted["n_users_paired_in_this_decile_only"].to_numpy()
    other_deciles_too = counted["n_users_paired"].to_numpy() - one_decile_only
    people_axis.bar(positions, one_decile_only, width=PEOPLE_BAR_WIDTH, color=color, edgecolor=MARKER_EDGE_COLOR, linewidth=0.6, zorder=2)
    people_axis.bar(positions, other_deciles_too, bottom=one_decile_only, width=PEOPLE_BAR_WIDTH, color=color,
                    alpha=OTHER_DECILES_TOO_ALPHA, edgecolor=MARKER_EDGE_COLOR, linewidth=0.6, zorder=2)
    people_axis.set_ylabel(PEOPLE_PAIRED_AXIS_LABEL, fontsize=LABEL_FS)
    people_axis.set_xlabel(CURVES_AXIS_LABEL, fontsize=LABEL_FS)
    people_axis.set_xticks(list(range(1, len(TDD_DECILES) + 1)) + [ALL_DECILES_POSITION])
    people_axis.set_xticklabels([str(number) for number in range(1, len(TDD_DECILES) + 1)] + [ALL_DECILES_TICK_LABEL], fontsize=TICK_FS)
    people_axis.set_xlim(0.4, ALL_DECILES_POSITION + 0.7)
    for ax in (difference_axis, people_axis):
        ax.axvline((len(TDD_DECILES) + ALL_DECILES_POSITION) / 2, color=SEPARATOR_COLOR, lw=0.8, zorder=0)
        ax.tick_params(axis="y", labelsize=TICK_FS)
        ax.grid(axis="y", color="#000000", alpha=0.12, lw=0.5)

    entries = [Line2D([], [], marker=PAIRED_BY_DECILE_MARKERS[minimum_days], ls="none", color=LEGEND_MARKER_COLOR, ms=MARKER_SIZE,
                      label=PAIRED_DIFFERENCE_LABEL.format(days="1 day" if minimum_days == 1 else f"{minimum_days} days"))
               for minimum_days in PAIRED_BY_DECILE_MINIMUM_DAYS]
    entries.append(Line2D([], [], color=REFERENCE_LINE_COLOR, lw=1.2, label=ZERO_LABEL))
    if drew_open_marker:
        entries.append(Line2D([], [], marker="o", ls="none", mfc="none", mec=LEGEND_MARKER_COLOR, mew=1.4, ms=OPEN_MARKER_SIZE,
                              label=FEW_USERS_LABEL))
    entries += [Patch(facecolor=color, edgecolor=MARKER_EDGE_COLOR, linewidth=0.6, label=ONE_DECILE_ONLY_LABEL),
                Patch(facecolor=color, alpha=OTHER_DECILES_TOO_ALPHA, edgecolor=MARKER_EDGE_COLOR, linewidth=0.6, label=OTHER_DECILES_TOO_LABEL)]
    fig.tight_layout(rect=(0, PAIRED_BY_DECILE_LEGEND_HEIGHT_FRACTION, 1, 1))
    fig.legend(handles=entries, loc="lower center", bbox_to_anchor=(0.5, 0.0), ncol=1, fontsize=LEGEND_FS, frameon=False)
    return fig


def write_same_people_figures(days, output_dir):
    """Stages 8 to 10 for one age cohort: Tables 8.5f and 8.5g and Figures 8.5b, 8.5c, 8.5d, and
    8.5e, from the tercile labels (which carry each day's decile)."""
    labeled = label_strata(days, FIGURE_SPLIT)
    curves = time_in_range_by_decile(labeled)
    write_table(curves, os.path.join(output_dir, CURVES_TABLE))
    paired_by_decile = paired_difference_by_decile(labeled)
    write_table(paired_by_decile, os.path.join(output_dir, PAIRED_BY_DECILE_TABLE))
    pairs = means_of_paired_people(labeled)
    for make_figure, source, name in ((make_curves_figure, curves, CURVES_FIGURE),
                                      (make_paired_by_decile_figure, paired_by_decile, PAIRED_BY_DECILE_FIGURE),
                                      (make_connected_people_figure, pairs, CONNECTED_FIGURE),
                                      (make_people_across_terciles_figure, pairs, PEOPLE_ACROSS_TERCILES_FIGURE)):
        fig = make_figure(source)
        save_figure(fig, os.path.join(output_dir, name))
        plt.close(fig)
    return curves


# ---------------------------------------------------------------------------------------------------
# The run
# ---------------------------------------------------------------------------------------------------

def write_table(table, path):
    """Write a table of aggregates; a column that names a person is refused."""
    named = [column for column in table.columns if column in IDENTIFIER_COLUMNS]
    assert not named, f"{os.path.basename(path)}: column(s) {named} name a person and are not written"
    table.to_csv(path, index=False)


def run(spark=None, analysis_ready_table=ANALYSIS_READY_TABLE, output_dir=None, cohort="all", csv_path=None,
        day_level=None, random_slope=True, same_people_figures_only=False):
    """Analysis 8.5 for one age cohort; the tables and the figure under
    outputs/nma/analysis_8_5/<cohort>/, which the run clears first. `day_level` is the loader's
    frame when the caller has already read it (main reads it once for every cohort).
    `random_slope=False` leaves out the models of Table 8.5d, which take most of the run's time.
    `same_people_figures_only=True` writes Tables 8.5f and 8.5g and Figures 8.5b, 8.5c, 8.5d, and
    8.5e only, into the folder as it stands, and leaves every other output of an earlier run in place."""
    if output_dir is None:
        output_dir = os.path.join(analysis_dir(), "outputs", "nma", OUTPUT_FOLDER, cohort)
    if not same_people_figures_only:
        shutil.rmtree(output_dir, ignore_errors=True)
    if day_level is None:
        day_level = read_day_level(spark, analysis_ready_table, csv_path)

    # 1. the cohort's days: the age cohort, the primary diagnosis groups, the comparator restriction
    days = select_days(day_level, cohort)
    if days.empty:   # an age group no user is in (age unknown, in the synthetic data) writes nothing
        print(f"analysis 8.5 ({cohort}): no user-days in this age group, nothing written")
        return None
    os.makedirs(output_dir, exist_ok=same_people_figures_only)
    if same_people_figures_only:
        # 8 to 10 alone: the two curves on the same people, each person's two means joined by a line, and the paired difference by decile
        curves = write_same_people_figures(days, output_dir)
        print(f"wrote analysis 8.5 ({cohort}): Tables 8.5f and 8.5g and Figures 8.5b, 8.5c, 8.5d, and 8.5e to {output_dir}")
        return curves

    within_and_across, interaction_model, tdd_of_paired_days = [], [], []
    main_effect_model = random_slope_model = None
    for split in STRATA_OF_SPLIT:
        # 2. every day of each classification and of the comparator, labeled with its stratum
        labeled = label_strata(days, split)
        # 3 and 4. the paired differences within person, and the rank table's across-people difference beside them
        within_and_across.append(set_side_by_side(within_person_rows(labeled, split, NMA_ENDPOINTS),
                                                  across_people_rows(days, split)))
        # 5. how far the paired days of a stratum still differ in total daily insulin
        tdd_of_paired_days.append(within_person_rows(labeled, split, TDD_COLUMNS))
        # 6b. the interaction model: the day-type difference inside each stratum
        interaction_model.append(interaction_model_rows(labeled, split))
        if split == "tercile":
            # 6a. the main-effect models: the day-type difference with and without the TDD band
            main_effect_model = main_effect_model_rows(labeled)
            # 6c. the same model with a day-type difference that varies by person (statsmodels; slow)
            if random_slope:
                random_slope_model = random_slope_model_rows(labeled)
        print(f"analysis 8.5 ({cohort}): {split} split done")
    within_and_across = pd.concat(within_and_across, ignore_index=True)
    tables = {WITHIN_AND_ACROSS_TABLE: within_and_across,
              MAIN_EFFECT_MODEL_TABLE: main_effect_model,
              INTERACTION_MODEL_TABLE: pd.concat(interaction_model, ignore_index=True),
              RANDOM_SLOPE_MODEL_TABLE: random_slope_model,
              TDD_OF_PAIRED_DAYS_TABLE: pd.concat(tdd_of_paired_days, ignore_index=True)}
    written = [name for name, table in tables.items() if table is not None]
    for name in written:
        write_table(tables[name], os.path.join(output_dir, name))

    # 7. the figure draws the frame Table 8.5a was just written from
    fig = make_time_in_range_figure(within_and_across)
    save_figure(fig, os.path.join(output_dir, TIME_IN_RANGE_FIGURE))
    plt.close(fig)
    # 8 to 10. the two curves on the same people, each person's two means joined by a line, and the paired difference by decile
    write_same_people_figures(days, output_dir)
    print(f"wrote analysis 8.5 ({cohort}): {len(written) + 2} tables and five figures to {output_dir}")
    return within_and_across


def main(spark=None, analysis_ready_table=ANALYSIS_READY_TABLE, csv_path=None, random_slope=True, same_people_figures_only=False):
    """Every age group of NMA_AGE_COHORTS, each into its own folder, from one read of the cohort table."""
    day_level = read_day_level(spark, analysis_ready_table, csv_path)
    for cohort in NMA_AGE_COHORTS:
        run(spark, analysis_ready_table, output_dir=None, cohort=cohort, csv_path=csv_path, day_level=day_level,
            random_slope=random_slope, same_people_figures_only=same_people_figures_only)


if __name__ == "__main__":
    _parser = argparse.ArgumentParser()
    _parser.add_argument("--analysis_ready_table", default=ANALYSIS_READY_TABLE)
    _parser.add_argument("--csv_path", default=None,
                         help="analysis-ready CSV snapshot (run without Spark); defaults to "
                              "outputs/nma/<table-name>.csv.gz when no Spark session is present")
    _parser.add_argument("--output_dir", default=None)
    _parser.add_argument("--cohort", default=None, choices=list(NMA_AGE_COHORTS))
    _parser.add_argument("--skip-random-slope", dest="random_slope", action="store_false",
                         help="leave out Table 8.5d, the statsmodels models whose day-type difference varies by "
                              "person, which take most of the run's time")
    _parser.add_argument("--same-people-figures-only", dest="same_people_figures_only", action="store_true",
                         help="write Tables 8.5f and 8.5g and Figures 8.5b, 8.5c, 8.5d, and 8.5e only, leaving the other outputs of an earlier run in place")
    _args, _ = _parser.parse_known_args()

    try:
        _spark = spark  # type: ignore[name-defined]  # noqa: F821
    except NameError:
        _spark = None

    if _args.cohort is None:
        main(_spark, _args.analysis_ready_table, csv_path=_args.csv_path, random_slope=_args.random_slope,
             same_people_figures_only=_args.same_people_figures_only)
    else:
        run(_spark, _args.analysis_ready_table, _args.output_dir, cohort=_args.cohort, csv_path=_args.csv_path,
            random_slope=_args.random_slope, same_people_figures_only=_args.same_people_figures_only)
