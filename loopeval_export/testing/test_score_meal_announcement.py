"""Offline checks for the meal-announcement scoring (no LoopEval run, invented people only).

pytest-free (run_all_tests.py convention): assertions run from __main__. Pins: the nearest-day
matching; the daily insulin of each source of a trace; the glucose disturbance summing rises
only; the kinds of day read from nma_days.csv; a whole invented person scored from an invented
bundle folder and two invented traces, with the first day lost to the burn-in; a person with
too few days of a kind keeping their days in the day table while being left out of the
person-level predictions; the matched predictions using the days nearest on the insulin of the
right source; and the partial correlation removing a level shared by both sides.

Run locally:
    /Users/mconn/miniconda3/envs/tidepool-data-science-simulator-dev/bin/python \
        loopeval_export/testing/test_score_meal_announcement.py
"""
import json
import os
import sys
import tempfile

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.abspath(os.path.join(HERE, ".."))
sys.path.insert(0, PROJECT)

import score_meal_announcement as scorer   # noqa: E402

INVENTED_ALIAS = "invented_person"
FIRST_DAY = pd.Timestamp("2024-01-01", tz="UTC")
SAMPLES_PER_DAY = 288
# The glucose added by each replay to the record, so each source's outcomes can be told apart.
ANNOUNCED_SHIFT_MGDL = 1.0
UNANNOUNCED_SHIFT_MGDL = 60.0


def _timestamp(time):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_invented_person(bundle_folder, replay_folder, kinds_of_days):
    """An invented person whose record sits at 150 mg/dL all day, with one unit of recorded insulin an hour.

    `kinds_of_days` is the kind of each successive day of the window. The announced replay sits
    1 mg/dL above the record and the unannounced replay 60 mg/dL above it (so above 180), and
    the unannounced replay delivers half the insulin.
    """
    person_folder = os.path.join(bundle_folder, INVENTED_ALIAS)
    os.makedirs(person_folder)
    os.makedirs(os.path.join(replay_folder, "traces"), exist_ok=True)
    times = [FIRST_DAY + pd.Timedelta(minutes=5 * step) for step in range(SAMPLES_PER_DAY * len(kinds_of_days))]

    # A person folder is recognized by its manifest; the scoring reads nothing from it.
    with open(os.path.join(person_folder, "_export_manifest.json"), "w") as manifest_file:
        json.dump({}, manifest_file)
    with open(os.path.join(person_folder, "glucose.json"), "w") as glucose_file:
        json.dump([{"startDate": _timestamp(time), "quantity": 150.0} for time in times], glucose_file)

    day_rows = []
    for offset, kind in enumerate(kinds_of_days):
        day_rows.append({"day": (FIRST_DAY + pd.Timedelta(days=offset)).strftime("%Y-%m-%d"), "is_replayable": True,
                         scorer.NO_ANNOUNCEMENT_COLUMN: kind == scorer.NO_ANNOUNCEMENT,
                         scorer.CARB_ENTRY_COLUMN: kind == scorer.CARB_ENTRY,
                         "carb_entry_count": 2 if kind == scorer.CARB_ENTRY else 0,
                         "carb_grams_total": 80.0 if kind == scorer.CARB_ENTRY else 0.0,
                         "manual_bolus_count": 1 if kind == scorer.OTHER_DAY else 0})
    pd.DataFrame(day_rows).to_csv(os.path.join(person_folder, "nma_days.csv"), index=False)

    hours = times[::12]
    for arm, shift, replay_units in [("announced", ANNOUNCED_SHIFT_MGDL, 1.0), ("unannounced", UNANNOUNCED_SHIFT_MGDL, 0.5)]:
        trace = {"counter": [{"t": _timestamp(time), "bg": 150.0 + shift} for time in times],
                 "predictions": [{"t": _timestamp(time), "candidateICE": 2.0, "isf": 50.0} for time in times],
                 "delivery": [{"t": _timestamp(time), "source": "field", "amountU": 1.0} for time in hours]
                             + [{"t": _timestamp(time), "source": "candidate", "amountU": replay_units} for time in hours]}
        with open(os.path.join(replay_folder, "traces", f"{INVENTED_ALIAS}__{arm}.json"), "w") as trace_file:
            json.dump(trace, trace_file)
    return person_folder


def test_nearest_days_takes_the_closest_positions_and_no_more_than_there_are():
    matches = scorer.nearest_days([10.0, 31.0], [30.0, 11.0, 9.5, 50.0], 2)
    assert matches.tolist() == [[2, 1], [0, 3]]
    assert scorer.nearest_days([10.0], [30.0, 11.0], 3).shape == (1, 2)


def test_units_by_day_sums_one_source_within_each_day():
    delivery = pd.DataFrame({"time": pd.to_datetime(["2024-01-01T01:00Z", "2024-01-01T23:00Z", "2024-01-02T00:30Z", "2024-01-01T02:00Z"], utc=True),
                             "source": ["field", "field", "field", "candidate"], "amountU": [1.0, 2.0, 4.0, 8.0]})
    assert scorer.units_by_day(delivery, "field").to_dict() == {"2024-01-01": 3.0, "2024-01-02": 4.0}
    assert scorer.units_by_day(delivery, "candidate").to_dict() == {"2024-01-01": 8.0}


def test_glucose_disturbance_sums_the_rises_only_in_units_of_insulin():
    decisions = pd.DataFrame({"time": pd.to_datetime(["2024-01-01T01:00Z", "2024-01-01T02:00Z", "2024-01-01T03:00Z"], utc=True),
                              "candidateICE": [10.0, -40.0, 5.0], "isf": [50.0, 50.0, 25.0]})
    assert np.isclose(scorer.glucose_disturbance_by_day(decisions)["2024-01-01"], 10.0 / 50.0 + 5.0 / 25.0)


def test_a_person_is_scored_from_an_invented_bundle_and_two_traces():
    kinds = [scorer.NO_ANNOUNCEMENT] + [scorer.NO_ANNOUNCEMENT] * 5 + [scorer.CARB_ENTRY] * 5 + [scorer.OTHER_DAY]
    with tempfile.TemporaryDirectory() as folder:
        person_folder = _write_invented_person(os.path.join(folder, "bundle"), os.path.join(folder, "replays"), kinds)
        days, reason = scorer.score_days_of_person(INVENTED_ALIAS, person_folder, os.path.join(folder, "replays"))
    assert reason == ""
    # The first day falls inside the burn-in and is not scored.
    assert FIRST_DAY.strftime("%Y-%m-%d") not in set(days["day"])
    assert days["kind"].value_counts().to_dict() == {scorer.NO_ANNOUNCEMENT: 5, scorer.CARB_ENTRY: 5, scorer.OTHER_DAY: 1}
    assert (days["recorded_percent_time_in_range_70_180"] == 100.0).all()
    assert (days["announced_percent_time_in_range_70_180"] == 100.0).all()
    assert (days["unannounced_percent_time_in_range_70_180"] == 0.0).all()
    assert np.allclose(days["unannounced_mean_glucose_mgdl"], 150.0 + UNANNOUNCED_SHIFT_MGDL)
    assert np.allclose(days["recorded_insulin_units"], 24.0)
    assert np.allclose(days["announced_insulin_units"], 24.0)
    assert np.allclose(days["unannounced_insulin_units"], 12.0)
    assert np.allclose(days[scorer.DISTURBANCE], SAMPLES_PER_DAY * 2.0 / 50.0)


def test_too_few_days_of_a_kind_keeps_the_days_and_gives_the_reason():
    kinds = [scorer.CARB_ENTRY] + [scorer.NO_ANNOUNCEMENT] * 4 + [scorer.CARB_ENTRY] * 5
    with tempfile.TemporaryDirectory() as folder:
        person_folder = _write_invented_person(os.path.join(folder, "bundle"), os.path.join(folder, "replays"), kinds)
        days, reason = scorer.score_days_of_person(INVENTED_ALIAS, person_folder, os.path.join(folder, "replays"))
        assert reason == f"fewer than {scorer.MINIMUM_DAYS_OF_EACH_KIND} scored {scorer.NO_ANNOUNCEMENT} days"
        assert len(days) == 9

        # The whole analysis keeps those days in the day table and writes no person-level row.
        result = scorer.run_analysis(os.path.join(folder, "bundle"), os.path.join(folder, "replays"), os.path.join(folder, "output"))
        assert result is None
        left_out = pd.read_csv(os.path.join(folder, "output", "people_left_out.csv"))
        assert left_out["reason"].tolist() == [reason]
        assert not os.path.exists(os.path.join(folder, "output", "predictions_by_person.csv"))
        assert len(pd.read_csv(os.path.join(folder, "output", "outcomes_by_day.csv"))) == 9


def test_a_person_without_a_replay_is_left_out_with_the_reason():
    with tempfile.TemporaryDirectory() as folder:
        person_folder = _write_invented_person(os.path.join(folder, "bundle"), os.path.join(folder, "replays"), [scorer.CARB_ENTRY] * 3)
        os.remove(os.path.join(folder, "replays", "traces", f"{INVENTED_ALIAS}__unannounced.json"))
        days, reason = scorer.score_days_of_person(INVENTED_ALIAS, person_folder, os.path.join(folder, "replays"))
    assert days is None and reason == "no unannounced replay"


def _invented_scored_days():
    """Two no-announcement days and four carb-entry days whose recorded and replayed insulin order differently."""
    rows = []
    for insulin in (20.0, 22.0):
        rows.append({"kind": scorer.NO_ANNOUNCEMENT, "recorded_insulin_units": insulin, "unannounced_insulin_units": insulin, "recorded": 80.0, "unannounced": 79.0})
    # (recorded insulin, replayed insulin, recorded value, replayed value)
    for recorded_insulin, replayed_insulin, recorded_value, replayed_value in [(21.0, 40.0, 70.0, 50.0), (23.0, 41.0, 72.0, 52.0),
                                                                              (60.0, 20.0, 60.0, 40.0), (61.0, 22.0, 62.0, 42.0)]:
        rows.append({"kind": scorer.CARB_ENTRY, "recorded_insulin_units": recorded_insulin, "unannounced_insulin_units": replayed_insulin,
                     "recorded": recorded_value, "unannounced": replayed_value})
    days = pd.DataFrame(rows)
    days["alias"] = INVENTED_ALIAS
    days["announced_insulin_units"] = days["recorded_insulin_units"]
    days[scorer.DISTURBANCE] = 1.0
    days["carb_grams_total"] = 50.0
    for outcome in scorer.OUTCOMES:
        if outcome != scorer.INSULIN_OUTCOME:
            for source in scorer.SOURCES:
                days[f"{source}_{outcome}"] = days["recorded"] if source != "unannounced" else days["unannounced"]
    return days


def test_matched_predictions_use_the_days_nearest_on_the_insulin_of_their_source():
    original_number_of_matches = scorer.MATCHED_DAYS_PER_NO_ANNOUNCEMENT_DAY
    scorer.MATCHED_DAYS_PER_NO_ANNOUNCEMENT_DAY = 2
    try:
        row = scorer.predictions_of_person(_invented_scored_days())
    finally:
        scorer.MATCHED_DAYS_PER_NO_ANNOUNCEMENT_DAY = original_number_of_matches
    outcome = "percent_time_in_range_70_180"
    assert row["no_announcement_days"] == 2 and row["carb_entry_days"] == 4
    assert np.isclose(row[f"{scorer.TARGET}_{outcome}"], 80.0)
    assert np.isclose(row[f"carb_entry_days_recorded_{outcome}"], np.mean([70.0, 72.0, 60.0, 62.0]))
    assert np.isclose(row[f"carb_entry_days_unannounced_{outcome}"], np.mean([50.0, 52.0, 40.0, 42.0]))
    # On recorded insulin the first two carb-entry days are nearest; on the replay's insulin the last two.
    assert np.isclose(row[f"matched_days_recorded_{outcome}"], 71.0)
    assert np.isclose(row[f"replay_matched_days_recorded_{outcome}"], 61.0)
    assert np.isclose(row[f"matched_days_unannounced_{outcome}"], 41.0)


def test_partial_correlation_removes_a_level_shared_by_both_sides():
    generator = np.random.default_rng(0)
    level = generator.normal(70.0, 10.0, 400)
    prediction = level + generator.normal(0.0, 3.0, 400)
    target = level + generator.normal(0.0, 3.0, 400)
    assert np.corrcoef(prediction, target)[0, 1] > 0.8
    assert abs(scorer.partial_correlation(prediction, target, [level])[0]) < 0.15


if __name__ == "__main__":
    tests = [value for name, value in sorted(globals().items()) if name.startswith("test_") and callable(value)]
    for test in tests:
        test()
        print(f"passed: {test.__name__}")
    print(f"All {len(tests)} checks passed.")
