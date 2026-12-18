# PyLoopEval

A small Python replay simulator for comparing insulin-dosing algorithms on recorded data. It is a trimmed-down counterpart of LoopEval (Tidepool's Swift simulator), written to be read in one sitting.

**The question it answers:** on the same recorded days, how do glucose outcomes differ between one dosing algorithm and another? The result is a comparison of two replays of the same person. Reproducing the field record exactly is not the aim.

## How the replay works

An **arm** is one controller replayed on one person's record. The replay walks the record in 5-minute steps (`pyloopeval/simulate.py`):

1. **The arm's glucose** is the recorded glucose, plus the effect of the insulin the arm has delivered, minus the effect of the insulin the record delivered. Only the difference in insulin moves glucose, and the body pulls the arm back toward the record over time (glucose effectiveness, 0.008 per minute, LoopEval's default). An arm that delivers exactly what the record delivered gets the recorded glucose back.
2. **The controller** sees the arm's own history (glucose, doses, the carb entries logged so far, the settings) and returns a dose.
3. **The pump** limits and rounds the dose and runs the temp basal.
4. **The insulin is delivered**, together with the person's own boluses from the record.
5. **The body** is told how this step's delivery differed from the record, which moves the arm's glucose at every later step.

The person's meals, carb entries, and manual boluses are taken from the record as they happened and are the same in every arm. The only physiology in the code is the insulin action curve (`pyloopeval/insulin_action.py`) and glucose effectiveness (`pyloopeval/body.py`). The person's own insulin sensitivity setting converts units to mg/dL.

## The modules

| File | What it holds |
|---|---|
| `pyloopeval/records.py` | The tables and records every module shares. Read this first. |
| `pyloopeval/person_data.py` | Reads one person's LoopEval input folder (`glucose.json`, `doses.json`, `carbs.json`, `therapy.json`). |
| `pyloopeval/synthetic_person.py` | An invented person, for tests and for trying things without real data. |
| `pyloopeval/insulin_action.py` | Loop's exponential insulin curve: the fraction of a dose absorbed over time. |
| `pyloopeval/body.py` | The record laid on the 5-minute grid, and the glucose change caused by an insulin difference. |
| `pyloopeval/pump.py` | Dose limits, rounding to the pump's increments, the 30-minute temp basal. |
| `pyloopeval/loop_controller.py` | Stock Loop: Tidepool's Swift LoopAlgorithm, called through LoopAlgorithmToPython. |
| `pyloopeval/toy_controllers.py` | Three worked examples of changing the algorithm. |
| `pyloopeval/simulate.py` | The simulation loop. |
| `pyloopeval/scoring.py` | Outcomes per arm, differences within each person, a bootstrap across people. |
| `pyloopeval/plots.py` | One figure per person and one figure of paired differences. |
| `run_comparison.py` | Replays several arms on every person of a bundle and writes tables and figures. |
| `compare_with_loopeval.py` | Puts a LoopEval replay and a PyLoopEval replay of the same person side by side. |

## Writing a controller

A controller is any function that takes a `DecisionState` and returns a `DoseDecision` (both in `records.py`):

```python
def my_controller(state):
    latest_glucose = state.glucose["glucose_mgdl"].iloc[-1]
    ...
    return DoseDecision(automatic_bolus_units=0.0, temp_basal_units_per_hour=None)
```

`toy_controllers.py` shows the three ways to change an algorithm: change what stock Loop is shown (a scaled insulin sensitivity), change what stock Loop asks for (a scaled automatic bolus), or replace Loop with a function of your own (a proportional basal rule). Add the new controller to `ARM_BUILDERS` in `run_comparison.py` to replay it.

LoopAlgorithm itself is never rewritten in Python. A change inside Loop goes into LoopAlgorithmToPython, which exposes the Swift.

## Running it

The interpreter needs pandas, numpy, matplotlib, and the `loop_to_python_api` package from the LoopAlgorithmToPython repository (with its compiled library, built on macOS).

```bash
python tests/run_all_tests.py
python run_comparison.py --synthetic --output-folder <folder>
python run_comparison.py --bundle <bundle folder> --output-folder <folder> --processes 3
```

A bundle run replays each person in a process of their own, `--processes` of them at a time. The Swift library stops its whole process when it meets an input it rejects, so a crash costs one person, who is listed in `people_failed.csv`. A person is finished when `outcomes_by_person/<alias>.csv` exists; starting the same command again skips the finished people and replays the rest.

The output folder holds per-person data. Keep it out of the repository.

## What is left out, and what that costs

- **The person's behaviour is frozen.** Everything that moved glucose other than insulin is replayed as it happened. A person who ate to treat a low still eats in an arm that had no low, and gets no extra food in an arm with a deeper low. LoopEval has the person treat an approaching low in the replay; PyLoopEval does not.
- **One pull back toward the record, and no more.** Glucose effectiveness shrinks the arm's distance from the record at a fixed rate. LoopEval also weakens the insulin difference when glucose is below the person's mean; PyLoopEval does not. Set `GLUCOSE_EFFECTIVENESS_PER_MINUTE` to 0 in `body.py` for a body that keeps every difference for good.
- **The size of changes may be overstated.** LoopEval's overview reports that this kind of replay overstates how far glucose moves per unit of insulin. Read differences between arms before the level of any one arm.
- **Overrides are ignored.** The controller reads the scheduled settings. LoopEval applies the person's override windows.
- **Manual boluses are not resized.** They are delivered as recorded, even when the arm's glucose at that moment differs from the record.
- **One decision every 5 minutes.** The record's own decision times, missed cycles, and pump outages are not replayed. A step with no CGM value gets no decision.
- **One insulin sensitivity per dose.** The body reads the sensitivity schedule at the time of delivery.
- **Child insulin curve.** LoopEval's `rapidActingChild` is replayed on the adult curve, because the bridge has no child curve.

## Pinned versions

LoopAlgorithmToPython at commit `cf4a12b`, which pins tidepool-org LoopAlgorithm at `d4c674f`. The algorithm options are named constants at the top of `loop_controller.py`.

The bridge stops the Python process when the algorithm rejects an input, so `loop_controller.py` checks its inputs before every call. Returning an error instead is the first thing to change in the bridge.
