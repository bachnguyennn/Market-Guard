"""Calibrate on July and evaluate frozen thresholds on two later BTC recordings."""

import argparse
import json
from pathlib import Path
from time import perf_counter

import numpy as np
import pandas as pd

if __package__:
    from . import compare_kumo as replay
else:
    import compare_kumo as replay

DATES = ("2019-07-01", "2019-08-01", "2019-09-01")
DETECTORS = ("baseline", "kumo")


def baseline_score(window):
    history = window.iloc[-61:-1]
    current = window.iloc[-1]
    scores = [
        abs(replay.robust_z(current.price_return, history.price_return)),
        replay.robust_z(
            np.log(current.notional_volume), np.log(history.notional_volume)
        ),
        abs(
            replay.robust_z(
                np.log1p(current.trade_count), np.log1p(history.trade_count)
            )
        ),
        replay.robust_z(current.spread_bps, history.spread_bps),
    ]
    usable = [score for score in scores if np.isfinite(score)]
    return max(usable, default=np.nan)


def score_recording(frame, kumo):
    output = frame.iloc[replay.WARMUP :][["event"]].copy()
    for detector in DETECTORS:
        output[detector] = np.nan
        output[detector + "_ms"] = np.nan
    for i in range(replay.WARMUP, len(frame)):
        window = frame.iloc[i - replay.CONTEXT + 1 : i + 1][replay.FEATURES]
        if not np.isfinite(window.to_numpy()).all():
            continue
        for name, scorer in (("baseline", baseline_score), ("kumo", kumo)):
            start = perf_counter()
            value = scorer(window)
            elapsed = (perf_counter() - start) * 1000
            output.loc[frame.index[i], [name, name + "_ms"]] = [value, elapsed]
    return output


def freeze_thresholds(calibration):
    eligible = calibration.dropna(subset=list(DETECTORS))
    if len(eligible) != replay.TEST_MINUTES:
        raise ValueError("Calibration requires 40 paired scores")
    return {name: float(eligible[name].quantile(0.90)) for name in DETECTORS}


def metrics(scored, thresholds):
    eligible = scored.dropna(subset=list(DETECTORS))
    if eligible.empty:
        raise ValueError("No eligible minutes on the held-out recording")
    result = {}
    for name, threshold in thresholds.items():
        alerts = eligible[name] > threshold
        injected = eligible.event.ne("Unlabelled")
        other = int((alerts & ~injected).sum())
        result[name] = {
            "events_caught": int((alerts & injected).sum()),
            "eligible_events": int(injected.sum()),
            "other_alerts": other,
            "other_alerts_per_hour": other * 60 / len(eligible),
            "median_ms": float(eligible[name + "_ms"].median()),
            "alerts_utc": [t.isoformat() for t in eligible.index[alerts]],
            "caught_utc": [t.isoformat() for t in eligible.index[alerts & injected]],
        }
    return {
        "eligible_minutes": len(eligible),
        "scheduled_minutes": len(scored),
        "injected_minutes": int(scored.event.ne("Unlabelled").sum()),
        "detectors": result,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("data/kumo-input"))
    parser.add_argument(
        "--output", type=Path, default=Path("data/demo/kumo-holdout.json")
    )
    args = parser.parse_args()
    kumo = replay.load_kumo_scorer(
        args.input / "final_model.pth", args.input / "curriculum_medium.yaml"
    )
    report = {"calibration_date": DATES[0], "test_days": {}}
    for date in DATES:
        calibration = date == DATES[0]
        prefix = "" if calibration else date + "-"
        frame = replay.recorded_minutes(
            args.input / (prefix + "trades.csv.gz"),
            args.input / (prefix + "quotes.csv.gz"),
            pd.Timestamp(date, tz="UTC"),
        )
        frame = (
            frame.assign(event="Unlabelled")
            if calibration
            else replay.inject_events(frame)
        )
        scored = score_recording(frame, kumo)
        if calibration:
            report["thresholds"] = freeze_thresholds(scored)
            report["calibration_minutes"] = len(scored)
        else:
            report["test_days"][date] = metrics(scored, report["thresholds"])
        print("Completed", date, flush=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    tmp = args.output.with_suffix(".tmp")
    tmp.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    tmp.replace(args.output)


if __name__ == "__main__":
    main()
