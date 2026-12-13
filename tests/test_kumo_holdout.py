import numpy as np
import pandas as pd

from scripts import evaluate_kumo as evaluation


def test_frozen_threshold_is_applied_to_every_later_score_without_reranking():
    calibration = pd.DataFrame({"kumo": range(40), "baseline": range(40)})
    thresholds = evaluation.freeze_thresholds(calibration)
    assert np.isclose(thresholds["kumo"], 35.1)
    test = pd.DataFrame(
        {
            "kumo": [34, 36, 36, 40],
            "baseline": [0, 0, 0, 0],
            "kumo_ms": 10,
            "baseline_ms": 1,
            "event": ["Wider spread", "Unlabelled", "Price drop", "Unlabelled"],
        },
        index=pd.date_range("2019-08-01", periods=4, freq="min", tz="UTC"),
    )
    result = evaluation.metrics(test, thresholds)["detectors"]["kumo"]
    assert result["events_caught"] == 1
    assert result["eligible_events"] == 2
    assert result["other_alerts_per_hour"] == 30
    assert len(result["alerts_utc"]) == 3
    assert (
        result["alerts_utc"][:2]
        == evaluation.metrics(test.iloc[:3], thresholds)["detectors"]["kumo"][
            "alerts_utc"
        ]
    )


def test_baseline_responds_to_spread_and_trade_count_with_price_and_volume_fixed():
    rng = np.random.default_rng(42)
    window = pd.DataFrame(
        rng.uniform(1, 2, (100, 4)), columns=evaluation.replay.FEATURES
    )
    for field in ["trade_count", "spread_bps"]:
        changed = window.copy()
        changed.loc[99, field] = 100
        assert evaluation.baseline_score(changed) > evaluation.baseline_score(window)
