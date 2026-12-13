import numpy as np
import pandas as pd

from scripts.compare_kumo import (
    BUDGET,
    CONTEXT,
    FEATURES,
    START,
    TEST_MINUTES,
    WARMUP,
    compare,
)


def test_scores_only_use_past_complete_windows_and_rank_common_minutes():
    size = WARMUP + TEST_MINUTES
    data = pd.DataFrame(
        np.random.default_rng(12).uniform(1, 2, (size, len(FEATURES))),
        index=pd.date_range(START, periods=size, freq="min"),
        columns=FEATURES,
    )
    cutoff = WARMUP + 10
    data.iloc[cutoff, data.columns.get_loc("spread_bps")] = np.nan
    ends = []

    def score(window):
        assert len(window) == CONTEXT
        assert window.index.is_monotonic_increasing
        ends.append(window.index[-1])
        return window.iloc[-1].spread_bps

    result = compare(data, score)
    assert ends == list(data.index[WARMUP:cutoff])
    assert (
        result.loc[data.index[cutoff] :, ["baseline_score", "kumo_score"]]
        .isna()
        .all()
        .all()
    )
    assert result.baseline_alert.sum() == result.kumo_alert.sum() == BUDGET

    changed = data.copy()
    changed.iloc[WARMUP + 5 :, :] *= 10
    rerun = compare(changed, lambda w: w.iloc[-1].spread_bps)
    pd.testing.assert_frame_equal(
        result[["baseline_score", "kumo_score"]].iloc[:5],
        rerun[["baseline_score", "kumo_score"]].iloc[:5],
    )


def test_recording_uses_receipt_minutes_deduplicates_and_marks_missing_quotes(tmp_path):
    from scripts.compare_kumo import build_minutes

    stamp = START.value // 1000
    trades = pd.DataFrame(
        {
            "symbol": ["BTC-USD"] * 4,
            "local_timestamp": [stamp, stamp, stamp, stamp + 60_000_000],
            "id": [1, 1, 2, 3],
            "price": [100, 100, 200, 180],
            "amount": [1, 1, 2, 1],
        }
    )
    quotes = pd.DataFrame(
        {
            "symbol": ["BTC-USD"] * 3,
            "local_timestamp": [stamp] * 3,
            "bid_price": [99, 98, 105],
            "ask_price": [101, 102, 103],
        }
    )
    trades.to_csv(tmp_path / "trades.csv", index=False)
    quotes.to_csv(tmp_path / "quotes.csv", index=False)
    frame = build_minutes(tmp_path / "trades.csv", tmp_path / "quotes.csv")
    assert frame.iloc[0].notional_volume == 500
    assert frame.iloc[0].trade_count == frame.iloc[0].quote_count == 2
    assert frame.iloc[0].spread_bps == 300
    assert np.isclose(frame.iloc[1].price_return, 180 / (500 / 3) - 1)
    assert frame.iloc[1].quote_count == 0
    assert pd.isna(frame.iloc[1].spread_bps)
