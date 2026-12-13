"""Replay a recorded Coinbase BTC-USD interval with labelled minute-level shocks."""

import argparse
import hashlib
import time
from pathlib import Path

import numpy as np
import pandas as pd

START = pd.Timestamp("2019-07-01T00:00:00Z")
WARMUP = 101
TEST_MINUTES = 40
CONTEXT = 100
BUDGET = 4
FEATURES = ["price_return", "notional_volume", "trade_count", "spread_bps"]
EVENTS = {5: "Volume spike", 14: "Wider spread", 23: "Price drop", 32: "Wider spread"}


def read_events(path, columns, start):
    chunks = []
    end = start + pd.Timedelta(minutes=WARMUP + TEST_MINUTES)
    for chunk in pd.read_csv(
        path, chunksize=100_000, usecols=["symbol", "local_timestamp", *columns]
    ):
        received = pd.to_datetime(chunk["local_timestamp"], unit="us", utc=True)
        keep = chunk["symbol"].eq("BTC-USD") & received.between(
            start, end, inclusive="left"
        )
        selected = chunk.loc[keep, columns].copy()
        selected["minute_start"] = received[keep].dt.floor("min")
        chunks.append(selected)
        if received.iloc[-1] >= end:  # The recording is ordered by receipt time.
            break
    return pd.concat(chunks, ignore_index=True)


def recorded_minutes(trade_file, quote_file, start=START):
    trades = read_events(trade_file, ["id", "price", "amount"], start).drop_duplicates("id")
    trades["notional_volume"] = trades["price"] * trades["amount"]
    by_minute = trades.groupby("minute_start")
    index = pd.date_range(
        start, periods=WARMUP + TEST_MINUTES, freq="min", name="minute_start"
    )
    frame = by_minute[["notional_volume", "amount"]].sum().reindex(index)
    frame["price_return"] = (frame["notional_volume"] / frame["amount"]).pct_change(
        fill_method=None
    )
    frame["trade_count"] = by_minute.size()
    quotes = read_events(quote_file, ["ask_price", "bid_price"], start)
    quotes = quotes.loc[
        (quotes.bid_price > 0) & (quotes.ask_price >= quotes.bid_price)
    ].copy()
    quotes["spread_bps"] = (
        20000
        * (quotes.ask_price - quotes.bid_price)
        / (quotes.ask_price + quotes.bid_price)
    )
    by_minute = quotes.groupby("minute_start")
    frame["spread_bps"] = by_minute.spread_bps.median()
    frame["quote_count"] = by_minute.size().reindex(index, fill_value=0)
    return frame.drop(columns="amount")


def build_minutes(trade_file, quote_file):
    return inject_events(recorded_minutes(trade_file, quote_file))


def inject_events(frame):
    frame = frame.copy()
    index = frame.index
    frame["event"] = "Unlabelled"
    for offset, label in EVENTS.items():
        minute = index[WARMUP + offset]
        frame.loc[minute, "event"] = label
        if label == "Volume spike":
            frame.loc[minute, "notional_volume"] *= 25
        elif label == "Price drop":
            frame.loc[minute, "price_return"] = -0.05
        else:
            frame.loc[minute, "spread_bps"] += 5
    return frame


def robust_z(value, history):
    center = np.median(history)
    deviations = np.abs(history - center)
    scale = 1.4826 * np.median(deviations) or 1.253314 * deviations.mean()
    return (value - center) / scale if scale > 0 else np.nan


def compare(frame, score_window):
    frame = frame.copy()
    frame["baseline_score"] = np.nan
    frame["kumo_score"] = np.nan
    for position in range(WARMUP, len(frame)):
        window = frame.iloc[position - CONTEXT + 1 : position + 1][FEATURES]
        if not np.isfinite(window.to_numpy()).all():
            continue
        history = window.iloc[-61:-1]
        current = window.iloc[-1]
        volume_z = robust_z(
            np.log(current.notional_volume), np.log(history.notional_volume)
        )
        return_z = robust_z(current.price_return, history.price_return)
        baseline = np.fmax(volume_z, abs(return_z))
        if np.isfinite(baseline):
            minute = window.index[-1]
            frame.loc[minute, "baseline_score"] = baseline
            frame.loc[minute, "kumo_score"] = score_window(window)

    result = frame.iloc[WARMUP:].copy()
    eligible = result.dropna(subset=["baseline_score", "kumo_score"])
    if len(eligible) < BUDGET:
        raise ValueError("Too few complete windows for the comparison")
    for detector in ["baseline", "kumo"]:
        selected = eligible.nlargest(BUDGET, detector + "_score").index
        result[detector + "_alert"] = result.index.isin(selected)
    return result


def load_kumo_scorer(weights, config):
    # The upstream SDK deserializes the checkpoint with torch.load.
    with weights.open("rb") as checkpoint:
        checksum = hashlib.file_digest(checkpoint, "sha256").hexdigest()
    if checksum != "e7c2c06ac290d5ad42c8528caaefea3e6e0cb3d77227d2eca79f81ee427811a5":
        raise ValueError("The weights do not match the pinned NVIDIA Kumo checkpoint")
    if not config.is_file():
        raise ValueError("Missing Kumo configuration file")

    import torch
    from sdk import inference_ad

    inference_ad.DEVICE = "cpu"
    torch.set_num_threads(4)

    def score_window(window):
        inference_ad.set_seed(42)
        output = inference_ad.inference_ad_tesseract2(
            window,
            model_path=str(weights),
            config_path=str(config),
            nsample=1,
            dpm_steps=10,
        )
        scores = output["residual"]
        score = float(scores[len(window) - 1])
        if not np.isfinite(score):
            raise ValueError("Kumo returned a nonfinite score")
        return score

    return score_window


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--trades", type=Path)
    inputs.add_argument("--minutes", type=Path, help="Spark replay minute features in Parquet")
    parser.add_argument("--quotes", type=Path)
    for arg in ["weights", "config", "output"]:
        parser.add_argument("--" + arg, type=Path, required=True)
    args = parser.parse_args()
    if bool(args.trades) != bool(args.quotes):
        parser.error("--trades and --quotes must be supplied together")
    score_window = load_kumo_scorer(args.weights, args.config)
    if args.minutes:
        frame = pd.read_parquet(args.minutes).set_index("minute_start").sort_index()
        frame.index = pd.to_datetime(frame.index, utc=True)
        expected = pd.date_range(START, periods=WARMUP + TEST_MINUTES, freq="min")
        if not frame.index.equals(expected):
            parser.error("Spark input must cover the full consecutive BTC replay interval")
        frame = inject_events(frame)
    else:
        frame = build_minutes(args.trades, args.quotes)
    start = time.perf_counter()
    result = compare(frame, score_window)
    print(f"Scoring took {time.perf_counter() - start:.1f} seconds")
    print(
        result.loc[
            result.kumo_alert | result.baseline_alert,
            ["event", "baseline_alert", "kumo_alert"],
        ]
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    result.to_parquet(args.output)


if __name__ == "__main__":
    main()
