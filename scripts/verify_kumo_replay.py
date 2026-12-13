"""Verify a Kafka recording through independent uninterrupted and recovered Kumo runs."""

import argparse
import csv
import gzip
import hashlib
import json
import subprocess
import sys
import tempfile
from pathlib import Path

import pandas as pd
from marketguard.kumo_replay import publish

ROOT = Path(__file__).resolve().parents[1]


def verify(args):
    for path in (
        args.trades,
        args.quotes,
        args.weights,
        args.config,
        args.model_python,
    ):
        if not path.is_file():
            raise FileNotFoundError(
                f"Missing {path}. See docs/kumo-comparison.md for setup."
            )
    root = Path(tempfile.mkdtemp(prefix="kumo-", dir=args.work_dir)).resolve()
    topic = f"marketguard.{root.name}"
    print(f"Replay outputs: {root}", flush=True)
    counts = publish(args.servers, topic, args.trades, args.quotes)
    print(
        f"Kafka acknowledged {counts['trade']:,} trades and {counts['quote']:,} quotes.",
        flush=True,
    )
    for name in ("control", "restart"):
        print(f"Starting the {name} Spark worker.", flush=True)
        directory = root / name
        directory.mkdir()
        worker = [
            sys.executable,
            "-m",
            "marketguard.kumo_replay",
            str(directory),
            args.servers,
            topic,
        ]
        with (directory / "spark.log").open("w") as log:
            if name == "restart":
                result = subprocess.run(
                    [*worker, "--interrupt"],
                    check=False,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
                if result.returncode != 86:
                    raise RuntimeError(
                        f"Expected injected worker failure; see {log.name}"
                    )
                failed_batch = str(
                    json.loads((directory / "interrupted.json").read_text())["batch_id"]
                )
                checkpoint = directory / "checkpoint"
                if (
                    not (checkpoint / "offsets" / failed_batch).exists()
                    or (checkpoint / "commits" / failed_batch).exists()
                ):
                    raise RuntimeError(
                        "Failure did not occur between offset selection and checkpoint commit"
                    )
                print(
                    f"Restarting after the Delta commit for batch {failed_batch}.",
                    flush=True,
                )
                worker += ["--reference", str(root / "control")]
            subprocess.run(worker, check=True, stdout=log, stderr=subprocess.STDOUT)
        receipt = json.loads((directory / "worker.json").read_text())
        if receipt["counts"] != counts:
            raise RuntimeError("Kafka delivery and Delta event counts differ")
        print(f"Scoring {name} minute features on CPU.", flush=True)
        with (directory / "kumo.log").open("w") as log:
            subprocess.run(
                [
                    str(args.model_python),
                    str(ROOT / "scripts/compare_kumo.py"),
                    "--minutes",
                    str(directory / "minutes"),
                    "--weights",
                    str(args.weights),
                    "--config",
                    str(args.config),
                    "--output",
                    str(directory / "scores.parquet"),
                ],
                check=True,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
    save_verified_result(root, topic, counts, args)


def attach_source_examples(scores, path, kind, fields):
    """Look up the original CSV record at each Spark-provided row number."""
    wanted = {int(row): minute for minute, row in scores[f"{kind}_source_row"].items()}
    with gzip.open(path, "rt", newline="") as source:
        for number, record in enumerate(csv.DictReader(source), 1):
            if number not in wanted:
                continue
            minute = wanted.pop(number)
            received = pd.Timestamp(int(record["local_timestamp"]), unit="us", tz="UTC")
            if received.floor("min") != minute or record["symbol"] != "BTC-USD":
                raise RuntimeError(f"Invalid {kind} lineage at source row {number}")
            if (
                kind == "trade"
                and int(record["id"]) != scores.at[minute, "example_trade_id"]
            ):
                raise RuntimeError(f"Trade ID mismatch at source row {number}")
            scores.at[minute, f"{kind}_received"] = received.isoformat()
            for field in fields:
                scores.at[minute, f"source_{field}"] = record[field]
            if not wanted:
                break
    if wanted:
        raise RuntimeError(f"Missing {kind} source records")


def save_verified_result(root, topic, counts, args):
    from compare_kumo import FEATURES, build_minutes, inject_events

    directory = root / "restart"
    receipt = json.loads((directory / "worker.json").read_text())
    outputs = [
        pd.read_parquet(root / name / "scores.parquet")
        for name in ("control", "restart")
    ]
    minutes = [
        pd.read_parquet(root / name / "minutes")
        .sort_values("minute_start")
        .reset_index(drop=True)
        for name in ("control", "restart")
    ]
    pd.testing.assert_frame_equal(*minutes, rtol=1e-10, atol=1e-10)
    pd.testing.assert_frame_equal(*outputs, rtol=1e-7, atol=1e-9)
    original = build_minutes(args.trades, args.quotes)
    calculated = minutes[0].set_index("minute_start")
    calculated.index = pd.to_datetime(calculated.index, utc=True).as_unit(
        original.index.unit
    )
    columns = [*FEATURES, "quote_count"]
    pd.testing.assert_frame_equal(
        original[columns],
        inject_events(calculated)[columns],
        check_dtype=False,
        check_freq=False,
        rtol=1e-10,
        atol=1e-10,
    )
    interrupted = json.loads((directory / "interrupted.json").read_text())
    if not (
        directory / "checkpoint" / "commits" / str(interrupted["batch_id"])
    ).exists():
        raise RuntimeError("Recovered worker did not commit the interrupted batch")
    summary = {
        "topic": topic,
        "events": counts,
        "minutes_verified": len(minutes[0]),
        "scores_verified": len(outputs[0]),
        "alerts_utc": [t.isoformat() for t in outputs[0].index[outputs[0].kumo_alert]],
        "recovery_seconds": round(receipt["drained_at"] - interrupted["time"], 2),
    }
    if len(outputs[0].dropna(subset=["kumo_score"])) != 40:
        raise RuntimeError("Incomplete scoring interval")
    for label in ("weights", "trades", "quotes"):
        with getattr(args, label).open("rb") as source:
            summary[f"{label}_sha256"] = hashlib.file_digest(
                source, "sha256"
            ).hexdigest()
    summary["interrupted_batch"] = interrupted["batch_id"]
    summary["window_minutes"] = 100
    attach_source_examples(outputs[0], args.trades, "trade", ["price", "amount"])
    attach_source_examples(outputs[0], args.quotes, "quote", ["bid_price", "ask_price"])
    outputs[0].attrs["verified_replay"] = summary
    outputs[0].to_parquet(root / "kumo_comparison.parquet")
    (root / "verification.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("trades", "quotes", "weights", "config", "model-python"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--servers", default="localhost:9092")
    parser.add_argument("--work-dir", default=ROOT / "data/streaming", type=Path)
    args = parser.parse_args()
    args.work_dir.mkdir(parents=True, exist_ok=True)
    verify(args)
