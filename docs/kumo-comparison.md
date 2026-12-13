# Replay the BTC-USD detector comparison

The experiment uses the first 141 minutes of Coinbase BTC-USD trading on July 1,
2019. The first 101 minutes provide history. The last 40 are the evaluation
period. Trades and quotes come from the same recording and are grouped by the
minute the recorder received them. [Tardis Coinbase sample](https://docs.tardis.dev/historical-data-details/coinbase)

For each minute, the script computes the change in volume-weighted average price
from the previous minute, dollar volume, trade count, and the median quoted
spread in basis points. Each valid quote update counts once in the median.
A minute with no valid quotes has a missing spread. Both detectors skip a test
minute if any of its 100 input minutes has a missing feature.

Four labelled changes are applied **after aggregation**, at offsets 5, 14, 23
and 32 in the evaluation period. The volume multiplier (25×) and price drop
(5%) reproduce the kinds of shocks in MarketGuard's synthetic demo on this BTC
recording. The two spread events each add five basis points to the recorded
median. The other minutes have no ground-truth labels.

MarketGuard ranks each minute by the larger of its upward log-volume z-score
and absolute return z-score, using the production detector's 60-minute median
and MAD formulas. Kumo ranks it by reconstruction error across all four signals.
For each Kumo score, the model sees exactly 100 observations ending at that minute.
The CPU run uses one diffusion sample, ten solver steps, and seed 42. Each
detector gets its four highest-scoring eligible minutes, with earlier minutes
winning ties. This ranking uses the completed evaluation period. A live alert
threshold would need separate calibration.

## What the detectors found

| Four alerts per detector | Injected events caught | Other alerts |
| --- | --- | ---: |
| MarketGuard | Volume spike and price drop | 2 |
| NVIDIA Kumo | Price drop | 3 |

Neither detector selected either injected spread change. Kumo alone selected
01:43 UTC, an unlabelled minute you can inspect in the dashboard. Forty minutes
from one recording give us a reproducible comparison. They leave open how each
detector performs across other market conditions or at a different alert budget.

## Reproduce the restart test

With Docker running, Java 17+, Python 3.12, and the project installed in
`.venv`, run this command from the repository root.

```sh
./scripts/demo.sh --verify-kumo
```

The first run installs the pinned Kumo SDK in `data/kumo-env` and downloads
the public recordings and model into `data/kumo-input`. The launcher checks
the downloaded files against their SHA-256 hashes. Subsequent runs reuse them.

Both workers read the same Kafka topic from its earliest offsets. Trades go to
partition 0 and quotes to partition 1, in packets of up to 200 records. Each
record keeps its one-based data row number in the source CSV. Spark writes the
events to Delta, groups them by receipt minute, deduplicates trades by trade ID,
and computes the minute inputs. The four labelled changes are then applied to
both runs at the same points.

The control worker drains the topic in one run. The second worker raises an
intentional failure after its Delta transaction succeeds and before Spark
commits the checkpoint. A fresh process opens the same checkpoint and retries
the batch. Delta uses the application ID and batch number to recognize the
write. Recovery time runs from the injected failure until the restarted stream
finishes. It includes worker startup. Kumo scoring is timed separately.

Verification compares both Delta event tables in both directions, preserving
duplicate counts. It checks the minute inputs against an independent calculation
from the original CSVs, compares all scores within floating-point tolerance,
and requires identical alert flags and timestamps.

The command prints a unique directory under `data/streaming`. It contains the
worker logs, Delta tables, checkpoints, minute features, `verification.json`,
and the verified `kumo_comparison.parquet` dashboard artifact. The saved
dashboard includes source row ranges for the selected minute, one example trade
and quote, their Kafka offsets, the model checkpoint hash, and the scoring window.
To display a run in the portfolio, copy its verified Parquet to
`data/demo/kumo_comparison.parquet` and open the Streamlit app.

## Score the recording directly

After the first setup, the CSV-only reference run can be executed separately.

```sh
data/kumo-env/bin/python scripts/compare_kumo.py \
  --trades data/kumo-input/trades.csv.gz --quotes data/kumo-input/quotes.csv.gz \
  --weights data/kumo-input/final_model.pth --config data/kumo-input/curriculum_medium.yaml \
  --output data/kumo-input/reference_scores.parquet
```

## Evaluate thresholds on later recordings

The July replay ranks four alerts after the interval ends. The holdout benchmark
asks what each detector would have flagged as the minutes arrived. It uses the
same pretrained Kumo checkpoint and two later BTC-USD recordings, August 1 and
September 1, 2019. Each recording starts at 00:00 UTC. Minutes 0–100 supply
history and minutes 101–140 are scored.

Each detector gets its own threshold: the 90th percentile of its 40 scores on
July 1 **before** injecting any events. A later score must strictly exceed that
fixed threshold to trigger an alert. Each later recording has the four injected
changes described above. Both detectors see the same return, notional volume,
trade count and spread. The statistical baseline takes the largest robust
z-score of the four, using the preceding 60 minutes. It checks absolute changes
in return and log trade count, and upward changes in log volume and spread.
Kumo sees 100 minutes ending at the scored minute.

Other alerts per hour counts alerts on unlabelled minutes divided by all eligible
scored hours. Those minutes have no ground truth. Median scoring time includes
one call per minute on CPU, including the Kumo SDK's checkpoint load. It excludes
file downloads and minute aggregation.

| Test day | Detector | Events caught | Other alerts | Other alerts/hour | Median CPU time/minute |
| --- | --- | ---: | ---: | ---: | ---: |
| August 1 | Kumo | 0/4 | 0 | 0 | 2.84 s |
| August 1 | Four-signal baseline | 4/4 | 0 | 0 | 0.53 ms |
| September 1 | Kumo | 2/4 | 3 | 4.5 | 2.73 s |
| September 1 | Four-signal baseline | 4/4 | 28 | 42 | 0.53 ms |

Kumo’s September hits were the price drop and the second spread widening.
The baseline caught all four injected changes across both intervals,
but its alert volume changed sharply between days. These recordings contain
eight labelled minutes in total.

From the repository root, reproduce the report with:

```sh
bash scripts/prepare_kumo_inputs.sh --holdout
data/kumo-env/bin/python scripts/evaluate_kumo.py
```

The report in `data/demo/kumo-holdout.json` records each detector's threshold,
eligible minutes, event hits, alert timestamps and median scoring time by day.
