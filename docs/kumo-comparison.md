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

## Reproduce the saved scores

From the repository root, use Python 3.12 and a separate environment for NVIDIA's
SDK. The public app reads the saved Parquet and needs none of these packages.

```sh
python3.12 -m venv data/kumo-env
data/kumo-env/bin/python -m pip install 'torch==2.15.0' 'numpy==1.26.4' 'pandas==2.3.3' 'pyarrow==17.0.0' 'kumo-anomaly @ git+https://github.com/NVIDIA/Kumo-TS.git@ad459475d1302fc8365e7117e39837a8ecb6a7e3#subdirectory=Kumo-Anomaly'
mkdir -p data/kumo-input
for kind in trades quotes; do
  curl -fL "https://datasets.tardis.dev/v1/coinbase/$kind/2019/07/01/BTC-USD.csv.gz" -o "data/kumo-input/$kind.csv.gz"
done
for file in final_model.pth curriculum_medium.yaml; do
  curl -fL "https://huggingface.co/nvidia/Kumo-Anomaly/resolve/5724bc9d0459c1cc8b114a67288925298ed380c8/$file" -o "data/kumo-input/$file"
done
data/kumo-env/bin/python scripts/compare_kumo.py \
  --trades data/kumo-input/trades.csv.gz --quotes data/kumo-input/quotes.csv.gz \
  --weights data/kumo-input/final_model.pth --config data/kumo-input/curriculum_medium.yaml \
  --output data/demo/kumo_comparison.parquet
```

The portfolio dashboard opens on **Kumo replay**. The local pipeline dashboard shows the same scores under **BTC detector comparison**.
