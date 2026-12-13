#!/usr/bin/env bash
# Called from the repository root by demo.sh on the first historical replay.
set -euo pipefail
sdk_revision=ad459475d1302fc8365e7117e39837a8ecb6a7e3
weights_revision=5724bc9d0459c1cc8b114a67288925298ed380c8
model_env=data/kumo-env
input_dir=data/kumo-input
mkdir -p "$input_dir"
if [[ ! -f "$model_env/.marketguard-$sdk_revision" ]]; then
    if [[ ! -x "$model_env/bin/python" ]]; then
        python3.12 -m venv "$model_env"
    fi
    "$model_env/bin/python" -m pip install 'torch==2.15.0' 'numpy==1.26.4' \
        'pandas==2.3.3' 'pyarrow==17.0.0' \
        "kumo-anomaly @ git+https://github.com/NVIDIA/Kumo-TS.git@$sdk_revision#subdirectory=Kumo-Anomaly"
    touch "$model_env/.marketguard-$sdk_revision"
fi

fetch() {
    local url="$1" destination="$input_dir/$2" checksum="$3"
    if [[ ! -f "$destination" ]]; then
        local partial
        partial=$(mktemp "$destination.XXXXXX")
        if ! curl -fsSL --retry 2 "$url" -o "$partial" ||
           ! echo "$checksum  $partial" | shasum -a 256 -c -; then
            rm -f "$partial"
            return 1
        fi
        mv "$partial" "$destination"
    else
        echo "$checksum  $destination" | shasum -a 256 -c -
    fi
}

dataset=https://datasets.tardis.dev/v1/coinbase
model="https://huggingface.co/nvidia/Kumo-Anomaly/resolve/$weights_revision"
fetch "$dataset/trades/2019/07/01/BTC-USD.csv.gz" trades.csv.gz 73f541bfb0720b9818cf08729ee7ba4a7a94c59f7251765e11598dc2728b5ff8
fetch "$dataset/quotes/2019/07/01/BTC-USD.csv.gz" quotes.csv.gz 78c61604377ebe3b45441e236f63795aa0bba0d1793e357f2ad0cbd3c6b591fe
fetch "$model/final_model.pth" final_model.pth e7c2c06ac290d5ad42c8528caaefea3e6e0cb3d77227d2eca79f81ee427811a5
fetch "$model/curriculum_medium.yaml" curriculum_medium.yaml 55126057a54e61f949d395d1d6e7d635ddb988e3273f4c23e120a3c30d833ffa

if [[ "${1:-}" == "--holdout" ]]; then
    fetch "$dataset/trades/2019/08/01/BTC-USD.csv.gz" 2019-08-01-trades.csv.gz af8a65fff8c6603001230fd37760841d73d688ffee186b8c5d45f05b5fda3ad3
    fetch "$dataset/quotes/2019/08/01/BTC-USD.csv.gz" 2019-08-01-quotes.csv.gz 9b57f11f39126b49aba32af8ee41e8b991cb57b2046b66c0569ae08f1d69403b
    fetch "$dataset/trades/2019/09/01/BTC-USD.csv.gz" 2019-09-01-trades.csv.gz de07e18e133c63bc23c1f7df7eeb29b4683c2d88ccc4205937178b33acab4604
    fetch "$dataset/quotes/2019/09/01/BTC-USD.csv.gz" 2019-09-01-quotes.csv.gz d1b98fd1276964dcfae9f1c67412ace62bd2d1aed9b1f9d80d5531edbbaeade6
fi
