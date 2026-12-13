from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest
from marketguard.dashboard import app
from marketguard.dashboard.data_loader import (
    load_anomaly_data,
    load_gold_data,
    select_alerts,
)
from streamlit.testing.v1 import AppTest

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_public_snapshot_is_small_synthetic_and_has_expected_metrics_and_alerts():
    gold = load_gold_data(str(PROJECT_ROOT / "data/demo/gold.parquet"))
    anomalies = load_anomaly_data(str(PROJECT_ROOT / "data/demo/anomalies.parquet"))
    assert len(gold) == len(anomalies) == 30
    assert int(gold["trade_count"].sum()) == 100
    assert gold.groupby("product_id").size().to_dict() == {"BTC-USD": 15, "ETH-USD": 15}
    assert not gold.duplicated(["product_id", "minute_start"]).any()
    assert not anomalies.duplicated(["product_id", "minute_start"]).any()
    assert all(isinstance(value, Decimal) for value in gold["vwap"])
    alerts = select_alerts(anomalies)
    assert len(alerts) == 2
    assert set(zip(alerts["product_id"], alerts["anomaly_type"], strict=True)) == {("BTC-USD", "VOLUME"), ("ETH-USD", "PRICE")}
    assert gold["minute_start"].min() == pd.Timestamp("2026-10-14T12:00:00Z")
    for path in (PROJECT_ROOT / "data/demo").glob("*.parquet"):
        assert path.stat().st_size < 100_000


@pytest.mark.parametrize("entrypoint", ["streamlit_app.py", "deploy/streamlit_app.py"])
def test_public_entrypoints_work_outside_project_and_ignore_local_path_settings(tmp_path, monkeypatch, entrypoint):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MARKETGUARD_GOLD_PATH", "/private/local/gold")
    monkeypatch.setenv("MARKETGUARD_ANOMALY_PATH", "/private/local/anomalies")
    page = AppTest.from_file(str(PROJECT_ROOT / entrypoint), default_timeout=30).run()
    assert not page.exception
    assert not page.error
    assert not page.sidebar.text_input
    page.radio[0].set_value("Market dashboard").run()
    assert "Synthetic demo snapshot" in page.info[0].value
    assert "not a live market feed" in page.info[0].value
    assert page.tabs[0].metric[0].value == "100"
    assert page.tabs[1].metric[0].value == "2"
    for product, alert_type in [("BTC-USD", "VOLUME"), ("ETH-USD", "PRICE")]:
        page.selectbox[0].select(product).run()
        assert not page.exception
        assert page.tabs[0].metric[0].value == "50"
        assert page.tabs[1].metric[0].value == "1"
        assert page.tabs[1].dataframe[0].value["anomaly_type"].tolist() == [alert_type]
        assert set(page.tabs[0].dataframe[0].value["product_id"]) == {product}


def test_public_missing_data_error_does_not_expose_server_paths(tmp_path, monkeypatch):
    private_path = tmp_path / "private-server-path"
    monkeypatch.setattr(app, "DEMO_DATA_PATH", private_path)
    page = AppTest.from_file(str(PROJECT_ROOT / "streamlit_app.py")).run()
    assert not page.exception
    page.radio[0].set_value("Market dashboard").run()
    assert page.error[0].value == "The bundled demo market data is unavailable."
    assert str(private_path) not in page.error[0].value


def test_public_alert_error_does_not_expose_server_paths(tmp_path, monkeypatch):
    gold = load_gold_data(str(PROJECT_ROOT / "data/demo/gold.parquet"))
    gold.to_parquet(tmp_path / "gold.parquet", index=False)
    monkeypatch.setattr(app, "DEMO_DATA_PATH", tmp_path)
    page = AppTest.from_file(str(PROJECT_ROOT / "streamlit_app.py")).run()
    page.radio[0].set_value("Market dashboard").run()
    assert not page.exception
    assert page.tabs[0].metric[0].value == "100"
    assert page.tabs[1].error[0].value == "The bundled demo alerts are unavailable."


def test_cloud_requirements_only_include_dashboard_libraries():
    requirements = (PROJECT_ROOT / "deploy/requirements.txt").read_text().splitlines()
    assert {line.split("==")[0] for line in requirements} == {"streamlit", "pandas", "pyarrow", "azure-storage-blob"}
    assert (PROJECT_ROOT / "requirements-dashboard.txt").read_text().strip() == "-r deploy/requirements.txt"


def test_bundled_btc_comparison_renders_and_switches_minutes():
    page = AppTest.from_file(str(PROJECT_ROOT / "streamlit_app.py")).run()
    assert page.radio[0].value == "Kumo replay"
    ranked = page.dataframe[0].value
    assert len(ranked) == 4
    assert ranked["Kumo score"].is_monotonic_decreasing
    summary = page.dataframe[1].value
    assert summary["Injected minutes caught"].tolist() == [2, 1]
    page.selectbox[0].select_index(1).run()
    assert not page.exception
    assert page.dataframe[2].value["Trades"].iloc[0] > 0


def test_replay_exposes_restart_evidence_and_trace_for_selected_alert():
    page = AppTest.from_file(str(PROJECT_ROOT / "streamlit_app.py")).run()
    assert not page.exception
    data = pd.read_parquet(PROJECT_ROOT / "data/demo/kumo_comparison.parquet")
    receipt = data.attrs["verified_replay"]
    assert receipt["alerts_utc"] == [t.isoformat() for t in data.index[data.kumo_alert]]
    assert receipt["scores_verified"] == data.kumo_score.count() == 40
    assert receipt["events"] == {"trade": 16059, "quote": 330480}

    for index in [0, 1]:
        page.selectbox[0].select_index(index).run()
        assert not page.exception
        minute = page.selectbox[0].value
        record = data.loc[minute]
        trace = next(e for e in page.expander if e.label == "Trace this alert to its source records")
        assert any(str(int(record.example_trade_id)) in item.value for item in trace.markdown)
        assert any(record.trade_received in item.value for item in trace.markdown)
        assert receipt["weights_sha256"] in trace.code[0].value


def test_threshold_view_reports_both_held_out_days_and_detectors():
    page = AppTest.from_file(str(PROJECT_ROOT / "streamlit_app.py")).run()
    page.radio[0].set_value("Threshold evaluation").run()
    assert not page.exception
    rows = page.dataframe[0].value
    assert set(rows["Test date (UTC)"]) == {"2019-08-01", "2019-09-01"}
    assert set(rows["Detector"]) == {"NVIDIA Kumo", "Four-signal statistical baseline"}
    assert len(rows) == 4
    page.selectbox[0].select("2019-09-01").run()
    assert not page.exception
