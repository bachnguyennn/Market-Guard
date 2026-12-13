import json
from pathlib import Path

import pandas as pd
import streamlit as st

SIGNALS = {
    "Median bid–ask spread (basis points)": "spread_bps",
    "One-minute VWAP return (%)": "price_return",
    "Dollar volume (USD)": "notional_volume",
    "Trade count": "trade_count",
}


def show_comparison(path: Path):
    st.subheader("NVIDIA Kumo Anomaly on BTC-USD")
    st.caption(
        "Offline experiment · July 1, 2019 · Coinbase trades and quotes from Tardis. "
        "Four minutes contain deliberately injected changes. All times are UTC."
    )
    if not path.is_file():
        st.info("The saved comparison is unavailable.")
        return
    data = pd.read_parquet(path)
    ranked = data.loc[data.kumo_alert].sort_values("kumo_score", ascending=False)
    st.write(
        "Kumo scored each minute using the preceding 99 minutes and the current minute. "
        "These four had the highest reconstruction error across return, dollar volume, trade count, and spread."
    )
    st.dataframe(
        ranked[["kumo_score", "event", "baseline_alert"]].rename(
            columns={
                "kumo_score": "Kumo score",
                "event": "Injected event",
                "baseline_alert": "Baseline also flagged",
            }
        ),
        width="stretch",
    )
    labelled = data.event.ne("Unlabelled")
    metrics = []
    for name, col in [("MarketGuard", "baseline_alert"), ("NVIDIA Kumo", "kumo_alert")]:
        metrics.append(
            {
                "Detector": name,
                "Alerts": int(data[col].sum()),
                "Injected minutes caught": int((data[col] & labelled).sum()),
                "Other alerts": int((data[col] & ~labelled).sum()),
            }
        )
    st.dataframe(pd.DataFrame(metrics), hide_index=True)
    st.caption(
        f"Each detector gets four alerts across {data.kumo_score.count()} scored minutes. "
        "Other alerts fall on recorded activity whose cause is unknown. "
        "MarketGuard scores returns and dollar volume. Kumo also sees trade count and spread."
    )
    choices = ranked.index.tolist()
    choices += [
        t for t in data.index[data.baseline_alert | data.kumo_alert] if t not in choices
    ]
    minute = st.selectbox(
        "Inspect a flagged minute (UTC)",
        choices,
        format_func=lambda t: t.strftime("%H:%M"),
    )
    row = data.loc[minute]
    detectors = [
        name
        for name, flag in [
            ("MarketGuard", row.baseline_alert),
            ("Kumo", row.kumo_alert),
        ]
        if flag
    ]
    st.write(f"{minute:%H:%M} UTC · Flagged by {' and '.join(detectors)} · {row.event}")
    st.caption(
        f"{int(row.quote_count):,} valid quote updates in this minute. "
        "The chart includes surrounding minutes for context."
    )
    st.dataframe(
        pd.DataFrame(
            [
                {
                    "VWAP return (%)": row.price_return * 100,
                    "Dollar volume (USD)": row.notional_volume,
                    "Trades": int(row.trade_count),
                    "Spread (bps)": row.spread_bps,
                    "MarketGuard score": row.baseline_score,
                    "Kumo score": row.kumo_score,
                }
            ]
        ),
        hide_index=True,
    )
    replay = data.attrs.get("verified_replay")
    if replay:
        with st.expander("Trace this alert to its source records"):
            start = minute - pd.Timedelta(minutes=replay["window_minutes"] - 1)
            st.write(
                f"Scoring window: {start:%H:%M} through {minute:%H:%M} UTC "
                f"({replay['window_minutes']} one-minute observations)."
            )
            st.caption(
                "Source rows below cover the selected minute before any injected change. "
                "Rows are numbered from 1 after the CSV header."
            )
            base = "https://datasets.tardis.dev/v1/coinbase"
            st.markdown(
                f"**Trades:** rows {int(row.trade_source_row):,}–{int(row.last_trade_row):,}. "
                f"First trade ID: {int(row.example_trade_id)}. "
                f"[Trade recording]({base}/trades/2019/07/01/BTC-USD.csv.gz)"
            )
            st.markdown(
                f"**Quotes:** rows {int(row.quote_source_row):,}–{int(row.last_quote_row):,}. "
                f"[Quote recording]({base}/quotes/2019/07/01/BTC-USD.csv.gz)"
            )
            st.write(
                f"First trade at {row.trade_received}: {row.source_amount} BTC at "
                f"${row.source_price}."
            )
            st.write(
                f"First valid quote at {row.quote_received}: bid ${row.source_bid_price}, "
                f"ask ${row.source_ask_price}."
            )
            st.code(
                f"Kafka topic  {replay['topic']}\n"
                f"First trade packet  partition 0, offset {int(row.trade_packet_offset)}\n"
                f"First quote packet  partition 1, offset {int(row.quote_packet_offset)}\n"
                f"Kumo checkpoint SHA-256  {replay['weights_sha256']}"
            )
        with st.expander("Worker restart verification"):
            st.write(
                f"The replay worker stopped after writing batch {replay['interrupted_batch']} to Delta. "
                f"A fresh worker recovered from the checkpoint in {replay['recovery_seconds']:.1f} seconds."
            )
            st.write(
                f"The uninterrupted and recovered runs matched on {replay['events']['trade']:,} trade "
                f"records, {replay['events']['quote']:,} quote updates, {replay['minutes_verified']} minute "
                f"aggregates, and all {len(replay['alerts_utc'])} Kumo alert timestamps."
            )
    label = st.selectbox("Market signal", list(SIGNALS), index=1)
    column = SIGNALS[label]
    nearby = data.loc[
        minute - pd.Timedelta(minutes=5) : minute + pd.Timedelta(minutes=5), column
    ]
    if column == "price_return":
        nearby = nearby * 100
    st.line_chart(nearby.rename(label), y_label=label)
    with st.expander("Minute scores and inputs"):
        st.dataframe(data)


def show_holdout(path: Path):
    st.subheader("How did July’s thresholds perform in August and September?")
    if not path.is_file():
        st.info("The saved threshold evaluation is unavailable.")
        return
    report = json.loads(path.read_text())
    st.write(
        "Each detector set its alert threshold at the 90th percentile of 40 July scores. "
        "Both then scored later BTC-USD recordings one minute at a time using return, "
        "dollar volume, trade count and bid–ask spread."
    )
    st.caption(
        "Each test interval contains a volume spike, a price drop and two spread changes. "
        "The two days supply 80 test minutes in total. Other alerts fall on minutes whose cause is unknown."
    )
    names = {"kumo": "NVIDIA Kumo", "baseline": "Four-signal statistical baseline"}
    rows = []
    for day, result in report["test_days"].items():
        for key, name in names.items():
            values = result["detectors"][key]
            rows.append(
                {
                    "Test date (UTC)": day,
                    "Detector": name,
                    "Scored minutes": result["eligible_minutes"],
                    "Injected events caught": f"{values['events_caught']} / {values['eligible_events']}",
                    "Other alerts": values["other_alerts"],
                    "Other alerts/hour": round(values["other_alerts_per_hour"], 1),
                    "Median CPU scoring (ms)": round(values["median_ms"], 2),
                }
            )
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
    st.caption(
        "Other alerts/hour uses eligible scored time. CPU timings include model loading for each Kumo call."
    )
    day = st.selectbox("Inspect alerts for a recording", list(report["test_days"]))
    hits = []
    for key, name in names.items():
        values = report["test_days"][day]["detectors"][key]
        for stamp in values["alerts_utc"]:
            hits.append(
                {
                    "Minute (UTC)": pd.Timestamp(stamp).strftime("%H:%M"),
                    "Detector": name,
                    "Injected event": stamp in values["caught_utc"],
                }
            )
    if hits:
        st.dataframe(
            pd.DataFrame(hits).sort_values(["Minute (UTC)", "Detector"]),
            hide_index=True,
        )
    else:
        st.info("Neither detector crossed its July threshold in this interval.")
    with st.expander("Calibration thresholds"):
        st.write(
            f"July 1, 2019 · Kumo reconstruction error: {report['thresholds']['kumo']:.4g} · "
            f"Statistical baseline score: {report['thresholds']['baseline']:.4g}."
        )
