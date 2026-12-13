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
