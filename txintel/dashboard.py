"""Business dashboard backed by the Gold Delta tables."""

import os
from decimal import Decimal
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError


ROOT = Path(os.getenv("DATA_ROOT", "/data"))
st.set_page_config(page_title="Transaction Intelligence", page_icon="▥", layout="wide")


def read(name):
    try:
        return DeltaTable(str(ROOT / name)).to_pandas()
    except TableNotFoundError:
        return pd.DataFrame()


def ratio(top, bottom):
    return f"{top / bottom:.1%}" if bottom else "—"


def money(value, currency):
    return f"{currency} {Decimal(int(value)) / 100:,.2f}"


@st.fragment(run_every=5)
def live():
    windows = read("gold_windows")
    quality = read("gold_quality")
    paying_customers = read("gold_paying_customers")
    timestamps = [data.updated_at.max() for data in (windows, quality, paying_customers) if not data.empty]
    st.caption(f"Last Gold update · {max(timestamps):%Y-%m-%d %H:%M:%S UTC}" if timestamps else "Waiting for the first Gold update")
    if windows.empty:
        st.info("Payment activity appears after Spark commits the first merchant windows.")
    else:
        filter_left, filter_right, filter_time = st.columns([1, 2, 2])
        currency = filter_left.selectbox("Currency", sorted(windows.currency.unique()))
        available = windows.loc[windows.currency == currency].copy()
        merchant = filter_right.selectbox("Merchant", ["All merchants", *sorted(available.merchant_id.unique())])
        lookback = filter_time.selectbox("Event time range", ["Latest 30 minutes", "Latest day", "All history"])
        duration = {"Latest 30 minutes": "30min", "Latest day": "1d"}.get(lookback)
        if duration:
            cutoff = available.window_end.max() - pd.Timedelta(duration)
            available = available.loc[available.window_start >= cutoff]
        rows = available if merchant == "All merchants" else available.loc[available.merchant_id == merchant]
        totals = rows[["successes", "failures", "refunds", "gross_minor", "refund_minor", "transaction_count"]].sum()
        kpis = st.columns(5)
        kpis[0].metric("Payment outcomes", f"{totals.transaction_count:,}")
        kpis[1].metric("Captured value", money(totals.gross_minor, currency))
        kpis[2].metric("Success rate", ratio(totals.successes, totals.transaction_count))
        kpis[3].metric("Failure rate", ratio(totals.failures, totals.transaction_count))
        refund_label = "refund" if totals.refunds == 1 else "refunds"
        kpis[4].metric("Refund value", money(totals.refund_minor, currency),
                       f"{totals.refunds:,} {refund_label} · {ratio(totals.refunds, totals.successes)} of captures",
                       delta_color="off")

        timeline = rows.groupby("window_start", as_index=False)[["successes", "failures", "refunds", "gross_minor", "refund_minor"]].sum()
        timeline["Captured"] = timeline.gross_minor.map(lambda value: int(value) / 100)
        timeline["Refunded"] = timeline.refund_minor.map(lambda value: int(value) / 100)
        activity = timeline.rename(columns={"successes": "Successes", "failures": "Failures", "refunds": "Refunds"})
        left, right = st.columns(2)
        left.subheader("Payment activity")
        right.subheader(f"Captured and refunded value · {currency}")
        left.altair_chart(timeline_chart(activity, ["Successes", "Failures", "Refunds"], "Events", bars=True), width="stretch")
        right.altair_chart(timeline_chart(timeline, ["Captured", "Refunded"], currency), width="stretch")

        merchants = rows.groupby("merchant_id", as_index=False)[["successes", "failures", "refunds", "gross_minor"]].sum()
        merchants["Success rate"] = [ratio(item.successes, item.successes + item.failures) for item in merchants.itertuples()]
        merchants["Captured value"] = merchants.gross_minor.map(lambda value: money(value, currency))
        anomalies = rows.loc[rows.anomaly.notna()].sort_values("window_start", ascending=False).head(10)
        left, right = st.columns(2)
        left.subheader("Merchant performance")
        left.dataframe(merchants.sort_values("gross_minor", ascending=False).drop(columns="gross_minor").rename(columns={
            "merchant_id": "Merchant", "successes": "Successes", "failures": "Failures", "refunds": "Refunds",
        }), hide_index=True, width="stretch")
        right.subheader("Recent anomalies")
        if anomalies.empty:
            right.info("No anomaly thresholds were met for this selection.")
        else:
            right.dataframe(anomalies[["window_start", "merchant_id", "anomaly", "failures", "refunds"]].rename(columns={
                "window_start": "Window (UTC)", "merchant_id": "Merchant", "anomaly": "Signal",
                "failures": "Failures", "refunds": "Refunds",
            }), hide_index=True, width="stretch")

    st.subheader("Distinct paying customers per merchant")
    if paying_customers.empty:
        st.caption("Waiting for customer counts from Gold.")
    else:
        st.caption("Counts unique customers with a successful payment in the selected window, across all currencies.")
        window_starts = paying_customers.window_start.drop_duplicates().sort_values(ascending=False).tolist()
        window_start = st.selectbox("Customer window (UTC)", window_starts,
                                   format_func=lambda value: value.strftime("%Y-%m-%d %H:%M:%S"))
        customer_window = paying_customers.loc[paying_customers.window_start == window_start]
        customer_rows = customer_window.sort_values(["paying_customers", "merchant_id"], ascending=[False, True])
        st.dataframe(customer_rows[["merchant_id", "paying_customers"]].rename(columns={
            "merchant_id": "Merchant", "paying_customers": "Paying customers",
        }), hide_index=True, width="stretch")

    st.subheader("Data quality · all transactions")
    if quality.empty:
        st.caption("No quality totals have been committed yet.")
    else:
        quality = quality.sort_values(["disposition", "reason"])
        st.dataframe(quality[["disposition", "reason", "count"]].rename(columns={
            "disposition": "Disposition", "reason": "Reason", "count": "Records",
        }), hide_index=True, width="stretch")


def timeline_chart(frame, measures, unit, bars=False):
    data = frame.melt(id_vars="window_start", value_vars=measures, var_name="Series", value_name="Value")
    chart = alt.Chart(data).encode(
        x=alt.X("window_start:T", scale=alt.Scale(type="utc"), title="Event window (UTC)"),
        y=alt.Y("Value:Q", title=unit),
        color=alt.Color("Series:N", scale=alt.Scale(domain=measures, range=["#087f70", "#bd5a34", "#6578a8"][:len(measures)]),
                        legend=alt.Legend(title=None, orient="bottom")),
        tooltip=[alt.Tooltip("window_start:T", title="UTC"), "Series:N", alt.Tooltip("Value:Q", format=",.2f")],
    )
    return (chart.mark_bar(size=12) if bars else chart.mark_line(point=True)).properties(height=220)


st.title("Transaction Intelligence")
live()
