"""Retail Demand Intelligence dashboard.

Renders the seven required charts (Brief 5.1) from the Gold-layer CSV exports
in app/data/. No live warehouse connection is needed. Column definitions and
check values for every chart are in docs/chart_specs.md.
"""
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

DATA = Path(__file__).parent / "data"  # works locally and on Community Cloud
CHANNEL_ORDER = ["In-Store", "Online", "Mobile App"]
STORE_TYPE_ORDER = ["Flagship", "Standard", "Outlet", "Express"]
MONTH_ABBR = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
              "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

st.set_page_config(page_title="Retail Demand Intelligence", layout="wide")


@st.cache_data
def load(name, parse_dates=None):
    return pd.read_csv(DATA / f"{name}.csv", parse_dates=parse_dates)


channel_month = load("channel_month")
hourly_channel = load("hourly_channel")
category_channel = load("category_channel")
store_region_type = load("store_region_type")
category_weekly = load("category_weekly", parse_dates=["week_start"])
reorder_alerts = load("reorder_alerts")
yoy_monthly = load("yoy_monthly")


def footer(source, interpretation, note=None):
    st.markdown(f"**Interpretation:** {interpretation}")
    caption = f"Source: {source}"
    if note:
        caption += f" · {note}"
    st.caption(caption)


# ---------------------------------------------------------------- sidebar
st.sidebar.header("Filters")
years = st.sidebar.multiselect("Year", [2024, 2025], default=[2024, 2025])
channels = st.sidebar.multiselect("Channel", CHANNEL_ORDER, default=CHANNEL_ORDER)
st.sidebar.caption(
    "Year drives all seven charts. Channel drives Charts 1, 2, 3, 4 and 6 "
    "(Charts 5 and 7 come from Gold tables without a Channel column)."
)

if not years or not channels:
    st.warning("Select at least one year and one channel.")
    st.stop()

# Apply the sidebar filters before any aggregation (chart_specs.md §2).
cm = channel_month[channel_month["invoice_year"].isin(years)
                   & channel_month["Channel"].isin(channels)]
hc = hourly_channel[hourly_channel["invoice_year"].isin(years)
                    & hourly_channel["Channel"].isin(channels)]
cc = category_channel[category_channel["invoice_year"].isin(years)
                      & category_channel["Channel"].isin(channels)]
srt = store_region_type[store_region_type["invoice_year"].isin(years)]
cw = category_weekly[category_weekly["invoice_year"].isin(years)]

# ---------------------------------------------------------------- header
st.title("Retail Demand Intelligence")
st.caption("Net revenue = net quantity × unit price, after returns. "
           "Data: Gold-layer exports, Jan 2024 – Dec 2025.")

k1, k2, k3 = st.columns(3)
k1.metric("Net revenue", f"${cm['revenue'].sum():,.0f}")
k2.metric("Units sold (net)", f"{cm['units'].sum():,.0f}")
k3.metric("Return rate (lines)", f"{cc['return_lines'].sum() / cc['lines'].sum():.1%}")

# ---------------------------------------------------------------- Chart 1
left, right = st.columns(2)
with left:
    d = cm.groupby(["Channel", "invoice_year"], as_index=False)["revenue"].sum()
    d["Year"] = d["invoice_year"].astype(str)
    totals = d.groupby("Channel")["revenue"].sum().sort_values(ascending=False)
    fig = px.bar(d, x="Channel", y="revenue", color="Year", barmode="group",
                 category_orders={"Channel": list(totals.index)},
                 title="Chart 1 · Revenue by Channel",
                 labels={"revenue": "Net revenue ($)"})
    st.plotly_chart(fig, width="stretch")
    top, share = totals.index[0], totals.iloc[0] / totals.sum() * 100
    if len(totals) > 1:
        text = (f"{top} is the largest channel at {share:.1f}% of net revenue "
                "in the current selection.")
    else:
        text = f"{top} generated ${totals.iloc[0]:,.0f} of net revenue in the current selection."
    footer("retail_gold.retail_analytics (Q1)", text)

# ---------------------------------------------------------------- Chart 2
with right:
    d = cm.groupby(["invoice_year", "invoice_month"], as_index=False)["revenue"].sum()
    d["Year"] = d["invoice_year"].astype(str)
    fig = px.line(d, x="invoice_month", y="revenue", color="Year", markers=True,
                  title="Chart 2 · Monthly Revenue Trend",
                  labels={"invoice_month": "Month", "revenue": "Net revenue ($)"})
    fig.update_xaxes(tickmode="array", tickvals=list(range(1, 13)), ticktext=MONTH_ABBR)
    st.plotly_chart(fig, width="stretch")
    peak = d.loc[d["revenue"].idxmax()]
    text = (f"Revenue peaks in {MONTH_ABBR[int(peak['invoice_month']) - 1]} "
            f"{int(peak['invoice_year'])} at ${peak['revenue']:,.0f}")
    if len(years) == 2:
        wide = d.pivot(index="invoice_month", columns="invoice_year", values="revenue")
        n = int((wide[2025] > wide[2024]).sum())
        best, n = (2025, n) if n >= 6 else (2024, 12 - n)
        text += f"; {best} is higher in {n} of 12 months."
    else:
        text += "."
    footer("retail_gold.retail_analytics (Q2)", text)

# ---------------------------------------------------------------- Chart 3
left, right = st.columns(2)
with left:
    d = hc.groupby(["invoice_hour", "Channel"], as_index=False)["revenue"].sum()
    # In-Store has no sales at night; fill missing hours with 0 so the axis is 0–23.
    grid = pd.MultiIndex.from_product([range(24), channels],
                                      names=["invoice_hour", "Channel"])
    d = d.set_index(["invoice_hour", "Channel"]).reindex(grid, fill_value=0).reset_index()
    fig = px.line(d, x="invoice_hour", y="revenue", color="Channel", markers=True,
                  category_orders={"Channel": CHANNEL_ORDER},
                  title="Chart 3 · Hour-of-Day Demand Curve",
                  labels={"invoice_hour": "Hour of day (local time)",
                          "revenue": "Net revenue ($)"})
    fig.update_xaxes(dtick=2, range=[-0.5, 23.5])
    st.plotly_chart(fig, width="stretch")
    peaks = d.loc[d.groupby("Channel")["revenue"].idxmax()].set_index("Channel")
    parts = [f"{ch} peaks at {int(peaks.loc[ch, 'invoice_hour'])}:00"
             for ch in CHANNEL_ORDER if ch in peaks.index]
    footer("retail_gold.retail_analytics (Q3)",
           "; ".join(parts) + ", so staffing and promotions should follow "
           "different clocks by channel.")

# ---------------------------------------------------------------- Chart 4
with right:
    d = cc.groupby("Category", as_index=False)["revenue"].sum().nlargest(10, "revenue")
    fig = px.bar(d, x="revenue", y="Category", orientation="h",
                 title="Chart 4 · Top 10 Revenue Categories",
                 labels={"revenue": "Net revenue ($)", "Category": "Category"})
    fig.update_layout(yaxis={"categoryorder": "total ascending"})
    st.plotly_chart(fig, width="stretch")
    first, last = d.iloc[0], d.iloc[-1]
    gap = (first["revenue"] / last["revenue"] - 1) * 100
    footer("retail_gold.retail_analytics (Q4)",
           f"{first['Category']} leads with ${first['revenue']:,.0f}, "
           f"{gap:.0f}% more than #{len(d)}, {last['Category']}.")

# ---------------------------------------------------------------- Chart 5
left, right = st.columns(2)
with left:
    d = srt.groupby(["Region", "StoreType"], as_index=False).agg(
        revenue=("revenue", "sum"), stores=("stores", "max"))
    rev = d.pivot(index="Region", columns="StoreType", values="revenue")
    stores = d.pivot(index="Region", columns="StoreType", values="stores")
    cols = [c for c in STORE_TYPE_ORDER if c in rev.columns]
    rev, stores = rev[cols], stores[cols]
    fig = px.imshow(rev, text_auto=".2s", aspect="auto", color_continuous_scale="Blues",
                    title="Chart 5 · Store Performance Heatmap",
                    labels={"x": "Store type", "y": "Region",
                            "color": "Net revenue ($)"})
    fig.update_traces(
        customdata=stores.fillna(0).values,
        hovertemplate="%{y} · %{x}<br>Net revenue: $%{z:,.0f}"
                      "<br>Stores: %{customdata}<extra></extra>")
    st.plotly_chart(fig, width="stretch")
    best = d.loc[d["revenue"].idxmax()]
    footer("retail_gold.store_performance (Q5)",
           f"{best['Region']} {best['StoreType']} stores generate the most revenue "
           f"(${best['revenue']:,.0f} across {int(best['stores'])} stores).",
           note="Channel filter not applicable.")

# ---------------------------------------------------------------- Chart 6
with right:
    # Sum numerator and denominator after filtering, then divide (never average rates).
    d = cc.groupby(["Category", "Channel"], as_index=False)[["return_lines", "lines"]].sum()
    d["return_rate"] = d["return_lines"] / d["lines"]
    pivot = d.pivot(index="Category", columns="Channel", values="return_rate")
    pivot = pivot[[c for c in CHANNEL_ORDER if c in pivot.columns]]
    fig = px.imshow(pivot, zmin=0, zmax=0.25, text_auto=".1%", aspect="auto",
                    color_continuous_scale="Reds",
                    title="Chart 6 · Return Rate Heatmap",
                    labels={"x": "Channel", "y": "Category", "color": "Return rate"})
    fig.update_coloraxes(colorbar_tickformat=".0%")
    st.plotly_chart(fig, width="stretch")
    hi = d.loc[d["return_rate"].idxmax()]
    lo = d.loc[d["return_rate"].idxmin()]
    footer("retail_gold.retail_analytics (Q6)",
           f"{hi['Category']} via {hi['Channel']} has the highest return rate at "
           f"{hi['return_rate']:.1%}, versus {lo['return_rate']:.1%} for "
           f"{lo['Category']} via {lo['Channel']}.",
           note="Colour scale fixed at 0–25% so colours stay comparable across filters.")

# ---------------------------------------------------------------- Chart 7
st.subheader("Chart 7 · Anomaly Highlight")
categories = sorted(category_weekly["Category"].unique())
cat = st.selectbox("Category (Chart 7)", categories,
                   index=categories.index("Gifts & Seasonal"))
d = cw[cw["Category"] == cat].sort_values("week_start")

fig = go.Figure()
fig.add_trace(go.Scatter(x=d["week_start"], y=d["weekly_revenue"], mode="lines",
                         name="Weekly net revenue"))
fig.add_trace(go.Scatter(x=d["week_start"], y=d["rolling_4wk_avg_revenue"], mode="lines",
                         name="4-week rolling average", line={"dash": "dash"}))
peak = d.loc[d["weekly_revenue"].idxmax()]
x_avg = peak["weekly_revenue"] / d["weekly_revenue"].mean()
fig.add_annotation(x=peak["week_start"], y=peak["weekly_revenue"],
                   text=f"{x_avg:.1f}× avg week", showarrow=True, arrowhead=2,
                   ax=-60, ay=-30, font={"size": 13})
fig.update_layout(title=f"Chart 7 · Weekly Revenue — {cat}",
                  xaxis_title="Week (week_start)", yaxis_title="Weekly net revenue ($)",
                  legend={"orientation": "h", "y": -0.2})
st.plotly_chart(fig, width="stretch")
footer("retail_gold.category_trends (Q7)",
       f"Week of {peak['week_start']:%b %d, %Y}: ${peak['weekly_revenue']:,.0f}, "
       f"{x_avg:.1f}× the average week for {cat}.",
       note="Channel filter not applicable.")

# ---------------------------------------------------------------- Q8 / Q9 tables
with st.expander("Supporting tables · Q8 reorder alerts and Q9 year-over-year"):
    t1, t2 = st.columns(2)
    t1.markdown("**Q8 · SKUs at reorder point** (lowest net sold first)")
    t1.dataframe(reorder_alerts, hide_index=True)
    t2.markdown("**Q9 · Monthly revenue, 2024 vs 2025**")
    t2.dataframe(yoy_monthly.drop(columns="invoice_month"), hide_index=True,
                 column_config={
                     "invoice_month_name": "Month",
                     "rev_2024": st.column_config.NumberColumn("2024 ($)", format="%.0f"),
                     "rev_2025": st.column_config.NumberColumn("2025 ($)", format="%.0f"),
                     "yoy_pct": st.column_config.NumberColumn("YoY %", format="%.1f%%"),
                 })
    st.caption("Source: retail_gold.retail_analytics (Q8, Q9). "
               "These tables are not affected by the sidebar filters.")
