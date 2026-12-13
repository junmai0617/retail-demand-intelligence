# Chart Specifications

Owner: Analytics Engineer · Consumer: Insights Lead (`app/app.py`)

This document maps each of the seven required charts (Brief 5.1) to its query, its CSV export in `app/data/`, and the exact columns and aggregation the app should use. All CSVs come from the export cell of `notebooks/04_analysis_queries.py` and are re-exported whenever a Gold table changes.

## 1. Data files

All files are aggregated (no row-level data), about 110 KB in total. Load them with `Path(__file__).parent / "data"`.

| File | Grain | Columns | Source table | Used by |
|---|---|---|---|---|
| `channel_month.csv` | year × month × channel (72 rows) | invoice_year, invoice_month, invoice_month_name, Channel, lines, units, revenue | retail_analytics | Charts 1, 2 |
| `hourly_channel.csv` | year × hour × channel (124 rows) | invoice_year, invoice_hour, Channel, transactions, revenue | retail_analytics | Chart 3 |
| `category_channel.csv` | year × category × channel (72 rows) | invoice_year, Category, Channel, lines, return_lines, units, revenue | retail_analytics | Charts 4, 6 |
| `store_region_type.csv` | year × month × region × store type (480 rows) | invoice_year, invoice_month, Region, StoreType, stores, revenue | store_performance | Chart 5 |
| `category_weekly.csv` | category × week (1,260 rows) | Category, week_start, invoice_year, weekly_revenue, weekly_units, rolling_4wk_avg_revenue, rolling_4wk_avg_units | category_trends | Chart 7 |
| `reorder_alerts.csv` | SKU (20 rows) | StockCode, Description, Category, ReorderPoint, net_sold | retail_analytics (Q8) | Slide / optional table |
| `yoy_monthly.csv` | month (12 rows) | invoice_month, invoice_month_name, rev_2024, rev_2025, yoy_pct | retail_analytics (Q9) | Slide / optional table |

**Definitions.** `revenue` = net revenue = net_quantity × UnitPrice (returns already removed). `return_rate` = return_lines / lines (share of sales lines with at least one return). Non-merchandise codes (NULL Category) are excluded from category files.

**Rule for rates.** Never average a pre-computed rate. Sum the numerator and denominator after filtering, then divide. That is why `category_channel.csv` carries `return_lines` and `lines` rather than a rate.

## 2. Filters (one filter must drive ≥ 3 charts)

| Sidebar filter | Values | Applies to |
|---|---|---|
| **Year** (multiselect) | 2024, 2025 | Charts 1, 2, 3, 4, 5, 6, 7 |
| **Channel** (multiselect) | In-Store, Online, Mobile App | Charts 1, 2, 3, 4, 6 |
| **Category** (selectbox, Chart 7 only) | 12 categories, default "Gifts & Seasonal" | Chart 7 |

Apply the filters to each DataFrame **before** grouping. Charts 5 and 7 come from tables without a Channel column, so only Year applies to them. Add a note under those charts: "Channel filter not applicable."

## 3. Chart specifications

Every chart needs a title, labelled axes, a source note and a one-sentence interpretation built with an f-string from the filtered data (Brief 5.1).

### Chart 1 · Revenue by Channel

| | |
|---|---|
| Query / table | Q1 · retail_analytics |
| File | `channel_month.csv` |
| Type | Grouped bar: `px.bar(..., barmode="group")` |
| Aggregation | `groupby(["Channel", "invoice_year"])["revenue"].sum()` |
| X / Y / colour | X = Channel · Y = Net revenue ($) · colour = Year (cast to string) |
| Sort | Channels by total revenue, descending |
| Source note | `Source: retail_gold.retail_analytics (Q1)` |
| Interpretation | `f"{top} is the largest channel at {share:.1f}% of net revenue in the current selection."` |
| Check (all filters on) | In-Store 53.6% · Online 33.9% · Mobile App 12.5% |

### Chart 2 · Monthly Revenue Trend

| | |
|---|---|
| Query / table | Q2 · retail_analytics |
| File | `channel_month.csv` |
| Type | Dual line: `px.line(..., markers=True)` |
| Aggregation | `groupby(["invoice_year", "invoice_month", "invoice_month_name"])["revenue"].sum()` |
| X / Y / colour | X = Month 1–12 (tick labels = month names) · Y = Net revenue ($) · colour = Year |
| Source note | `Source: retail_gold.retail_analytics (Q2)` |
| Interpretation | `f"Revenue peaks in {peak_month}; {best_year} is higher in {n} of 12 months."` |
| Check | 2024 December = $1,817,802 (highest month) |

### Chart 3 · Hour-of-Day Demand Curve

| | |
|---|---|
| Query / table | Q3 · retail_analytics |
| File | `hourly_channel.csv` |
| Type | Area or line: `px.area` (or `px.line`) |
| Aggregation | `groupby(["invoice_hour", "Channel"])["revenue"].sum()` |
| X / Y / colour | X = Hour 0–23 · Y = Net revenue ($) · colour = Channel |
| Note | In-Store has no sales at 0–7 h and 22–23 h; fill missing hours with 0 so the x-axis stays continuous (0–23). |
| Source note | `Source: retail_gold.retail_analytics (Q3)` |
| Interpretation | `f"{ch} peaks at {hour}:00"` for each selected channel. |
| Check | Peaks: In-Store 13:00 · Online 21:00 · Mobile App 22:00 |

### Chart 4 · Top 10 Revenue Categories

| | |
|---|---|
| Query / table | Q4 · retail_analytics |
| File | `category_channel.csv` |
| Type | Horizontal bar: `px.bar(..., orientation="h")` |
| Aggregation | `groupby("Category")["revenue"].sum().nlargest(10)` |
| X / Y | X = Net revenue ($) · Y = Category, largest at the top (`yaxis={"categoryorder": "total ascending"}`) |
| Source note | `Source: retail_gold.retail_analytics (Q4)` |
| Interpretation | `f"{top} leads with ${rev:,.0f}, {pct:.0f}% more than #{10}, {last}."` (or similar) |
| Check | #1 Electronics Accessories $4,278,021 · #10 Food & Snacks $1,687,136 |

### Chart 5 · Store Performance Heatmap

| | |
|---|---|
| Query / table | Q5 · store_performance |
| File | `store_region_type.csv` |
| Type | Heatmap: `px.imshow(pivot, text_auto=".2s")` |
| Aggregation | `groupby(["Region", "StoreType"])["revenue"].sum()`, then `pivot(index="Region", columns="StoreType")` |
| X / Y / colour | X = StoreType · Y = Region · colour = Total net revenue ($) |
| Column order | Flagship, Standard, Outlet, Express |
| Filters | Year only (no Channel in store_performance) |
| Source note | `Source: retail_gold.store_performance (Q5)` |
| Interpretation | `f"{region} {stype} stores generate the most revenue (${rev:,.0f})."` |
| Check | Highest cell: Northeast · Standard $6,184,256 |
| Optional | Hover shows `stores` (store count) so totals are not misread as per-store values. |

### Chart 6 · Return Rate Heatmap

| | |
|---|---|
| Query / table | Q6 · retail_analytics |
| File | `category_channel.csv` |
| Type | Heatmap: `px.imshow(pivot, zmin=0, zmax=0.25, text_auto=".1%")` |
| Aggregation | `groupby(["Category", "Channel"])[["return_lines", "lines"]].sum()`, then `return_rate = return_lines / lines` |
| X / Y / colour | X = Channel · Y = Category · colour = Return rate, fixed scale 0–25% |
| Note | Keep `zmin=0, zmax=0.25` fixed so colours stay comparable when filters change (Brief 5.1 Step 5). |
| Source note | `Source: retail_gold.retail_analytics (Q6)` |
| Interpretation | `f"{cat} via {ch} has the highest return rate at {rate:.1%}."` |
| Check | Highest: Apparel & Accessories · Online 24.9% · Lowest: Food & Snacks · In-Store 1.0% |

### Chart 7 · Anomaly Highlight

| | |
|---|---|
| Query / table | Q7 · category_trends |
| File | `category_weekly.csv` |
| Type | Line (weekly revenue) plus a dashed line for the 4-week rolling average, with an annotation arrow |
| Data | Filter `Category == selected` (default Gifts & Seasonal) and Year; parse `week_start` as a date. No further aggregation (already one row per week). |
| X / Y | X = Week (week_start) · Y = Weekly net revenue ($) |
| Annotation | Find the peak week with `idxmax()` on weekly_revenue, then `fig.add_annotation(x=week, y=rev, text=f"{x_avg:.1f}× avg week", showarrow=True, arrowhead=2)`. Compute `x_avg = rev / filtered weekly_revenue.mean()`. |
| Source note | `Source: retail_gold.category_trends (Q7)` |
| Interpretation | `f"Week of {week:%b %d, %Y}: ${rev:,.0f}, {x_avg:.1f}× the average week for {cat}."` |
| Check (Gifts & Seasonal, both years) | Peak week 2024-12-16 · $189,234 · 7.2× average week ($26,216) |
| Grading | The arrow must be visible in `Chart7_anomaly.png` (Brief 8.1). |

## 4. Screenshots for `grading-artifacts/charts/`

Take them from the deployed app with all filters at their defaults (both years, all channels):

`Chart1_channel_revenue.png` · `Chart2_monthly_trend.png` · `Chart3_hourly_demand.png` · `Chart4_top_categories.png` · `Chart5_store_heatmap.png` · `Chart6_return_heatmap.png` · `Chart7_anomaly.png`

Before you screenshot, check that each chart matches its **Check** row above. If a number differs, the filter or the aggregation is wrong.
