# Retail Demand Intelligence

An end-to-end lakehouse analytics pipeline for a mid-size omnichannel retailer,
built on Databricks with PySpark and Delta Lake. Raw transaction, product, store
and returns data flows through a Medallion architecture (Bronze → Silver → Gold)
into business-ready tables that power an interactive Streamlit dashboard.

## Overview

Retailers lose revenue to stockouts, overstock and unmanaged returns. This project
turns raw point-of-sale data into reliable, query-ready analytics that answer
questions such as:

- Which channels and categories drive revenue, and how do they trend over time?
- When during the day and week does demand peak?
- Which stores and regions outperform, and which have the highest return rates?
- Which products are at their reorder point and need replenishment?
- Where do weekly anomalies and year-over-year shifts occur?

**Live dashboard:** https://retail-demand-intelligence-demo.streamlit.app/ (if it shows a sleep page, click the button to wake it up)

## Dashboard Preview

**Hour-of-day demand by channel:** In-Store peaks at 13:00, Online at 21:00 and Mobile App at 22:00, so staffing and promotions should follow a different clock for each channel.

![Hour-of-day demand curve](grading-artifacts/charts/Chart3_hourly_demand.png)

**Return rate by category and channel:** Apparel & Accessories bought Online has the highest return rate (24.9%), versus 1.0% for Food & Snacks bought In-Store.

![Return rate heatmap](grading-artifacts/charts/Chart6_return_heatmap.png)

**Weekly anomaly detection:** Gifts & Seasonal revenue in the week of Dec 16, 2024 was 7.2× an average week.

![Weekly anomaly highlight](grading-artifacts/charts/Chart7_anomaly.png)

## Team & My Role

Team project for ADSP 31011 at the University of Chicago. My role was **Insights Lead**.

**My contributions**
- Built the interactive Streamlit dashboard (`app/app.py`): seven Plotly charts on the Gold-layer query results, covering channel revenue, monthly trend, hourly demand, top categories, store performance, return rates and weekly anomalies.
- Added sidebar filters (year, channel, category) that drive all charts, with every rate recomputed from filtered totals so it stays correct.
- Wrote a data-driven one-sentence interpretation under each chart that updates with the filters, and deployed the dashboard to Streamlit Community Cloud.

## Architecture

| Layer  | Purpose | Key work |
|--------|---------|----------|
| Bronze | Raw ingestion | Load source files into Delta tables with ingest timestamp, source file and batch id; partitioned by year/month |
| Silver | Cleaning and integration | Apply quality rules (invalid quantity, price, date), flag guest checkouts, deduplicate products and stores, integrate returns without row fan-out, record a quality audit |
| Gold   | Business-ready tables | Build `retail_analytics` (fact table with 13 derived columns), `store_performance` (store × month) and `category_trends` (category × week) |
| Analysis | Queries and exports | Run nine business queries (Q1–Q9) and export results as CSV for the dashboard |
| App    | Visualization | Streamlit dashboard with Plotly charts, deployed on Streamlit Community Cloud |

## Tech Stack

- **Platform:** Databricks (Unity Catalog, Delta Lake)
- **Processing:** PySpark, Spark SQL
- **Visualization:** Streamlit, Plotly
- **Version control:** GitHub with branch protection and pull request reviews

## Getting Started

1. Run the notebooks in order (`01` → `04`) in a Databricks workspace.
2. Export the Gold query results to `app/data/` (done by `04_analysis_queries.py`).
3. Install dependencies and launch the dashboard locally:
   ```bash
   pip install -r app/requirements.txt
   streamlit run app/app.py

## Project Structure

```
retail-demand-intelligence/
├── notebooks/                   # Data pipeline and analysis notebooks
│   ├── 01_bronze_ingestion.py   # Raw files to Bronze Delta tables
│   ├── 02_silver_transform.py   # Cleaning, deduplication, returns integration
│   ├── 03_gold_aggregate.py     # Gold analytics tables (retail_analytics, store_performance, category_trends)
│   └── 04_analysis_queries.py   # Business queries Q1–Q9 and CSV exports for the dashboard
├── app/                         # Streamlit dashboard
│   ├── app.py
│   ├── requirements.txt
│   └── data/                    # Gold query results exported as CSV (dashboard data source)
├── docs/                        # Project documentation
│   ├── architecture.md          # Pipeline design and engineering decisions
│   └── chart_specs.md           # Dashboard chart specifications
├── grading-artifacts/           # Validation evidence
│   ├── pipeline/                # Bronze, Silver and Gold run screenshots
│   ├── queries/                 # Query result screenshots (Q1–Q9)
│   └── charts/                  # Dashboard chart screenshots
├── app_url.txt                  # Link to the deployed dashboard
├── .gitignore
└── README.md
```