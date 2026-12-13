# Architecture
 
Pipeline design and engineering decisions for Retail Demand Intelligence (Team 3, ADSP 31011).
 
The project is a Medallion lakehouse on Databricks: raw Parquet files are copied into Bronze, cleaned and integrated in Silver, and joined into business-ready Gold tables. Nine Spark SQL queries read Gold, and their results are exported as CSV files that the Streamlit dashboard reads.
 
## 1. Data flow
 
```mermaid
flowchart LR
    subgraph RAW["Raw files (Unity Catalog volume)"]
        r1["transactions/*.parquet<br/>8 quarterly files"]
        r2["products.parquet"]
        r3["stores.parquet"]
        r4["returns.parquet"]
    end
    subgraph BRONZE["Bronze: retail_bronze"]
        b1["transactions<br/>987,739 rows"]
        b2["products<br/>624 rows"]
        b3["stores<br/>63 rows"]
        b4["returns<br/>73,617 rows"]
    end
    subgraph SILVER["Silver: retail_silver"]
        s1["unified_txns<br/>981,011 rows"]
        s2["products<br/>600 rows"]
        s3["stores<br/>60 rows"]
        s4["quality_audit"]
    end
    subgraph GOLD["Gold: retail_gold"]
        g1["retail_analytics<br/>981,011 rows"]
        g2["store_performance<br/>1,440 rows"]
        g3["category_trends<br/>1,260 rows"]
    end
    RAW -->|"01_bronze_ingestion.py"| BRONZE
    BRONZE -->|"02_silver_transform.py"| SILVER
    SILVER -->|"03_gold_aggregate.py"| GOLD
    GOLD -->|"04_analysis_queries.py<br/>Q1-Q9"| CSV["app/data/*.csv<br/>7 exports"]
    CSV --> APP["Streamlit dashboard<br/>app/app.py"]
```
 
Source location: `/Volumes/workspace/retail/raw/final_project_retail`. All tables live in the `workspace` catalog.
 
## 2. Layers
 
| Layer | Notebook | Tables | Write mode | Partitioning |
|---|---|---|---|---|
| Bronze | `01_bronze_ingestion.py` | `retail_bronze.transactions`, `products`, `stores`, `returns` | `append` + `mergeSchema` | `transactions` by `year`, `month` (from `InvoiceDate`) |
| Silver | `02_silver_transform.py` | `retail_silver.unified_txns`, `products`, `stores`, `quality_audit` | `overwrite` + `overwriteSchema` | `unified_txns` by `year`, `month` |
| Gold | `03_gold_aggregate.py` | `retail_gold.retail_analytics`, `store_performance`, `category_trends` | `overwrite` + `overwriteSchema` | `retail_analytics` by `invoice_year`, `invoice_month` |
| Analysis | `04_analysis_queries.py` | Reads Gold only; writes 7 CSV exports | CSV files | n/a |
| App | `app/app.py` | Reads `app/data/*.csv` | n/a | n/a |
 
**Bronze** is a faithful copy of the source. It keeps every row, including bad quantities, bad prices and out-of-range dates, and adds three metadata columns: `_ingest_timestamp`, `_source_file` (from `_metadata.file_path`) and `_batch_id`.
 
**Silver** applies the quality rules, deduplicates the two dimensions and integrates returns. `unified_txns` is the canonical fact table, with `returned_quantity`, `return_events`, `net_quantity`, `is_return` and `is_guest`.
 
**Gold** joins Silver into wide tables and computes every derived column once:
 
- `retail_analytics`: one row per Silver sales line, enriched with product and store columns, plus 13 derived columns (`invoice_date`, `invoice_year`, `invoice_month`, `invoice_month_name`, `invoice_dayofweek`, `invoice_hour`, `day_type`, `revenue`, `gross_revenue`, `is_return`, `has_partial_return`, `fully_returned`, `at_reorder_point`).
- `store_performance`: one row per store per month with `monthly_revenue`, `return_rate`, `regional_median_revenue` and `vs_regional_median_pct`.
- `category_trends`: one row per category per week (`week_start` is the Monday) with `weekly_revenue`, `weekly_units` and 4-week rolling averages.
 
## 3. Row counts by layer
 
| Table | Bronze | Silver | Gold |
|---|---|---|---|
| Transactions | 987,739 | 981,011 (`unified_txns`) | 981,011 (`retail_analytics`) |
| Products | 624 | 600 | joined into `retail_analytics` |
| Stores | 63 | 60 | joined into `retail_analytics` |
| Returns | 73,617 events | aggregated to 69,760 return keys | 69,540 lines flagged `is_return` |
| Aggregates | n/a | n/a | `store_performance` 1,440 · `category_trends` 1,260 |
 
Evidence: `grading-artifacts/pipeline/bronze_row_counts.png`, `silver_quality_audit.png`, `gold_row_counts.png`.
 
## 4. Data-quality rules at the Bronze → Silver boundary
 
The drop rules run in sequence, so each row is attributed to the first rule it fails. Every rule is written to `retail_silver.quality_audit`.
 
| Rule | Action | Rows before | Rows after | Affected |
|---|---|---|---|---|
| `Quantity <= 0` | drop | 987,739 | 984,282 | 3,457 |
| `UnitPrice <= 0` | drop | 984,282 | 981,813 | 2,469 |
| `InvoiceDate` outside 2024–2025 | drop | 981,813 | 981,011 | 802 |
| NULL `CustomerID` | keep, flag `is_guest` | 981,011 | 981,011 | 194,646 |
| Duplicate / stale products | keep latest `LastUpdated` per `StockCode` | 624 | 600 | 24 |
| Duplicate / stale stores | keep latest `LastUpdated` per `StoreID` | 63 | 60 | 3 |
| `StockCode` with no product match | retain with NULL product columns | 981,011 | 981,011 | 5,922 |
| Returns integration | aggregated left join | 981,011 | 981,011 | 69,540 |
| Orphan returns (return keys) | excluded by the left join | 69,760 | 69,540 | 220 |
 
## 5. Engineering decisions
 
| Decision | Why | What breaks without it |
|---|---|---|
| Bronze keeps every row and adds lineage columns | Any Silver number can be traced back to its source file and batch | Quality decisions could not be audited or changed later |
| All filtering happens in Silver, in a fixed order, with an audit table | One place to defend each rule and its row impact | Row counts between layers could not be reconciled |
| NULL `CustomerID` is flagged, not dropped | Guest checkouts are real sales | Every revenue figure would be understated by 194,646 lines |
| Dimensions are deduplicated on latest `LastUpdated`; text is trimmed and `Region` standardised with `initcap` | One row per key, and `Region` resolves to exactly five values | Gold joins would fan out and regional totals would split across spelling variants |
| Returns are aggregated to (`OriginalInvoiceNo`, `StockCode`) before the join | The returns table is at event grain; a sales line can have up to three return events | A direct join produces 984,868 rows instead of 981,011 (3,857 phantom rows; 3,454 return keys have more than one event), inflating units and revenue |
| Two assertions guard the returns join: row count unchanged, `net_quantity >= 0` | The notebook stops instead of writing a wrong table | A fan-out or an over-return would reach Gold unnoticed |
| `at_reorder_point` stays NULL when stock data is missing | "Unknown stock" is not the same as "stock is fine" | Unmatched codes would be reported as healthy inventory |
| Silver and Gold use `overwrite`; Bronze uses `append` | Silver and Gold can be rebuilt from Bronze at any time; Bronze simulates incremental ingestion | Re-running Silver or Gold would duplicate rows. Bronze must be run once per batch for the same reason |
| Gold materialises derived columns and two pre-aggregated tables | Queries and charts read the same pre-computed values | Each query would redefine revenue, weeks and flags, and results could drift apart |
| Gold ends with reconciliation checks that fail the notebook | Gold must agree with Silver on rows, units and revenue | A broken aggregate could be exported to the app |
| Session time zone is asserted to be UTC | `InvoiceDate` is stored in UTC and represents local shopping time | `invoice_hour` would shift and the hourly chart would be wrong |
| The app reads CSV exports, not a live warehouse | No access token in the repository, and no dependency on compute being awake | A stopped warehouse would mean no charts during the demo |
| Exports are one grain finer than each chart, and rates are recomputed from sums | Filters re-aggregate in pandas; averaging pre-computed rates would be wrong | Return rates would change incorrectly when a filter is applied |
 
## 6. From Gold to the dashboard
 
`04_analysis_queries.py` runs Q1–Q9 against Gold and writes seven CSV files to `/Volumes/workspace/retail/raw/app_exports`. They are committed to `app/data/` through a pull request and re-exported whenever a Gold table changes. The row-level `retail_analytics` table is never exported.
 
| File | Grain | Used by |
|---|---|---|
| `channel_month.csv` | year × month × channel | Charts 1, 2 |
| `hourly_channel.csv` | year × hour × channel | Chart 3 |
| `category_channel.csv` | year × category × channel | Charts 4, 6 |
| `store_region_type.csv` | year × month × region × store type | Chart 5 |
| `category_weekly.csv` | category × week | Chart 7 |
| `reorder_alerts.csv` | SKU (Q8) | Presentation slide |
| `yoy_monthly.csv` | month (Q9) | Presentation slide |
 
The app (`app/app.py`, Streamlit + Plotly) applies the sidebar filters before any aggregation. Year drives all seven charts; Channel drives Charts 1, 2, 3, 4 and 6. It is deployed on Streamlit Community Cloud from `main`; the URL is in `app_url.txt`. Column-level chart definitions are in [`chart_specs.md`](chart_specs.md).
 
## 7. Rebuilding the pipeline
 
1. Upload the source files to the volume and confirm the expected counts (Step 0 of the Bronze notebook).
2. Run `01_bronze_ingestion.py` once. It appends, so a second run would duplicate the batch.
3. Run `02_silver_transform.py`, then `03_gold_aggregate.py`. Both overwrite their tables and are safe to re-run.
4. Run `04_analysis_queries.py` to refresh the query outputs and the CSV exports, then commit the new CSV files to `app/data/`.
 