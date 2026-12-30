# FMCG Data Engineering Pipeline

An end-to-end Databricks pipeline that consolidates the data of an acquired child company (**Sports Bar**) into the analytics layer of its parent company (**AtliQon**), using the Medallion architecture.

The child company's raw CSV files are cleaned through Bronze, Silver and Gold layers, merged into the parent's Gold tables, and served through a sales dashboard and Genie.

## Architecture

```mermaid
flowchart LR
    subgraph VOL["Databricks Volume: fmcg.raw_bar.sportsbar"]
        L[CSV files / landing]
        P[processed]
    end

    subgraph CHILD["Child company: Sports Bar"]
        B[(Bronze)] --> S[(Silver)] --> CG[(Child Gold<br/>sb_dim_* / sb_fact_*)]
    end

    subgraph PARENT["Parent company: AtliQon"]
        PG[(Parent Gold<br/>dim_* / fact_orders)] --> V[vw_fact_orders_enriched]
    end

    L --> B
    L -. order files moved after load .-> P
    CG -- merge --> PG
    V --> D[AI/BI Dashboard]
    V --> G[Genie]
```

Files are stored in a Databricks Volume, and all tables are Delta tables in the `fmcg` catalog, governed by Unity Catalog.

## Tech Stack

- Databricks (notebooks, Volumes, Lakeflow Jobs, AI/BI Dashboards, Genie)
- PySpark and Spark SQL
- Delta Lake (`MERGE`, Change Data Feed, `COPY INTO`)
- Unity Catalog

## Repository Structure

```
├── notebooks/
│   ├── 1_setup/                      # Catalog, schemas, shared variables, date dimension
│   ├── 2_dimension_data_processing/  # Customers, products, gross price
│   └── 3_fact_data_processing/       # Full and incremental order loads
├── src/                              # Parent incremental load and reporting view
├── dashboard/                        # AtliQon Sales Insights dashboard
└── job config/                       # Lakeflow Job definition (YAML)
```

## Data Layers

| Layer | Purpose |
|---|---|
| Bronze | Raw CSV data with load timestamp, file name and file size |
| Silver | Cleaned, standardised and deduplicated data |
| Gold (child) | Business-ready Sports Bar tables (`sb_dim_*`, `sb_fact_orders`) |
| Gold (parent) | Consolidated tables for both companies |

## Data Cleaning

| Dataset | Transformations |
|---|---|
| Customers | Removes duplicates, trims and title-cases names, corrects misspelled city names, fills known missing cities, adds market, platform and channel |
| Products | Removes duplicates, fixes the "Protien" spelling, derives `division` and `variant`, generates `product_code` with SHA-256, replaces invalid IDs with `999999` |
| Gross price | Parses multiple date formats, converts negative prices to positive, sets non-numeric prices to 0, keeps one price per product per year |
| Orders | Drops rows with no quantity, parses multiple date formats, replaces invalid customer IDs with `999999`, removes duplicates |

## Fact Processing

**Full load** (run once for historical data)
1. Read order files from `landing/` and append them to Bronze.
2. Move the files to `processed/`.
3. Clean and merge into Silver and child Gold.
4. Aggregate daily orders to monthly and merge into the parent `fact_orders`.

**Incremental load** (for new files)
1. Load new files into Bronze and a staging table, then move them to `processed/`.
2. Process only the new records through Silver and child Gold.
3. Recalculate the monthly totals for the affected months, so late-arriving orders are counted correctly.
4. Merge into the parent `fact_orders` and drop the staging tables.

## Orchestration

The Lakeflow Job `FMCG Incremental Update` runs these tasks in order:

```
customers → products → gross price → orders (incremental)
```

It has a daily schedule of 11:00 PM IST, which is paused in the committed configuration.

## Serving Layer

- **View:** `fmcg.gold.vw_fact_orders_enriched` joins sales with date, customer, product and price data, and calculates revenue.
- **Dashboard:** total revenue, total quantity and top 10 products by revenue, with filters for year, quarter, month, channel and category.
- **Genie:** natural-language questions on the Gold data.

## Setup

**Prerequisites:** a Databricks workspace with Unity Catalog. The parent tables `dim_customers`, `dim_products`, `dim_gross_price` and `fact_orders` must already exist in `fmcg.gold`. Their creation scripts and the source CSV files are not included in this repository.

1. Import the contents of `notebooks/` into `/Workspace/consolidated_pipeline/`, so that `1_setup`, `2_dimension_data_processing` and `3_fact_data_processing` sit directly inside it.
2. Run `1_setup/setup_catalogs`.
3. Create the schema `fmcg.raw_bar` and the volume `sportsbar`, then upload the files:

   ```
   /Volumes/fmcg/raw_bar/sportsbar/
   ├── customers/*.csv
   ├── products/*.csv
   ├── gross_price/*.csv
   └── orders/
       ├── landing/*.csv
       └── processed/
   ```

4. Run `1_setup/dim_date_table_creation` (covers January 2024 to December 2025).
5. Run the three dimension notebooks in order, with the `data_source` parameter in lowercase (`customers`, `products`, `gross_price`).
6. Run `3_fact_data_processing/1_full_load_fast_processing`.
7. Create the view using `src/denormalise_table_query_fmcg`.
8. Import the dashboard from `dashboard/`.
9. For new data, add files to `orders/landing/` and run the job.

To load incremental parent company data, upload `fact_orders.csv` to `/Volumes/fmcg/gold/parent_incremental_update/` and run `src/incremental_data_parent_company_query`.
