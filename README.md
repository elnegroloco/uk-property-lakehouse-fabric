# UK Property Sales: End-to-End Data Engineering in Microsoft Fabric

An end-to-end data platform built on **Microsoft Fabric** using **6.5 million+ real property sales** from HM Land Registry (England and Wales, 2020 to 2026).

It covers the whole lifecycle: ingesting public files over HTTP, a **Bronze → Silver → Gold medallion architecture** in Delta Lake, **monthly change data capture (CDC)** with `MERGE`, a **star schema with SCD Type 2**, a **T-SQL serving layer** in a Fabric Warehouse, a **scheduled, monitored pipeline** with failure alerts, and a **Direct Lake Power BI report** secured with **row-level security**.

I built this while preparing for the **DP-700 (Fabric Data Engineer Associate)** exam. I wanted to use real, messy, medium-to-large data and make the kind of design decisions a production project needs.

<!-- SCREENSHOT: your main report view (County = All, Year = 2025). Save as docs/images/report-overview.png -->
![Power BI report](docs/images/report-overview.png)

---

## At a glance

| | |
|---|---|
| **Data** | HM Land Registry Price Paid Data: every residential sale in England and Wales |
| **Volume** | 6,590,526 sales in Silver and Gold (2020 to October 2026) |
| **Platform** | Microsoft Fabric (F2 capacity, UK South) |
| **Storage** | OneLake, Delta Lake tables in three lakehouses + one warehouse |
| **Processing** | PySpark notebooks, Spark SQL `MERGE`, T-SQL |
| **Orchestration** | Fabric Data Pipelines, monthly schedule, email alert on failure |
| **Modelling** | Star schema: 1 fact, 3 dimensions, SCD Type 2 on location |
| **Reporting** | Direct Lake semantic model, DAX measures, row-level security, Power BI |
| **Source control** | Fabric workspace synced to this GitHub repo |

---

## Architecture

![Architecture diagram](docs/diagrams/architecture.png)

**Flow:** HM Land Registry (HTTP) → Data pipelines → **Bronze** (raw files and raw tables) → **Silver** (cleaned, validated, CDC applied) → **Gold** (star schema) → **Warehouse** (reporting views and summary table) → **Semantic model** (Direct Lake) → **Power BI report**.

A master pipeline runs the monthly steps in order on the 3rd of each month and emails me if anything fails.

---

## The data

[HM Land Registry Price Paid Data](https://www.gov.uk/government/statistical-data-sets/price-paid-data-downloads) records every residential property sale in England and Wales.

- **Yearly files** (`pp-YYYY.csv`): the full history, one file per year
- **Monthly change file**: new, changed and deleted records, each marked with a `record_status`: **A** (add), **C** (change) or **D** (delete). It's published around the 20th working day of the following month.
- **No header row**, 16 columns, every value wrapped in quotes, and transaction IDs wrapped in braces
- **Category A** = standard market sales. **Category B** = additional sales (for example repossessions and buy-to-let), which distort "typical price" figures.

---

## How it works, layer by layer

### 1. Ingest (Data Pipelines)
- `pl_ingest_ppd_yearly` loops over an array of years (`ForEach`, in parallel with batch count 3) and copies each `pp-YYYY.csv` into `Files/landing/ppd/yearly` as a **binary** copy, so the raw file is stored exactly as received.
- `pl_ingest_ppd_monthly` takes `source_file` and `data_month` parameters and saves the change file as `pp-monthly-YYYY-MM.csv`, so every month's file is kept separately.

### 2. Bronze (`lh_bronze`): raw, but queryable
- Notebooks read the CSVs with an **explicit 16-column string schema**. Nothing is typed yet, so nothing can fail to parse at this stage.
- Lineage columns are added: `_source_file` and `_ingested_at`.
- **Monthly loads are idempotent:** each file is written with `replaceWhere = _source_file`. Rerunning a month **replaces** that month's rows instead of duplicating them.
- **Guards** fail the run early if the file is empty, or if it contains **no records that haven't been seen before** (meaning the source hasn't been updated yet).

<!-- SCREENSHOT (optional): Bronze table preview or the landing folder. Save as docs/images/bronze-tables.png -->

### 3. Silver (`lh_silver`): clean, validated, trustworthy
- **Cleaning:** braces stripped from IDs, prices cast to numbers, dates parsed, postcodes trimmed and upper-cased, blank text turned into nulls, codes turned into readable labels (property type, tenure, new build).
- **Hard rules** (for example a missing or invalid price or transfer date) send a row to `slv_ppd_quarantine` with a `dq_error` reason. **Nothing is silently dropped.**
- **Soft rules** flag rows but keep them: `is_valid_postcode` (regex check) and `is_price_outlier` (below £10k or above £10m).
- **Deduplication** with a window function, keeping one row per `transaction_id`.
- **Monthly CDC with `MERGE`:**
  - Duplicates within a batch are resolved by priority **D > C > A**, so a delete always wins.
  - `MERGE` clause order: **delete first**, then update, then insert. A delete for a row that doesn't exist is ignored.
  - Deletes skip data quality checks, because a delete only needs the ID.
  - I tested it with a **synthetic CDC batch** covering every scenario: change, delete, add, bad price, out-of-scope year, a delete for a row that never existed, and a duplicate delete. I checked each outcome with Delta `DESCRIBE HISTORY` and used `RESTORE` to roll back after testing.

<!-- SCREENSHOT: Delta history after the MERGE test (DESCRIBE HISTORY). Save as docs/images/delta-history.png -->
![Delta history](docs/images/delta-history.png)

### 4. Gold (`lh_gold`): star schema

![Star schema](docs/diagrams/star_schema.png)

| Table | Rows | Notes |
|---|---|---|
| `fact_sales` | 6,590,526 | Grain: one row per sale. Reconciles exactly to Silver. |
| `dim_location` | 1,189,871 | **SCD Type 2** by postcode. 38,344 postcodes have history. |
| `dim_date` | 4,018 | Every day from 2020-01-01 to 2030-12-31 |
| `dim_property` | 30 | **Junk dimension**: every combination of type × tenure × new build |

- **Why SCD Type 2 on location:** postcodes move between districts and counties when local government changes. For example, postcode DL6 3BJ was recorded under the district **Hambleton** and later under **North Yorkshire** after local government reorganisation. Type 2 keeps both versions, so a 2021 sale still reports under the district that existed at the time.
- **Point-in-time join:** each sale picks the postcode version where `valid_from ≤ transfer_date ≤ valid_to`.
- **Unknown member (`-1`):** 18,364 sales have no valid postcode. They map to `-1` instead of being dropped, so totals still reconcile.
- **Guards before every save:** row counts match Silver, no sale is missing a property key, every date key exists in `dim_date`, and each postcode has exactly one current version.

### 5. Serve (`wh_gold` Warehouse, T-SQL)
- `rpt.vw_sales`: a readable view over the star schema, using **cross-database three-part names** to query the Gold lakehouse from the warehouse.
- `rpt.agg_district_month`: a summary table (sales and price by month, district and property type), first built with `CTAS`.
- `rpt.usp_refresh_agg_district_month`: a **stored procedure** that rebuilds the summary inside a **transaction** (`BEGIN TRAN` → `DELETE` → `INSERT` → `COMMIT`), so the report never sees a half-refreshed table.
- **Reconciliation check:** `SUM(sales)` in the summary matches the row count of the view.

### 6. Semantic model and report
- **Direct Lake** semantic model (`sm_uk_property_sales`) over the Gold tables: no import, no scheduled refresh.
- Relationships are many-to-one and single direction. Keys and technical columns are hidden, and `dim_date` is marked as the date table.
- **DAX measures:** median price (market sales only), year-on-year %, a median that only shows when there are at least 100 sales, London vs outside London, and London's share of sales.
- **Why median, not average:** property prices are heavily skewed. A handful of £10m+ sales pull the average up, while the median reflects a typical sale.
- **"Market" measures** exclude Category B sales and outliers, so they represent typical open-market sales.

<!-- SCREENSHOT (optional): semantic model diagram view. Save as docs/images/semantic-model.png -->

---

## Orchestration

`pl_master_ppd_monthly` runs the whole monthly refresh:

**Set run_month → Ingest monthly file → Bronze append → Silver MERGE → Gold dim_location → Gold fact_sales → Refresh summary (stored procedure)**

- **Scheduled** for the 3rd of every month at 12:00 (London time).
- **`run_month` defaults to two months back.** The file for month M is published late in month M+1, so on 3 January the newest complete file is November's. A `data_month` parameter overrides this for backfills and reruns.
- **Every step depends on the previous step succeeding.**
- **Failure path:** if any step fails or is skipped → an **Outlook email** with the month and run ID → a **Fail** activity, so the run shows as failed in the Monitoring hub instead of "succeeded with errors".
- **Tested both paths:** a deliberately broken file name triggered the failure email, and a full real run completed in about 6 minutes.

<!-- SCREENSHOT: master pipeline canvas. Save as docs/images/pipeline-master.png -->
![Master pipeline](docs/images/pipeline-master.png)

<!-- SCREENSHOT: successful run, all green, in the Monitoring hub. Save as docs/images/pipeline-run-success.png -->
![Successful run](docs/images/pipeline-run-success.png)

<!-- SCREENSHOT (optional): failure email. CROP OUT your email address. Save as docs/images/failure-email.png -->

---

## Security

- **Row-level security:** a `London analyst` role filters `dim_location[County] = "GREATER LONDON"`. The filter flows through the relationship to `fact_sales`, so every visual shows only London. I tested it with **Test as role**.
- **Fixed identity for Direct Lake:** the model reads OneLake through one cloud connection instead of each viewer's identity (SSO). Viewers don't need direct access to the lakehouse, so they can't bypass RLS through the SQL endpoint, and security is managed in one place.
- RLS only applies to workspace **Viewers**. Admins, Members and Contributors can edit the model, so they see everything.
- **No secrets in this repo:** connections live in Fabric, not in code.

<!-- SCREENSHOT: report viewed as the London analyst role. Save as docs/images/rls-london-analyst.png -->
![RLS test](docs/images/rls-london-analyst.png)

---

## Monitoring and cost

I tracked usage with the **Microsoft Fabric Capacity Metrics app**:

- **0 throttling** and **0 rejected operations**, with 7-day average utilisation of about **85%** during the busiest build week. F2 was just big enough. A team would need F4 or larger.
- **Notebooks used about 76% of all compute.** The Power BI report used about 7%.
- **Lesson:** Spark cost follows **session time**, not data size. My smallest notebook (`dim_date`, 4,018 rows) cost more than my SCD2 notebook (1.2M rows), because its session stayed open while I developed it.
- The capacity is **paused** between sessions to control cost.

<!-- SCREENSHOT: Capacity Metrics, Compute page. Save as docs/images/capacity-metrics.png -->
![Capacity Metrics](docs/images/capacity-metrics.png)

---

## What the data shows

All figures are for **market sales** (Category A, excluding outliers).

- **2025:** median price **£300K**, up **3.1%** on 2024.
- **London 2025:** median **£530K**. Kensington and Chelsea has the highest median of any district with at least 100 sales (**£1,165,000**).
- **A composition effect:** nationally, flats look slightly **more** expensive than terraced houses (about £240K vs £230K in 2025). Yet flats are the **cheapest** type both **in** London and **outside** it. The reason: **34% of flat sales are in London**, compared with 2% of detached sales. The national average for flats is pulled up by where they're sold, not by what they are.

The SQL behind these findings is in [`sql/analysis/`](sql/analysis/).

---

## Challenges I hit (and how I fixed them)

- **F2 allows roughly one Spark session at a time.** A second notebook failed with `TooManyRequestsForCapacity`. Fix: stop sessions when finished, and run notebooks in sequence through the pipeline.
- **403 errors from the source.** The monthly copy built the URL without `.csv`. Fix: build the file name with `@concat()` and test the expression first.
- **"Test as role" isn't supported with SSO** on Direct Lake. Fix: switch the model to a fixed-identity cloud connection. This turned out to be the better design anyway (see Security).
- **Failure emails bounced** to an external address from a new tenant. Fix: send alerts to an address inside the tenant.

---

## Repository structure

Fabric syncs each workspace item to Git as a folder. Lakehouse and warehouse folders contain **definitions only, not data**.

```text
├── pl_ingest_ppd_yearly.DataPipeline/      # yearly ingest (ForEach over years)
├── pl_ingest_ppd_monthly.DataPipeline/     # monthly change file ingest
├── pl_master_ppd_monthly.DataPipeline/     # scheduled orchestration + failure alert
├── nb_brz_load_ppd.Notebook/               # Bronze: yearly files → table
├── nb_brz_load_ppd_monthly.Notebook/       # Bronze: monthly file → table (replaceWhere)
├── nb_profile_ppd.Notebook/                # data profiling
├── nb_slv_ppd_transactions.Notebook/       # Silver: cleaning, DQ rules, quarantine
├── nb_slv_merge_ppd_monthly.Notebook/      # Silver: CDC MERGE
├── nb_test_make_cdc_batch.Notebook/        # synthetic CDC test batch
├── nb_gold_dim_date.Notebook/
├── nb_gold_dim_property.Notebook/
├── nb_gold_dim_location.Notebook/          # SCD Type 2
├── nb_gold_fact_sales.Notebook/
├── nb_explore_gold.Notebook/
├── lh_bronze.Lakehouse/  lh_silver.Lakehouse/  lh_gold.Lakehouse/
├── wh_gold.Warehouse/                      # views, summary table, stored procedure
├── sm_uk_property_sales.SemanticModel/     # Direct Lake model, DAX measures (TMDL)
├── rpt_uk_property_market.Report/          # Power BI report
├── sql/analysis/                           # research queries behind the findings
└── docs/
    ├── diagrams/                           # architecture and star schema
    ├── images/                             # screenshots
    └── rpt_uk_property_market.pdf          # static export of the report
```


---

## Run it yourself

1. Create a Fabric workspace on a capacity (F2 is enough) and connect it to a fork of this repo (**Workspace settings → Git integration**). Fabric creates the items.
2. Create an **HTTP connection** to `https://price-paid-data.publicdata.landregistry.gov.uk/` and point the Copy activities at it.
3. Run `pl_ingest_ppd_yearly`, then the Bronze, Silver and Gold notebooks in order.
4. In `wh_gold`, run the scripts to create the `rpt` schema, view, summary table and stored procedure.
5. Run `pl_master_ppd_monthly` with a `data_month` (for example `2026-10`) to apply a monthly change file.
6. Open the semantic model, point it at your `lh_gold`, and open the report.


---

## About me

I'm **Victor Peters**, a business and data analyst moving into data engineering, preparing for the DP-700 exam. I built this project in public to learn Fabric properly and to show how I approach data problems.

[LinkedIn](https://www.linkedin.com/in/petersvictorc/) <!-- CHECK: replace with your profile URL -->

---

## Data licence

Contains HM Land Registry data © Crown copyright and database right 2026. This data is licensed under the [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/).

This repository contains no raw data files. All data is downloaded from the public source at run time.
