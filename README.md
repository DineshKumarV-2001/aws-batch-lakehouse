# Batch Data Lakehouse on AWS

A batch pipeline that pulls data from a REST API, lands it in S3, cleans and models it with PySpark on AWS Glue, and serves analytics tables through Athena. It follows the bronze, silver and gold (medallion) layer pattern.

The source data is small (DummyJSON demo API), but every stage is built the way I would build it for real volume: paginated extraction, partition-friendly file layout, Parquet output, and a cloud job for the heavy run.

## Architecture

```mermaid
flowchart LR
    A[DummyJSON REST API] -->|Python, 100 records per batch| B[(S3 Bronze<br/>raw JSON)]
    B -->|Glue + PySpark| C[(S3 Silver<br/>clean Parquet)]
    C -->|Glue + PySpark| D[(S3 Gold<br/>business tables)]
    C --> E[Glue Data Catalog]
    D --> E
    E --> F[Athena SQL]
```

## Tech stack

Python, boto3, requests, Amazon S3, IAM, AWS Glue (PySpark), Glue Data Catalog and crawler, Amazon Athena, Jupyter, Git.

## What each stage does

| Stage | What happens | Output |
|---|---|---|
| Extract | `extract/api-to-s3.py` pages through `products`, `users` and `carts` with `limit=100` and `skip`, uploading each batch to S3 before fetching the next. Logs the batch number, record count and running total. | `Bronze/<endpoint>/batch_N.json` |
| Bronze | Raw JSON exactly as received. Nothing is cleaned here, so any later mistake can be replayed from source. | 8 batch files across 3 endpoints |
| Silver | Glue job `bronze-to-silver` selects needed columns, flattens the user address, explodes each cart into one row per product, deduplicates on keys, and writes Parquet. | `Silver/products`, `Silver/users`, `Silver/carts` |
| Gold | Glue job `silver-to-gold` joins carts, users and products into analytics tables. | `Gold/product_performance`, `Gold/category_performance`, `Gold/customer_summary` |
| Query | A Glue crawler registers the Parquet tables in the Data Catalog, and Athena queries them with SQL. | Athena tables |

### Batch extraction results

| Endpoint | Records | Batches |
|---|---|---|
| products | 194 | 2 |
| users | 208 | 3 |
| carts | 208 | 3 |

### Gold tables

| Table | Grain | Main measures |
|---|---|---|
| `product_performance` | one row per product | total orders, units sold, gross sales, net sales |
| `category_performance` | one row per category | total orders, units sold, net sales |
| `customer_summary` | one row per customer | total orders, total items, total spent, average order value |

## Design decisions

- **Pagination even though the data is small.** Memory use depends on the batch size, not the dataset size. Each batch is written as its own file, which Spark can also read in parallel.
- **Found and fixed a bug.** My first extractor checked the stop condition before updating the fetched count, so it uploaded an empty extra batch for every endpoint. I fixed the loop order, and the logs now match the totals the API reports.
- **Idempotent reruns.** The extractor writes to fixed keys and the Glue jobs use overwrite mode, so rerunning never creates duplicates.
- **Sensitive data stays out of Silver.** The users data contains passwords, SSNs and card numbers. Silver selects only the columns the business needs, so those fields never leave Bronze.
- **No double-counted revenue.** Cart totals repeat on every item row after the explode, so summing them would count revenue several times. Gold sums item-level values instead.
- **Develop locally, run on Glue.** I wrote and tested the PySpark logic in a Jupyter notebook on 100-record samples to keep AWS cost low, then ran the same script on Glue for the full data.
- **Parquet for Silver and Gold.** Columnar storage keeps Athena scans small, and Athena charges by data scanned.

## Repository structure

```
.
├── extract/
│   └── api-to-s3.py              # paginated extractor, Bronze layer
├── transform/
│   └── sampling/                 # sample data and local Jupyter notebook
├── glue_jobs/
│   ├── bronze-to-silver.py       # Glue job, Silver layer
│   └── silver-to-gold.py         # Glue job, Gold layer
├── sql/
│   └── athena_queries.sql
├── docs/
│   └── screenshots/              # proof of each stage
├── .env.example                  # BUCKET_NAME=
├── requirements.txt
└── README.md
```

## How to run

**1. Extract to Bronze**
```bash
pip install requests boto3 python-dotenv
cp .env.example .env              # set BUCKET_NAME
aws configure                     # credentials with S3 access
python extract/api-to-s3.py
```

**2. Silver and Gold on Glue**
1. Create two Glue jobs from `glue_jobs/bronze-to-silver.py` and `glue_jobs/silver-to-gold.py`.
2. Settings used: G.1X workers, 2 workers, short timeout.
3. Add the job parameter `--bucket_key` with your bucket name.
4. Run `bronze-to-silver`, then `silver-to-gold`.

**3. Catalog and query**
1. Create a Glue crawler over the `Silver/` and `Gold/` folders, with a new database.
2. Run the crawler, then query the tables in Athena (set a query results location in S3 first).

Example queries:
```sql
SELECT category, net_sales
FROM category_performance
ORDER BY net_sales DESC;

SELECT firstname, lastname, total_spent, average_order_value
FROM customer_summary
ORDER BY total_spent DESC
LIMIT 10;

SELECT category, producttitle, net_sales,
       RANK() OVER (PARTITION BY category ORDER BY net_sales DESC) AS rank_in_category
FROM product_performance;
```

## Proof

| Stage | Screenshot |
|---|---|
| Batch extraction logs | ![Batch logs](docs/screenshots/01-batch-extraction-logs.png) |
| Bronze files in S3 | ![Bronze](docs/screenshots/02-s3-bronze.png) |
| Local notebook on sample data | ![Notebook](docs/screenshots/03-notebook-sampling.png) |
| Glue job runs | ![Glue](docs/screenshots/04-glue-job-runs.png) |
| Silver Data in S3 | ![Silver and Gold](docs/screenshots/05-s3-silver.png) |
| Gold Data in S3 | ![Silver and Gold](docs/screenshots/06-s3-gold.png) |
| Athena Customer Analysis query | ![Athena](docs/screenshots/07_cutomers_query.png) |
| Athena Customer Analysis query Results | ![Athena](docs/screenshots/08-customers_analysis.png) |
| Athena Product Analysis query | ![Athena](docs/screenshots/09_product_query.png) |
| Athena Customer Analysis query Results | ![Athena](10_product_analysis.png) |

## Limitations and what I would do at production scale

- **Full batch only.** Each run reloads everything. For a real source I would add incremental loading with a watermark or change data capture or use DLT (Data Load Tool).
- **Basic data quality.** Deduplication and column selection only. I would add row-count checks between layers, null thresholds and a quarantine path for bad records.
- **Manual orchestration.** The jobs are run in order by hand. In production I would schedule them with Airflow (I use Airflow in my next project) with retries and alerts.
- **No partitioning.** The data is tiny. At scale I would partition Silver and Gold by date.
- **Demo data.** DummyJSON is a fake dataset, so the analytics are illustrative.
