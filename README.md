## Batch Data Ingestion Pipeline with Apache Airflow, PostgreSQL, and Docker

1. An Apache Airflow pipeline that scrapes book listings from Amazon search results and loads them into a PostgreSQL warehouse table. 
2. I built this as a small hands-on project to learn the foundational concepts of Airflow, PostgreSQL, Docker, and production data engineering patterns. 
3. It implements a full snapshot refresh strategy, replacing the target dataset on each pipeline execution.

## Architecture

![alt text](/images/architecture-data-flow.png)

**Stack:** Apache Airflow · PostgreSQL · Docker Compose · pgAdmin (for manual inspection)

**Inspired from:** - https://github.com/sunjana2199/amazon_books_data_pipeline

**Why a staging table instead of loading directly**

The table is expected to reflect the latest snapshot, not accumulate history, so each run replaces the previous day's data entirely rather than appending. 
The naive way to do that is `TRUNCATE` the live table and then load it. 

The problem: for however long the load takes, `books` is empty or partially filled, and anything reading it sees a broken table. If the load fails halfway through, it stays broken until the next successful run. 

Also, The approach is not idempotent. 
Idempotency: An operation is idempotent if running it once produces the same end state as running it five times. 

So instead, this pipeline loads into a disposable `books_staging` table first, validates it, and only then promotes it into `books` inside a single atomic transaction.

(Truncate-and-swap is the right tradeoff at this table's current size - a table with heavy concurrent read traffic at larger scale would be a candidate for a double-buffered table-rename swap instead, to avoid holding a lock on the live table at all.)

## Problems identified and how they were solved

**1. Passing large datasets through XCom**

Airflow's XCom mechanism is designed for small values passed between tasks.
The original version pushed the entire scraped DataFrame through XCom on every run, which bloats Airflow's metadata DB and doesn't scale.

Fix: the scraping task writes rows directly into `books_staging`. XCom now only carries a `row_count`, used purely as a signal for the downstream validation step.

**2. Row-by-row inserts**

The original insert loop called `PostgresHook.run()` once per row, a separate round trip to Postgres for every single book, which doesn't scale past a trivial row count.

Fix: replaced with `PostgresHook.insert_rows()`

**3. Untyped columns**

Price and rating were originally scraped and stored as raw strings (`"29.99"`, `"4.5 out of 5 stars"`). Storing them as `TEXT` "works" in the sense that nothing errors, but it silently removes the ability to do any numeric operation

Fix: added `parse_price()` / `parse_rating()` to coerce values to `float` at scrape time (schema-on-write, not schema-on-read).

**4. Silent zero-row failures**

A scraper returning zero rows (e.g., Amazon changes their page layout and the CSS selectors stop matching) would previously either crash ambiguously or, if not caught, get promoted straight into production.

Fix: row count is checked via a `ShortCircuitOperator` before the swap runs. A zero-row scrape halts the pipeline before `swap_to_production` ever executes.

## Design decisions worth calling out

- **Airflow Variable for the scrape row limit** (`AMAZON_BOOKS_FETCH_LIMIT`) -  keeps a frequently-tuned operational parameter changeable from the Airflow UI without a code deploy.
- **Schema (`db-objects.sql`) managed outside the DAG** - DDL is applied once, deliberately, rather than re-run implicitly on every DAG parse or execution.
- **max_active_runs=1** - prevents overlapping DAG runs from racing to load/truncate the same staging table concurrently.

## Docker Setup Changes

- pgAdmin data loss on `docker compose down`. Saved connections/queries lived only in anonymous, non-durable volume because there was no named volume for `/var/lib/pgadmin` 
- added `pgadmin-data:/var/lib/pgadmin` to persist across container recreation.
