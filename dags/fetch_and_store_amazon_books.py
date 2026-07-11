from datetime import datetime, timedelta
from airflow import DAG
import requests
import pandas as pd
from bs4 import BeautifulSoup
import logging
from airflow.operators.python import PythonOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable

logger = logging.getLogger(__name__)

# config for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026,7,10),
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'fetch_and_store_amazon_books',
    default_args=default_args,
    description='A simple DAG to fetch book data from Amazon and store it in Postgres',
    schedule="0 8 * * *",   # Every day at 08:00
    catchup=False,          # Do not perform backfill
    tags=['amazonbooks'],
    max_active_runs=1
)

request_headers = {
    "Referer": 'https://www.amazon.com/',
    "Sec-Ch-Ua": "Not_A Brand",
    "Sec-Ch-Ua-Mobile": "?0",
    "Sec-Ch-Ua-Platform": "macOS",
    'User-agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/107.0.0.0 Safari/537.36'
}

# Helper function to parse price strings into float values
def parse_price(raw):
    if not raw:
        return None
    try:
        return float(raw.replace(',', ''))
    except ValueError:
        logger.warning("Could not parse price: %r", raw)
        return None
    
def parse_rating(raw):
    if not raw:
        return None
    try:
        return float(raw.split()[0])
    except ValueError:
        logger.warning("Could not parse rating: %r", raw)
        return None

# Task to fetch book data from Amazon and push it to XCom
def load_books_staging_table(num_books, ti):
    logger.info("Starting Amazon scraping. Target books: %d", num_books)
    base_url = "https://www.amazon.com/s?k=data+engineering+books"
    books = []
    seen_titles = set()
    MAX_PAGES = 5

    for page in range(1, MAX_PAGES + 1):
        if len(books) >= num_books:
            break

        url = f"{base_url}&page={page}"
        logger.info("Fetching page %d", page)

        try:
            response = requests.get(url, headers=request_headers, timeout=30)
            response.raise_for_status()

        except requests.exceptions.RequestException:
            logger.exception("Failed to fetch page %d", page)
            break

        if (
            "Robot Check" in response.text
            or "Enter the characters you see below" in response.text
        ):
            raise Exception("Amazon blocked the request with CAPTCHA.")

        soup = BeautifulSoup(response.text, "html.parser")
        results = soup.select('div[data-component-type="s-search-result"]')

        if not results:
            break

        added = 0

        for result in results:

            h2 = result.find("h2")
            if not h2:
                continue
            title = h2.get_text(" ", strip=True)

            if not title:
                continue

            if title in seen_titles:
                continue

            seen_titles.add(title)

            # Author
            author_links = result.select(
                "div.a-row.a-size-base.a-color-secondary a.a-link-normal"
            )
            authors = ", ".join(
                a.get_text(strip=True)
                for a in author_links
            )
            author = authors if authors else None

            # Price
            price = None
            whole = result.select_one("span.a-price-whole")
            fraction = result.select_one("span.a-price-fraction")
            if whole:
                price = whole.get_text(strip=True)
                if fraction:
                    price += fraction.get_text(strip=True)
            price = parse_price(price)

            # rating
            rating = None
            rating_span = result.select_one("span.a-icon-alt")
            if rating_span:
                rating = rating_span.get_text(strip=True)
            rating = parse_rating(rating)

            books.append(
                {
                    "Title": title,
                    "Author": author,
                    "Price": price,
                    "Rating": rating,
                }
            )

            added += 1

            if len(books) >= num_books:
                break

        logger.info("Page %d added %d books. Total=%d", page, added, len(books))

    if not books:
        raise ValueError("No books were collected from Amazon.")

    df = pd.DataFrame(books)
    df.drop_duplicates(subset=["Title"], inplace=True)

    # Convert all columns to object so None values are preserved
    df = df.astype(object).where(pd.notnull(df), None)

    logger.info("Final DataFrame contains %d books", len(df))

    rows = list(df.itertuples(index=False, name=None))
    database_target_columns = ['title','authors','price','rating']

    postgres_hook = PostgresHook(postgres_conn_id='airflow-postgres-db-postgres-1')
    postgres_hook.insert_rows(
        table='books_staging'
        , rows=rows
        , target_fields=database_target_columns
        , commit_every=1000
    )
    logger.info("Successfully inserted data into books_staging table.")

    ti.xcom_push(key="row_count", value=len(df))
    logger.info("Pushed row count to XCom: %d", len(df))

def has_rows(ti):
    row_count = ti.xcom_pull(
        task_ids="fetch_and_load_staging",
        key="row_count"
    )
    return row_count and row_count > 0

# create the tasks

# Use SQLExecuteQueryOperator to truncate the staging table in Postgres(if it doesn't exist)
truncate_staging_table_task = SQLExecuteQueryOperator(
    task_id='truncate_staging_table',
    conn_id='airflow-postgres-db-postgres-1',
    sql="""
    TRUNCATE TABLE books_staging;
    """,
    dag=dag,
)

# Use PythonOperator to fetch and load book data into the staging table
fetch_and_load_staging  = PythonOperator(
    task_id='fetch_and_load_staging',
    python_callable=load_books_staging_table,
    op_args=[int(Variable.get("AMAZON_BOOKS_FETCH_LIMIT", default_var=200))],
    dag=dag,
)

# Use ShortCircuitOperator to check if the row count in XCom is greater than 0
check_row_count_task = ShortCircuitOperator(
    task_id="check_row_count",
    python_callable=has_rows,
)


# Swap the staging table to production (if row_count in XCom is greater than 0)
swap_to_production_task = SQLExecuteQueryOperator(
    task_id='swap_to_production',
    conn_id='airflow-postgres-db-postgres-1',
    sql="""
    BEGIN; 
        TRUNCATE books; 
        INSERT INTO books (title, authors, price, rating)
        SELECT title, authors, price, rating FROM books_staging;
    COMMIT;
    """,
    dag=dag,
)

# establish task dependencies (sequential executions)
truncate_staging_table_task >> fetch_and_load_staging  >> check_row_count_task >> swap_to_production_task