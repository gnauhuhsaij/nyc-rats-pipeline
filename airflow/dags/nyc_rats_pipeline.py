"""Daily NYC Rats pipeline.

[extract_311, extract_inspections, extract_weather] >> dbt_deps
    >> dbt_source_freshness >> dbt_build >> verify_marts
"""

import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

EXTRACT_DIR = "/usr/local/airflow/include/extract"
DBT_DIR = "/usr/local/airflow/include/dbt/nyc_rats"


def dbt(command):
    return f"cd {DBT_DIR} && dbt {command} --profiles-dir profiles"


def verify_marts():
    """Fail the run if the marts are stale or suspiciously small."""
    sys.path.insert(0, EXTRACT_DIR)
    from snowflake_utils import get_connection

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT MAX(complaint_date), COUNT(*) FROM MARTS.FCT_DAILY_COMPLAINTS_WEATHER"
            )
            latest, n_days = cur.fetchone()
            cur.execute("SELECT COUNT(*) FROM MARTS.FCT_ZIP_MONTH")
            (n_zip_months,) = cur.fetchone()
    finally:
        conn.close()

    print(f"Latest complaint date: {latest} | days: {n_days} | zip-months: {n_zip_months}")
    if (datetime.now().date() - latest).days > 5:
        raise ValueError(f"Marts are stale: latest complaint date is {latest}")
    if n_days < 2000 or n_zip_months < 10000:
        raise ValueError("Marts have fewer rows than expected")


default_args = {
    "owner": "jiashu",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "nyc_rats_pipeline",
    description="Socrata + Open-Meteo -> Snowflake RAW -> dbt -> marts for the Streamlit app",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args=default_args,
    tags=["nyc-rats", "elt"],
) as dag:

    extract_311 = BashOperator(
        task_id="extract_311",
        bash_command=f"python {EXTRACT_DIR}/extract_311.py",
    )
    extract_inspections = BashOperator(
        task_id="extract_inspections",
        bash_command=f"python {EXTRACT_DIR}/extract_inspections.py",
    )
    extract_weather = BashOperator(
        task_id="extract_weather",
        bash_command=f"python {EXTRACT_DIR}/extract_weather.py",
    )

    dbt_deps = BashOperator(task_id="dbt_deps", bash_command=dbt("deps"))
    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness", bash_command=dbt("source freshness")
    )
    dbt_build = BashOperator(task_id="dbt_build", bash_command=dbt("build"))

    verify = PythonOperator(task_id="verify_marts", python_callable=verify_marts)

    [extract_311, extract_inspections, extract_weather] >> dbt_deps
    dbt_deps >> dbt_source_freshness >> dbt_build >> verify
