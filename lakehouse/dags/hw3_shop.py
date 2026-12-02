from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path("/opt/hw3/sql")
CONN_ID = "trino_shop"


def run_sql(filename, day=""):
    sql = (SQL_DIR / filename).read_text(encoding="utf-8")
    TrinoHook(trino_conn_id=CONN_ID).run(
        sql.replace("{{ ds }}", day), split_statements=True
    )


@dag(
    dag_id="hw3_shop",
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
)
def hw3_shop():
    @task
    def staging():
        run_sql("staging.sql")

    @task
    def intermediate():
        run_sql("intermediate.sql")

    @task
    def facts():
        run_sql("facts.sql", get_current_context()["ds"])

    @task
    def dimensions():
        run_sql("dimensions.sql")

    @task
    def check():
        day = get_current_context()["ds"]
        sql = (SQL_DIR / "check_day.sql").read_text(encoding="utf-8")
        violations = TrinoHook(trino_conn_id=CONN_ID).get_records(
            sql.replace("{{ ds }}", day)
        )
        if violations:
            raise ValueError(f"{day}: {violations}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()


hw3_shop()
