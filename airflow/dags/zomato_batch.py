"""
### Zomato batch pipeline

Daily run:

1. **reload_raw** - Snowflake stage se naye files RAW tables mein load (COPY INTO)
2. **dbt_build_core** - staging + marts models build aur test (AI models chhod kar)
3. **enrich_reviews** - AI se reviews enrich karna
4. **dbt_build_ai** - `tag:ai` wale dbt models build aur test
"""

from datetime import timedelta

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import dag, task

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
DBT = "/opt/airflow/dbt_venv/bin/dbt"
DBT_PROJECT = "/opt/airflow/dbt/zomato_dbt"
DBT_ARGS = f"--project-dir {DBT_PROJECT} --profiles-dir {DBT_PROJECT}"

STAGE = "@ZOMATO.RAW.ZOMATO_RAW_STAGE"

# Dimension-type tables: kharab rows skip karke load jaari rakho
LENIENT_TABLES = ["restaurants", "users", "food", "menu"]
# Fact-type tables: ek bhi kharab row ho to load fail karo
STRICT_TABLES = ["orders", "order_items", "reviews"]

COPY_RAW = (
    ["USE WAREHOUSE ZOMATO_WH"]
    + [
        f"COPY INTO ZOMATO.RAW.{t} FROM {STAGE}/{t}/ ON_ERROR = 'CONTINUE'"
        for t in LENIENT_TABLES
    ]
    + [f"COPY INTO ZOMATO.RAW.{t} FROM {STAGE}/{t}/" for t in STRICT_TABLES]
)


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
@dag(
    start_date=pendulum.datetime(2024, 1, 1, tz="Asia/Kolkata"),
    schedule="@daily",
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["zomato", "dbt", "snowflake"],
    doc_md=__doc__,
)
def zomato_batch():
    reload_raw = SQLExecuteQueryOperator(
        task_id="reload_raw",
        conn_id="snowflake_default",
        sql=COPY_RAW,
        split_statements=True,
        autocommit=True,
    )

    @task.bash
    def dbt_build_core() -> str:
        return f"{DBT} build --exclude tag:ai {DBT_ARGS}"

    @task.bash
    def enrich_reviews() -> str:
        return "python /opt/airflow/ai/enrich_reviews.py"

    @task.bash
    def dbt_build_ai() -> str:
        return f"{DBT} build --select tag:ai {DBT_ARGS}"

    reload_raw >> dbt_build_core() >> enrich_reviews() >> dbt_build_ai()


zomato_batch()