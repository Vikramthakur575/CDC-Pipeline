"""
Orchestrates the transformation layer on a schedule:
  1. Sanity-check that Iceberg's mirrored order count hasn't drifted too far
     from the live Postgres source (catches a stalled/crashed Spark job).
  2. dbt run  — rebuild staging + mart models.
  3. dbt test — enforce data quality rules.

Each task retries twice on failure before alerting. In a real deployment,
`alert_on_failure` would post to Slack/PagerDuty instead of just logging.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

ROW_COUNT_DRIFT_TOLERANCE = 5  # allow a small lag since Spark streams asynchronously

DBT_PROJECT_DIR = "/opt/airflow/dbt_project"
DBT_PROFILES_DIR = "/opt/airflow/dbt_profiles"

# Prepares the profiles directory: copies profiles_docker.yml (the
# container-internal profile, pointing at Trino's Docker service name) into
# place as plain profiles.yml. Done as a shell step rather than a separate
# bind mount, since Docker Desktop on Windows was unreliably turning a
# single-file mount into an empty directory instead.
PREP_PROFILES = (
    f"rm -rf {DBT_PROFILES_DIR} && "
    f"mkdir -p {DBT_PROFILES_DIR} && "
    f"cp {DBT_PROJECT_DIR}/profiles_docker.yml {DBT_PROFILES_DIR}/profiles.yml"
)


def check_row_counts(**_context):
    """Compare live Postgres order count against Iceberg's mirrored count."""
    import psycopg2
    import trino

    pg_conn = psycopg2.connect(
        host="postgres", port=5432, dbname="shopdb", user="appuser", password="apppass"
    )
    pg_cur = pg_conn.cursor()
    pg_cur.execute("SELECT count(*) FROM orders")
    pg_count = pg_cur.fetchone()[0]
    pg_cur.close()
    pg_conn.close()

    trino_conn = trino.dbapi.connect(
        host="trino", port=8080, user="airflow", catalog="iceberg", schema="shop"
    )
    trino_cur = trino_conn.cursor()
    trino_cur.execute("SELECT count(*) FROM orders")
    iceberg_count = trino_cur.fetchone()[0]
    trino_cur.close()

    drift = abs(pg_count - iceberg_count)
    print(f"Postgres orders: {pg_count} | Iceberg orders: {iceberg_count} | drift: {drift}")

    if drift > ROW_COUNT_DRIFT_TOLERANCE:
        raise ValueError(
            f"Row count drift ({drift}) exceeds tolerance ({ROW_COUNT_DRIFT_TOLERANCE}). "
            f"The Spark streaming job may be stalled or crashed."
        )


def alert_on_failure(context):
    """Stand-in for a real paging integration (Slack webhook, PagerDuty, etc.)."""
    ti = context["task_instance"]
    print(
        f"🚨 ALERT: task '{ti.task_id}' in DAG '{ti.dag_id}' failed after all retries. "
        f"In production this would notify on-call via Slack/PagerDuty."
    )


default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": alert_on_failure,
}

with DAG(
    dag_id="dbt_orders_pipeline",
    default_args=default_args,
    description="Row-count sanity check, then dbt run + dbt test on the orders lakehouse",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["dbt", "cdc-pipeline"],
) as dag:

    check_counts = PythonOperator(
        task_id="check_row_counts",
        python_callable=check_row_counts,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"{PREP_PROFILES} && cd {DBT_PROJECT_DIR} && DBT_PROFILES_DIR={DBT_PROFILES_DIR} dbt run",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"{PREP_PROFILES} && cd {DBT_PROJECT_DIR} && DBT_PROFILES_DIR={DBT_PROFILES_DIR} dbt test",
    )

    check_counts >> dbt_run >> dbt_test