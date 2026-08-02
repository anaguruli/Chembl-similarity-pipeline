from __future__ import annotations

from datetime import datetime, timezone, timedelta

from airflow.sdk import dag, task

from src.notifications import notify_failure

DEFAULT_ARGS = {
    "owner": "ana_guruli",
    "retries": 5,
    "retry_delay": timedelta(seconds=10),
    "on_retry_callback": notify_failure,
    "on_failure_callback": notify_failure,
}


@dag(
    dag_id="notification_demo",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["demo"],
)
def notification_demo():

    @task
    def fail():
        raise RuntimeError(
            "This task intentionally fails to demonstrate Teams notifications."
        )

    fail()


notification_demo()
