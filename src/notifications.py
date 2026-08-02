"""Pipeline notification helpers."""

from __future__ import annotations

import logging

import requests

from src.config import Settings

LOGGER = logging.getLogger(__name__)


def notify_failure(context) -> None:
    """Send a notification when an Airflow task fails."""
    settings = Settings()

    if not settings.failure_webhook_url:
        LOGGER.warning("FAILURE_WEBHOOK_URL is unset; failure notification skipped")
        return

    message = {
        "text": (
            f"ChEMBL pipeline failed.\n"
            f"DAG: {context['dag'].dag_id}\n"
            f"Task: {context['task_instance'].task_id}\n"
            f"Run ID: {context['run_id']}"
        )
    }

    response = requests.post(
        settings.failure_webhook_url,
        json=message,
        timeout=15,
    )
    response.raise_for_status()
