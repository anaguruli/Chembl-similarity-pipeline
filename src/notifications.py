"""Microsoft Teams failure notifications."""

from __future__ import annotations

import logging

import requests

from src.config import Settings

LOGGER = logging.getLogger(__name__)

IMAGE_BASE_URL = (
    "https://raw.githubusercontent.com/"
    "anaguruli/Chembl-similarity-pipeline/dev/assets"
)

DEMO_DAG_ID = "notification_demo"

DEMO_STAGES = {
    1: {
        "image": "entity_bronze.png",
        "title": "Motion detected near the similarity reactor.",
        "subtitle": "Something has been spotted in the Bronze layer.",
        "color": "Attention",
    },
    2: {
        "image": "entity_bronze2.png",
        "title": "The entity is getting closer on each failure...",
        "subtitle": "It has entered the Bronze layer.",
        "color": "Warning",
    },
    3: {
        "image": "entity_silver.png",
        "title": "The entity reached Silver...",
        "subtitle": "Fingerprint generation is no longer safe.",
        "color": "Warning",
    },
    4: {
        "image": "entity_gold.png",
        "title": "The entity reached Gold...",
        "subtitle": "Similarity calculations have been compromised.",
        "color": "Attention",
    },
    5: {
        "image": "entity_final.png",
        "title": "THE ENTITY HAS ARRIVED!!!",
        "subtitle": "Containment may be lost on the next failure.",
        "color": "Attention",
    },
}

DEFAULT_STAGE = {
    "image": "entity_judge.png",
    "title": "The entity is disappointed...",
    "subtitle": (
        "The pipeline has failed enough times that violence no longer seems "
        "necessary. It is simply disappointed in Ana Guruli and silently "
        "judges the pipeline."
    ),
    "color": "Attention",
}


def notify_failure(context) -> None:
    """Send an Adaptive Card notification to Microsoft Teams."""
    settings = Settings()

    if not settings.failure_webhook_url:
        LOGGER.warning(
            "FAILURE_WEBHOOK_URL is unset; failure notification skipped."
        )
        return

    task_instance = context["task_instance"]
    dag_id = context["dag"].dag_id

    if dag_id == DEMO_DAG_ID:
        stage = DEMO_STAGES.get(
            task_instance.try_number,
            DEFAULT_STAGE,
        )
    else:
        stage = DEFAULT_STAGE

    image_url = f"{IMAGE_BASE_URL}/{stage['image']}"

    card = {
        "type": "message",
        "attachments": [
            {
                "contentType": "application/vnd.microsoft.card.adaptive",
                "content": {
                    "$schema": (
                        "http://adaptivecards.io/schemas/"
                        "adaptive-card.json"
                    ),
                    "type": "AdaptiveCard",
                    "version": "1.5",
                    "body": [
                        {
                            "type": "TextBlock",
                            "text": (
                                "🚨 ChEMBL Similarity Pipeline Failure"
                            ),
                            "weight": "Bolder",
                            "size": "Large",
                            "color": stage["color"],
                        },
                        {
                            "type": "Image",
                            "url": image_url,
                            "size": "Large",
                            "height": "234px",
                            "width": "481px",
                        },
                        {
                            "type": "FactSet",
                            "facts": [
                                {
                                    "title": "Primary Suspect",
                                    "value": "Ana Guruli",
                                },
                                {
                                    "title": "DAG",
                                    "value": dag_id,
                                },
                                {
                                    "title": "Task",
                                    "value": task_instance.task_id,
                                },
                                {
                                    "title": "Run",
                                    "value": context["run_id"],
                                },
                                {
                                    "title": "Attempt",
                                    "value": str(
                                        task_instance.try_number
                                    ),
                                },
                            ],
                        },
                        {
                            "type": "TextBlock",
                            "text": stage["title"],
                            "weight": "Bolder",
                            "size": "Medium",
                            "wrap": True,
                        },
                        {
                            "type": "TextBlock",
                            "text": stage["subtitle"],
                            "wrap": True,
                        },
                    ],
                },
            }
        ],
    }

    response = requests.post(
        settings.failure_webhook_url,
        json=card,
        timeout=15,
    )

    response.raise_for_status()
