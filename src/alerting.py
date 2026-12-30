"""Sends a chat notification when an Airflow task fails, via
`on_failure_callback`.

Deliberately decoupled from any one chat platform: ALERT_WEBHOOK_TYPE picks
the payload shape ("discord" or "slack"), ALERT_WEBHOOK_URL is the webhook
URL itself. Swapping providers is a .env change, not a code change - the
two payload shapes are the only thing that differs between them.

A failing alert must never make DAG failure handling fail further. Failures
while reading the Airflow context or sending the webhook are caught and
logged, never re-raised. The exception message is not logged: requests
embeds the webhook URL (the secret) in both the message and the traceback.
"""

import logging
import os
import re

import requests

logger = logging.getLogger(__name__)

ALERT_WEBHOOK_URL_ENV = "ALERT_WEBHOOK_URL"
ALERT_WEBHOOK_TYPE_ENV = "ALERT_WEBHOOK_TYPE"
DEFAULT_WEBHOOK_TYPE = "discord"
REQUEST_TIMEOUT_SECONDS = 10

# Context lookup errors + JSON encoding + the requests hierarchy (HTTP,
# connection, timeout). Not a bare Exception: programming errors in this
# module should still surface instead of being swallowed for a green CI.
_ALERT_SEND_ERRORS = (
    KeyError,
    AttributeError,
    TypeError,
    ValueError,
    requests.RequestException,
)
_SAFE_IDENTIFIER = re.compile(r"[A-Za-z0-9_.:-]{1,100}\Z")


def _safe_identifier(value, fallback):
    if not isinstance(value, str) or not _SAFE_IDENTIFIER.fullmatch(value):
        return fallback
    return value


def _build_message(context: dict) -> str:
    dag = context.get("dag")
    task_instance = context.get("task_instance")
    dag_id = _safe_identifier(getattr(dag, "dag_id", None), "unknown-dag")
    task_id = _safe_identifier(
        getattr(task_instance, "task_id", None), "unknown-task"
    )
    run_id = _safe_identifier(context.get("run_id"), "unknown-run")
    exception = context.get("exception")
    if exception is None or isinstance(exception, str):
        exception_type = "UnknownError"
    else:
        exception_type = _safe_identifier(type(exception).__name__, "UnknownError")

    return (
        "\U0001F6A8 Airflow task failed\n"
        f"DAG: {dag_id}\n"
        f"Task: {task_id}\n"
        f"Run: {run_id}\n"
        f"Error type: {exception_type}\n"
    )


def _build_payload(message: str, webhook_type: str) -> dict:
    if webhook_type == "slack":
        return {"text": message}
    # Discord and anything else fall back to Discord's shape, since that's
    # the platform this was actually tested against end-to-end.
    return {"content": message}


def _log_alert_send_failure(webhook_type: str, exc: BaseException) -> None:
    status = getattr(getattr(exc, "response", None), "status_code", None)
    if status is not None:
        logger.error(
            "Failed to send failure alert via %s webhook (%s, HTTP %s) "
            "- continuing without raising.",
            webhook_type,
            type(exc).__name__,
            status,
        )
        return
    logger.error(
        "Failed to send failure alert via %s webhook (%s) "
        "- continuing without raising.",
        webhook_type,
        type(exc).__name__,
    )


def notify_on_failure(context: dict) -> None:
    """on_failure_callback entry point. Does not re-raise alert-path errors."""
    webhook_url = os.getenv(ALERT_WEBHOOK_URL_ENV)
    if not webhook_url:
        logger.info(
            "%s is not set - skipping failure alert.", ALERT_WEBHOOK_URL_ENV
        )
        return

    webhook_type = os.getenv(ALERT_WEBHOOK_TYPE_ENV, DEFAULT_WEBHOOK_TYPE).lower()

    try:
        message = _build_message(context)
        payload = _build_payload(message, webhook_type)
        response = requests.post(webhook_url, json=payload, timeout=REQUEST_TIMEOUT_SECONDS)
        response.raise_for_status()
        logger.info("Sent failure alert via %s webhook.", webhook_type)
    except _ALERT_SEND_ERRORS as exc:
        _log_alert_send_failure(webhook_type, exc)
