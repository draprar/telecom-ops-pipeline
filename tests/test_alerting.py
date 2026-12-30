import logging
from unittest.mock import MagicMock, patch

import pytest
import requests

from alerting import notify_on_failure


def _fake_context(exception="boom"):
    dag = MagicMock()
    dag.dag_id = "telecom_ops_etl"

    task_instance = MagicMock()
    task_instance.task_id = "load"
    task_instance.log_url = "http://localhost:8080/log?dag_id=telecom_ops_etl"

    return {
        "dag": dag,
        "task_instance": task_instance,
        "run_id": "manual__2026-08-30T10:00:00",
        "exception": exception,
    }


def test_skips_silently_when_webhook_url_not_set(monkeypatch):
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)

    with patch("alerting.requests.post") as mock_post:
        notify_on_failure(_fake_context())

    mock_post.assert_not_called()


def test_posts_discord_shaped_payload_by_default(monkeypatch):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://discord.com/api/webhooks/fake")
    monkeypatch.delenv("ALERT_WEBHOOK_TYPE", raising=False)

    with patch("alerting.requests.post") as mock_post:
        mock_post.return_value.raise_for_status.return_value = None
        notify_on_failure(_fake_context(exception=RuntimeError("db down")))

    mock_post.assert_called_once()
    url, kwargs = mock_post.call_args.args[0], mock_post.call_args.kwargs
    assert url == "https://discord.com/api/webhooks/fake"
    assert "content" in kwargs["json"]
    message = kwargs["json"]["content"]
    assert "telecom_ops_etl" in message
    assert "load" in message
    assert "RuntimeError" in message
    assert "db down" not in message
    assert "http://localhost" not in message


def test_posts_slack_shaped_payload_when_configured(monkeypatch):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://hooks.slack.com/services/fake")
    monkeypatch.setenv("ALERT_WEBHOOK_TYPE", "slack")

    with patch("alerting.requests.post") as mock_post:
        mock_post.return_value.raise_for_status.return_value = None
        notify_on_failure(_fake_context())

    _url, kwargs = mock_post.call_args.args[0], mock_post.call_args.kwargs
    assert "text" in kwargs["json"]


def test_never_raises_when_the_http_call_itself_fails(monkeypatch):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://discord.com/api/webhooks/fake")

    with patch(
        "alerting.requests.post",
        side_effect=requests.ConnectionError("no network"),
    ):
        notify_on_failure(_fake_context())  # must not raise


def test_never_raises_when_webhook_returns_error_status(monkeypatch):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://discord.com/api/webhooks/fake")

    response = MagicMock()
    response.status_code = 404
    http_error = requests.HTTPError()
    http_error.response = response

    with patch("alerting.requests.post") as mock_post:
        mock_post.return_value.raise_for_status.side_effect = http_error
        notify_on_failure(_fake_context())  # must not raise


def test_never_raises_when_airflow_context_is_incomplete(monkeypatch):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://discord.com/api/webhooks/fake")

    with patch("alerting.requests.post") as mock_post:
        notify_on_failure({})  # KeyError from _build_message must not raise

    mock_post.assert_called_once()
    payload = mock_post.call_args.kwargs["json"]["content"]
    assert "unknown-dag" in payload
    assert "unknown-task" in payload
    assert "unknown-run" in payload


@pytest.mark.parametrize(
    "exception",
    [
        RuntimeError("password=fake-password"),
        "password=secret",
        "postgresql://user:password@host/db",
    ],
)
def test_webhook_never_contains_exception_message_or_connection_details(
    monkeypatch, exception
):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://discord.com/api/webhooks/fake")
    context = _fake_context(exception=exception)
    context["source_record"] = {"customer": "private source data"}
    context["task_instance"].log_url = "https://airflow/log?token=private"
    with patch("alerting.requests.post") as mock_post:
        mock_post.return_value.raise_for_status.return_value = None
        notify_on_failure(context)

    payload = mock_post.call_args.kwargs["json"]["content"]
    for secret in (
        "fake-password",
        "password=secret",
        "postgresql://",
        "private source data",
        "token=private",
    ):
        assert secret not in payload


def test_failure_log_does_not_include_webhook_url(monkeypatch, caplog):
    webhook_url = "https://discord.com/api/webhooks/secret-token"
    monkeypatch.setenv("ALERT_WEBHOOK_URL", webhook_url)

    with (
        patch(
            "alerting.requests.post",
            side_effect=requests.ConnectionError(
                f"Failed to connect to {webhook_url}"
            ),
        ),
        caplog.at_level(logging.ERROR, logger="alerting"),
    ):
        notify_on_failure(_fake_context())

    assert webhook_url not in caplog.text
    assert "ConnectionError" in caplog.text


def test_http_error_log_includes_status_not_url(monkeypatch, caplog):
    webhook_url = "https://discord.com/api/webhooks/secret-token"
    monkeypatch.setenv("ALERT_WEBHOOK_URL", webhook_url)

    response = MagicMock()
    response.status_code = 404
    http_error = requests.HTTPError()
    http_error.response = response

    with (
        patch("alerting.requests.post") as mock_post,
        caplog.at_level(logging.ERROR, logger="alerting"),
    ):
        mock_post.return_value.raise_for_status.side_effect = http_error
        notify_on_failure(_fake_context())

    assert webhook_url not in caplog.text
    assert "HTTP 404" in caplog.text
