"""Failure alerts: always logged to ctl.alert_log, also sent to Slack when a webhook is set."""

from __future__ import annotations

import logging

import requests

from common.settings import get_settings

log = logging.getLogger(__name__)


def send(message: str, *, severity: str = "critical", dag_id: str | None = None, task_id: str | None = None,
         batch_id: str | None = None) -> None:
    from ingestion import control

    s = get_settings()
    channel = "log_only"
    if s.slack_webhook_url:
        try:
            requests.post(s.slack_webhook_url, json={"text": f":rotating_light: [{severity}] {message}"}, timeout=10)
            channel = "slack"
        except requests.RequestException as exc:   # an alert must never crash the pipeline
            log.warning("Slack alert failed: %s", exc)
    try:
        with control.connect(s.pg_dsn) as conn:
            control.log_alert(conn, severity=severity, message=message, dag_id=dag_id, task_id=task_id,
                              batch_id=batch_id, channel=channel)
    except Exception as exc:
        log.warning("Could not write ctl.alert_log: %s", exc)


def on_failure_callback(context) -> None:
    """Attach to default_args so every failed task raises an alert."""
    ti = context["task_instance"]
    exc = context.get("exception")
    send(f"{ti.dag_id}.{ti.task_id} (map {ti.map_index}) failed in run {context['run_id']}: {exc}",
         dag_id=ti.dag_id, task_id=ti.task_id, batch_id=context["run_id"])
