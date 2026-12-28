"""Task failure notifications. Keep credentials and exception payloads out of alerts."""
import json
import logging
import os
import smtplib
import ssl
from email.message import EmailMessage
from urllib.request import Request, urlopen

log = logging.getLogger(__name__)


def send_email(recipient, text):
    message = EmailMessage()
    message["Subject"] = "Air quality pipeline task failed"
    message["From"] = os.environ.get("ALERT_FROM") or os.environ["ALERT_SMTP_USER"]
    message["To"] = recipient
    message.set_content(text)
    with smtplib.SMTP(os.environ["ALERT_SMTP_HOST"], 587, timeout=10) as smtp:
        smtp.starttls(context=ssl.create_default_context())
        smtp.login(os.environ["ALERT_SMTP_USER"], os.environ["ALERT_SMTP_PASSWORD"])
        smtp.send_message(message)


def send_slack(webhook, text):
    if not webhook.startswith("https://hooks.slack.com/services/"):
        raise ValueError("Invalid Slack webhook")
    request = Request(webhook, data=json.dumps({"text": text}).encode(),
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=10) as response:
        if response.read().strip() != b"ok":
            raise RuntimeError("Slack rejected notification")


def notify_failure(context):
    ti = context["ti"]
    text = (f"Airflow failure | DAG {ti.dag_id} | task {ti.task_id} "
            f"| run {ti.run_id} | map index {ti.map_index} | attempt {ti.try_number}")
    log.error("%s", text)
    for key, sender in (("SLACK_WEBHOOK_URL", send_slack), ("ALERT_TO", send_email)):
        destination = os.getenv(key)
        if destination:
            try:
                sender(destination, text)
            except Exception as exc:
                log.error("Delivery via %s failed (%s)", key, type(exc).__name__)
