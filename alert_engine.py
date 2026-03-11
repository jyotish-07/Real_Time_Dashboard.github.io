"""
alert_engine.py
Formats and dispatches security alerts to one or more output channels:
console, log file, webhook (Slack/Teams), and email stub.
"""

import json
import logging
import smtplib
from datetime import datetime
from email.mime.text import MIMEText

import requests

log = logging.getLogger(__name__)


# ─── Alert Channels Configuration ────────────────────────────
# Set environment variables or replace these defaults.

SLACK_WEBHOOK_URL  = ""          # e.g. "https://hooks.slack.com/services/..."
TEAMS_WEBHOOK_URL  = ""          # e.g. "https://outlook.office.com/webhook/..."
EMAIL_SMTP_HOST    = "smtp.gmail.com"
EMAIL_SMTP_PORT    = 587
EMAIL_FROM         = ""          # sender address
EMAIL_TO           = []          # list of recipient addresses
EMAIL_PASSWORD     = ""          # app password / SMTP credential
ALERT_LOG_FILE     = "alerts.log"


# ─── Severity colours for Slack ───────────────────────────────
SEVERITY_COLOUR = {
    "CRITICAL": "#FF0000",
    "HIGH":     "#FF8C00",
    "WARNING":  "#FFD700",
    "INFO":     "#36A64F",
}


class AlertEngine:
    """
    Central alert dispatcher.

    Call dispatch(event) with any enriched event dict that has
    alert=True to fan out notifications to all configured channels.
    """

    def __init__(
        self,
        enable_console=True,
        enable_file=True,
        enable_slack=False,
        enable_teams=False,
        enable_email=False,
    ):
        self.enable_console = enable_console
        self.enable_file    = enable_file
        self.enable_slack   = enable_slack and bool(SLACK_WEBHOOK_URL)
        self.enable_teams   = enable_teams and bool(TEAMS_WEBHOOK_URL)
        self.enable_email   = enable_email and bool(EMAIL_FROM)

        self._alert_count = 0

    # ── Public API ────────────────────────────────────────────

    def dispatch(self, event: dict):
        """Fan out an alert event to all enabled channels."""
        self._alert_count += 1
        alert_msg = self._format_plain(event)

        if self.enable_console:
            self._send_console(alert_msg, event.get("severity", "WARNING"))

        if self.enable_file:
            self._send_file(event)

        if self.enable_slack:
            self._send_slack(event)

        if self.enable_teams:
            self._send_teams(event)

        if self.enable_email:
            self._send_email(event)

    @property
    def alert_count(self):
        return self._alert_count

    # ── Formatters ────────────────────────────────────────────

    def _format_plain(self, event: dict) -> str:
        return (
            f"[ALERT #{self._alert_count}] "
            f"Severity={event.get('severity','?')} | "
            f"IP={event.get('ip_address','?')} | "
            f"Event={event.get('event_type','?')} | "
            f"Reason: {event.get('alert_reason','?')} | "
            f"Time={event.get('timestamp','?')}"
        )

    def _format_slack_payload(self, event: dict) -> dict:
        colour    = SEVERITY_COLOUR.get(event.get("severity", "WARNING"), "#FF8C00")
        timestamp = event.get("timestamp", datetime.utcnow().isoformat())

        return {
            "attachments": [
                {
                    "color": colour,
                    "title": f"🚨 Security Alert — {event.get('severity', 'ALERT')}",
                    "fields": [
                        {"title": "IP Address",  "value": event.get("ip_address", "?"),    "short": True},
                        {"title": "Event Type",  "value": event.get("event_type", "?"),    "short": True},
                        {"title": "Country",     "value": event.get("country", "?"),       "short": True},
                        {"title": "Username",    "value": event.get("username", "?"),      "short": True},
                        {"title": "Reason",      "value": event.get("alert_reason", "?"),  "short": False},
                    ],
                    "footer": f"Security Dashboard  •  {timestamp}",
                }
            ]
        }

    # ── Channels ──────────────────────────────────────────────

    def _send_console(self, message: str, severity: str):
        level = logging.CRITICAL if severity == "CRITICAL" else \
                logging.WARNING  if severity in ("HIGH", "WARNING") else \
                logging.INFO
        log.log(level, message)

    def _send_file(self, event: dict):
        try:
            with open(ALERT_LOG_FILE, "a") as f:
                f.write(json.dumps(event) + "\n")
        except OSError as e:
            log.error(f"Alert file write failed: {e}")

    def _send_slack(self, event: dict):
        payload = self._format_slack_payload(event)
        try:
            resp = requests.post(
                SLACK_WEBHOOK_URL,
                json=payload,
                timeout=5,
            )
            if resp.status_code != 200:
                log.warning(f"Slack returned {resp.status_code}: {resp.text}")
        except requests.RequestException as e:
            log.error(f"Slack webhook error: {e}")

    def _send_teams(self, event: dict):
        payload = {
            "@type":    "MessageCard",
            "@context": "http://schema.org/extensions",
            "summary":  "Security Alert",
            "title":    f"🚨 {event.get('severity','ALERT')}: {event.get('event_type','?')}",
            "text":     event.get("alert_reason", "Suspicious activity detected."),
            "sections": [
                {
                    "facts": [
                        {"name": "IP",      "value": event.get("ip_address", "?")},
                        {"name": "Country", "value": event.get("country", "?")},
                        {"name": "Time",    "value": event.get("timestamp", "?")},
                    ]
                }
            ],
        }
        try:
            resp = requests.post(TEAMS_WEBHOOK_URL, json=payload, timeout=5)
            if resp.status_code != 200:
                log.warning(f"Teams webhook {resp.status_code}: {resp.text}")
        except requests.RequestException as e:
            log.error(f"Teams webhook error: {e}")

    def _send_email(self, event: dict):
        subject = f"[SECURITY ALERT] {event.get('severity','?')} — {event.get('event_type','?')}"
        body = (
            f"A security alert has been triggered.\n\n"
            f"Reason:   {event.get('alert_reason','?')}\n"
            f"IP:       {event.get('ip_address','?')}\n"
            f"Country:  {event.get('country','?')}\n"
            f"Event:    {event.get('event_type','?')}\n"
            f"Username: {event.get('username','?')}\n"
            f"Time:     {event.get('timestamp','?')}\n"
        )
        msg = MIMEText(body)
        msg["Subject"] = subject
        msg["From"]    = EMAIL_FROM
        msg["To"]      = ", ".join(EMAIL_TO)

        try:
            with smtplib.SMTP(EMAIL_SMTP_HOST, EMAIL_SMTP_PORT) as server:
                server.starttls()
                server.login(EMAIL_FROM, EMAIL_PASSWORD)
                server.sendmail(EMAIL_FROM, EMAIL_TO, msg.as_string())
        except Exception as e:
            log.error(f"Email send failed: {e}")
