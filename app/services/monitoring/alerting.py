"""Alert service - sends notifications via email, Slack, webhooks."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import httpx
from loguru import logger

from config.settings import settings
from app.core.database import async_session_factory
from app.models.catalog import AlertLog


class AlertService:
    """Send alerts and notifications through various channels."""

    async def send_alert(
        self,
        title: str,
        message: str,
        severity: str = "error",
        alert_type: str = "general",
        source: str = "",
        channels: list[str] | None = None,
    ):
        """Send an alert through configured channels."""
        channels = channels or self._get_default_channels()

        # Log to database
        await self._log_alert(title, message, severity, alert_type, source)

        for channel in channels:
            try:
                match channel:
                    case "log":
                        self._log_to_console(title, message, severity)
                    case "email":
                        await self._send_email(title, message, severity)
                    case "slack":
                        await self._send_slack(title, message, severity)
                    case "webhook":
                        await self._send_webhook(title, message, severity, alert_type)
            except Exception as e:
                logger.error(f"Failed to send alert via {channel}: {e}")

    def _get_default_channels(self) -> list[str]:
        """Determine which channels are configured."""
        channels = ["log"]
        if settings.smtp_host:
            channels.append("email")
        if settings.slack_webhook_url:
            channels.append("slack")
        return channels

    def _log_to_console(self, title: str, message: str, severity: str):
        """Log alert to console."""
        log_func = getattr(logger, severity if severity in ("info", "warning", "error", "critical") else "error")
        log_func(f"[ALERT] {title}: {message}")

    async def _send_email(self, title: str, message: str, severity: str):
        """Send alert via email."""
        if not settings.smtp_host:
            return

        import smtplib
        from email.mime.text import MIMEText
        from email.mime.multipart import MIMEMultipart

        msg = MIMEMultipart()
        msg["From"] = settings.alert_email_from
        msg["To"] = settings.alert_email_to
        msg["Subject"] = f"[{severity.upper()}] {title}"

        body = f"""
        <h2>{title}</h2>
        <p><strong>Severity:</strong> {severity}</p>
        <p><strong>Time:</strong> {datetime.now(timezone.utc).isoformat()}</p>
        <p>{message}</p>
        """
        msg.attach(MIMEText(body, "html"))

        try:
            with smtplib.SMTP(settings.smtp_host, settings.smtp_port) as server:
                server.starttls()
                if settings.smtp_user:
                    server.login(settings.smtp_user, settings.smtp_password)
                server.send_message(msg)
            logger.info(f"Email alert sent: {title}")
        except Exception as e:
            logger.error(f"Email send failed: {e}")

    async def _send_slack(self, title: str, message: str, severity: str):
        """Send alert to Slack webhook."""
        if not settings.slack_webhook_url:
            return

        color_map = {"info": "#36a64f", "warning": "#ffcc00", "error": "#ff0000", "critical": "#8b0000"}
        payload = {
            "attachments": [{
                "color": color_map.get(severity, "#ff0000"),
                "title": title,
                "text": message,
                "ts": int(datetime.now(timezone.utc).timestamp()),
            }]
        }

        async with httpx.AsyncClient() as client:
            resp = await client.post(settings.slack_webhook_url, json=payload)
            if resp.status_code == 200:
                logger.info(f"Slack alert sent: {title}")
            else:
                logger.error(f"Slack alert failed: {resp.status_code}")

    async def _send_webhook(self, title: str, message: str, severity: str, alert_type: str):
        """Send alert to a generic webhook."""
        payload = {
            "title": title,
            "message": message,
            "severity": severity,
            "type": alert_type,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        logger.info(f"Webhook alert payload: {json.dumps(payload)}")

    async def _log_alert(self, title: str, message: str, severity: str, alert_type: str, source: str):
        """Log alert to database."""
        try:
            async with async_session_factory() as session:
                alert = AlertLog(
                    alert_type=alert_type,
                    severity=severity,
                    title=title,
                    message=message,
                    source=source,
                    notification_sent=True,
                )
                session.add(alert)
                await session.commit()
        except Exception as e:
            logger.error(f"Failed to log alert to database: {e}")
