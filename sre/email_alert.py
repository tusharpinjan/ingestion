"""Deliver pending warning and critical incident alerts through Gmail."""

import argparse
import json
import os
import smtplib
import ssl
import time
from contextlib import closing
from email.message import EmailMessage

from .db import connect, write


def send_pending(db, environ=None):
    """Send open warning and critical outbox entries not previously emailed."""
    environ = os.environ if environ is None else environ
    pending = db.execute(
        """
        SELECT o.event,o.message,i.result AS investigation FROM outbox o
        LEFT JOIN email_deliveries d ON d.event=o.event
        LEFT JOIN investigations i ON i.event=o.event
        WHERE d.event IS NULL
          AND json_extract(o.message, '$.state')='open'
          AND json_extract(o.message, '$.severity') IN ('warning','critical')
        ORDER BY o.rowid
        """
    ).fetchall()
    if not pending:
        return 0

    sender = environ.get("GMAIL_ADDRESS")
    password = environ.get("GMAIL_APP_PASSWORD")
    recipient = environ.get("ALERT_TO")
    missing = [
        name
        for name, value in (
            ("GMAIL_ADDRESS", sender),
            ("GMAIL_APP_PASSWORD", password),
            ("ALERT_TO", recipient),
        )
        if not value
    ]
    if missing:
        raise RuntimeError(
            "Set the following environment variables to send email alerts: "
            + ", ".join(missing)
        )

    sent = 0
    with smtplib.SMTP_SSL(
        "smtp.gmail.com",
        465,
        context=ssl.create_default_context(),
        timeout=30,
    ) as smtp:
        smtp.login(sender, "".join(password.split()))
        for row in pending:
            alert = json.loads(row["message"])
            message = EmailMessage()
            message["From"] = sender
            message["To"] = recipient
            message["Subject"] = (
                f"[Ingestion SRE][{alert['severity'].upper()}] {alert['scope']}"
            )
            content = [
                f"Incident: {alert['incident']}",
                f"Scope: {alert['scope']}",
                f"State: {alert['state']}",
                f"Severity: {alert['severity']}",
                f"Finding: {alert['reason']}",
                f"Evidence event: {alert['evidence']}",
                "Metrics: " + json.dumps(alert["metrics"], sort_keys=True),
            ]
            if row["investigation"]:
                investigation = json.loads(row["investigation"])
                content.extend(
                    [
                        "",
                        "Advisory (not an automated action):",
                        f"Source: {investigation['source']}",
                        f"Suggested next check: {investigation['next_check']}",
                        "Unconfirmed hypothesis: "
                        + investigation["unconfirmed_hypothesis"],
                        f"Investigation evidence event: {investigation['evidence']}",
                    ]
                )
            message.set_content("\n".join(content))
            refused = smtp.send_message(message)
            if refused:
                raise smtplib.SMTPRecipientsRefused(refused)
            with write(db):
                db.execute(
                    "INSERT INTO email_deliveries(event,sent_at) VALUES(?,?)",
                    (row["event"], int(time.time())),
                )
            sent += 1
    return sent


def main():
    parser = argparse.ArgumentParser(
        description="Send pending ingestion warning and critical email alerts"
    )
    parser.add_argument("--db", default="monitor.db")
    args = parser.parse_args()
    with closing(connect(args.db)) as db:
        print("Email alerts sent:", send_pending(db))


if __name__ == "__main__":
    main()
