import json
import smtplib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from sre.db import connect
from sre.email_alert import send_pending
from sre.monitor import record


class EmailAlertTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = connect(Path(directory.name) / "db")
        self.addCleanup(self.db.close)
        self.environ = {
            "GMAIL_ADDRESS": "sender@gmail.com",
            "GMAIL_APP_PASSWORD": "app-password",
            "ALERT_TO": "oncall@example.com",
        }
        record(self.db, "warning", "batch:daily", 100, "sor_timeout")

    def test_sends_and_records_open_warning_once(self):
        with patch("sre.email_alert.smtplib.SMTP_SSL") as smtp_factory:
            smtp_factory.return_value.__enter__.return_value.send_message.return_value = {}
            self.assertEqual(send_pending(self.db, self.environ), 1)
            self.assertEqual(send_pending(self.db, self.environ), 0)

        smtp_factory.assert_called_once()
        self.assertEqual(smtp_factory.call_args.args[:2], ("smtp.gmail.com", 465))
        smtp = smtp_factory.return_value.__enter__.return_value
        smtp.login.assert_called_once_with("sender@gmail.com", "app-password")
        message = smtp.send_message.call_args.args[0]
        self.assertEqual(message["To"], "oncall@example.com")
        self.assertIn("[WARNING] batch:daily", message["Subject"])
        self.assertEqual(
            self.db.execute("SELECT event FROM email_deliveries").fetchone()[0],
            "warning",
        )

    def test_email_includes_investigation_advice(self):
        self.db.execute(
            "INSERT INTO investigations VALUES(?,?)",
            (
                "warning",
                json.dumps(
                    {
                        "source": "openrouter",
                        "next_check": "check_source_health",
                        "unconfirmed_hypothesis": "synthetic_source_delay",
                        "evidence": "warning",
                        "knowledge_id": None,
                    }
                ),
            ),
        )
        with patch("sre.email_alert.smtplib.SMTP_SSL") as smtp_factory:
            smtp_factory.return_value.__enter__.return_value.send_message.return_value = {}
            self.assertEqual(send_pending(self.db, self.environ), 1)

        content = smtp_factory.return_value.__enter__.return_value.send_message.call_args.args[
            0
        ].get_content()
        self.assertIn("Source: openrouter", content)
        self.assertIn("Suggested next check: check_source_health", content)
        self.assertIn("Unconfirmed hypothesis: synthetic_source_delay", content)
        self.assertIn("not an automated action", content)

    def test_missing_configuration_is_reported(self):
        with self.assertRaisesRegex(RuntimeError, "ALERT_TO"):
            send_pending(self.db, {})

    def test_smtp_failure_leaves_alert_pending(self):
        with patch("sre.email_alert.smtplib.SMTP_SSL") as smtp_factory:
            smtp = smtp_factory.return_value.__enter__.return_value
            smtp.send_message.return_value = {"oncall@example.com": (550, b"rejected")}
            with self.assertRaises(smtplib.SMTPRecipientsRefused):
                send_pending(self.db, self.environ)

        self.assertEqual(
            self.db.execute("SELECT count(*) FROM email_deliveries").fetchone()[0], 0
        )
        self.assertEqual(
            json.loads(
                self.db.execute(
                    "SELECT message FROM outbox WHERE event='warning'"
                ).fetchone()[0]
            )["severity"],
            "warning",
        )
