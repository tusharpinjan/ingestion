import csv
import json
import os
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from sre.assistant import investigate, openrouter_model
from sre.db import connect
from sre.email_alert import send_pending
from sre.monitor import record

KNOWLEDGE_FIXTURE = Path(__file__).parent / "fixtures" / "openrouter_e2e_knowledge.csv"
EMAIL_SETTINGS = ("GMAIL_ADDRESS", "GMAIL_APP_PASSWORD", "ALERT_TO")


def _live_email_e2e_enabled():
    return (
        os.environ.get("OPENROUTER_EMAIL_E2E") == "1"
        and bool(os.environ.get("OPENROUTER_API_KEY"))
        and all(os.environ.get(name) for name in EMAIL_SETTINGS)
    )


@unittest.skipUnless(
    _live_email_e2e_enabled(),
    "Set OPENROUTER_EMAIL_E2E=1, OPENROUTER_API_KEY, and Gmail alert settings to run",
)
class OpenRouterEmailE2ETests(unittest.TestCase):
    def test_generation_stall_is_reasoned_about_and_emailed(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            closing(connect(Path(directory) / "e2e.db")) as db,
        ):
            now = int(time.time())
            prior_at = now - 1800
            prior_scope = "batch:openrouter-e2e-prior"
            record(
                db,
                "e2e-prior-progress-start",
                prior_scope,
                prior_at,
                "progress",
                completed=12,
                total=100,
                transfer_s=30,
                processing_s=60,
                deadline=prior_at + 3600,
            )
            record(
                db,
                "e2e-prior-generation-stall",
                prior_scope,
                prior_at + 600,
                "progress",
                completed=12,
                total=100,
                transfer_s=30,
                processing_s=60,
                deadline=prior_at + 3600,
            )
            investigate(db)
            db.execute(
                "INSERT INTO email_deliveries(event,sent_at) VALUES(?,?)",
                ("e2e-prior-generation-stall", prior_at + 600),
            )

            at = now - 600
            scope = "batch:openrouter-e2e"
            record(
                db,
                "e2e-progress-start",
                scope,
                at,
                "progress",
                completed=12,
                total=100,
                transfer_s=30,
                processing_s=60,
                deadline=at + 3600,
            )
            result = record(
                db,
                "e2e-generation-stall",
                scope,
                at + 600,
                "progress",
                completed=12,
                total=100,
                transfer_s=30,
                processing_s=60,
                deadline=at + 3600,
            )
            self.assertEqual(result["reason"], "generation_stall")
            self.assertEqual(result["severity"], "warning")

            model = os.environ.get("OPENROUTER_MODEL", "openai/gpt-5.4-nano")
            responses = []
            contexts = []

            def provider(context, selected_model):
                contexts.append(context)
                response = openrouter_model(context, selected_model)
                responses.append(response)
                return response

            with (
                patch("sre.assistant.KNOWLEDGE_PATH", KNOWLEDGE_FIXTURE),
                patch.dict(os.environ, {"OPENROUTER_DEBUG_PAYLOAD": "1"}),
            ):
                investigate(db, model, provider)

            investigation = json.loads(
                db.execute(
                    "SELECT result FROM investigations WHERE event=?",
                    ("e2e-generation-stall",),
                ).fetchone()[0]
            )
            self.assertEqual(investigation["source"], "openrouter")
            self.assertIn(
                investigation["next_check"],
                {"check_export_rate", "check_source_health"},
            )
            self.assertEqual(investigation["evidence"], "e2e-generation-stall")
            self.assertEqual(len(contexts[0]["episodes"]), 1)
            self.assertEqual(
                contexts[0]["episodes"][0]["event"],
                "e2e-prior-generation-stall",
            )
            with KNOWLEDGE_FIXTURE.open(encoding="utf-8", newline="") as source:
                hypotheses = {
                    row["step"]: row["hypothesis"] for row in csv.DictReader(source)
                }
            self.assertEqual(
                investigation["unconfirmed_hypothesis"],
                hypotheses[investigation["next_check"]],
            )
            self.assertEqual(len(responses), 1)
            print("OpenRouter API response:")
            print(json.dumps(responses[0], indent=2, sort_keys=True))

            self.assertEqual(send_pending(db), 1)
            self.assertEqual(send_pending(db), 0)
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM email_deliveries WHERE event=?",
                    ("e2e-generation-stall",),
                ).fetchone()[0],
                1,
            )
