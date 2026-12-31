import json
import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from sre.__main__ import DATA, replay
from sre.assistant import (
    MAX_MODEL_RESPONSE_BYTES,
    _decode_model_response,
    investigate,
    openrouter_model,
    propose,
    review,
)
from sre.db import connect
from sre.monitor import record, schedule, tick
from sre.pipeline import batch, stream
from sre.report import render


class POC(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.path = Path(d.name) / "db"
        self.db = connect(self.path)
        self.addCleanup(self.db.close)
        self.file = self.path.with_suffix(".txt")

    def one(self, sql):
        return self.db.execute(sql).fetchone()[0]

    def sample(self, minute, lag, age=1, epoch=1):
        at = 3600 + minute * 60
        return record(
            self.db,
            str(minute),
            "partition",
            at,
            "sample",
            end=10000,
            committed=10000 - lag,
            produced=50,
            consumed=100,
            watermark=at - age,
            epoch=epoch,
        )

    def load(self, at=500):
        return batch(self.db, DATA / "invoices.csv", DATA / "manifest.json", "x", at)

    def test_original_cases(self):
        self.assertEqual(replay(self.db)["B01"]["slack_min"], -25)
        self.assertEqual(
            [r[0] for r in self.db.execute("SELECT state FROM history ORDER BY rowid")],
            ["open", "open", "recovering", "resolved"],
        )

    def test_idempotency_and_restart(self):
        replay(self.db)
        with closing(connect(self.path)) as db:
            replay(db)
        self.assertEqual(self.one("SELECT count(*) FROM outbox"), 3)

    def test_concurrent_event(self):
        def run(i):
            with closing(connect(self.path)) as db:
                record(db, "timeout", "r", 100, "sor_timeout")

        with ThreadPoolExecutor(4) as pool:
            list(pool.map(run, range(8)))
        self.assertEqual(self.one("SELECT count(*) FROM incidents"), 1)

    def test_duplicate_conflict(self):
        self.sample(1, 100)
        with self.assertRaises(ValueError):
            self.sample(1, 200)

    def test_batch_replay(self):
        self.assertEqual(self.load(), 3)
        self.assertEqual(self.load(), 0)
        self.assertEqual(self.one("SELECT sum(amount_cents) FROM invoices"), 19500)

    def test_immutable_run(self):
        self.load()
        self.file.write_text("{}")
        with self.assertRaises(FileExistsError):
            batch(self.db, DATA / "invoices.csv", self.file, "x", 600)

    def test_bad_control_and_repair(self):
        self.file.write_text('{"count":3,"amount_cents":1}')
        with self.assertRaises(ValueError):
            batch(self.db, DATA / "invoices.csv", self.file, "x", 300)
        self.assertEqual(self.one("SELECT count(*) FROM invoices"), 0)
        self.assertEqual(self.one("SELECT severity FROM incidents"), "critical")
        self.load()
        self.assertEqual(self.one("SELECT state FROM incidents"), "resolved")

    def test_duplicate_invoice(self):
        self.file.write_text("invoice_id,amount_cents\na,1\na,2\n")
        with self.assertRaises(ValueError):
            batch(self.db, self.file, DATA / "manifest.json", "x", 300)

    def test_timer_silence(self):
        schedule(self.db, "batch:x", 400)
        tick(self.db, 400)
        self.assertEqual(self.one("SELECT count(*) FROM outbox"), 0)
        tick(self.db, 401)
        tick(self.db, 402)
        self.assertEqual(self.one("SELECT count(*) FROM outbox"), 1)
        self.assertEqual(self.one("SELECT reason FROM incidents"), "missing_coverage")

    def test_late_publication(self):
        schedule(self.db, "batch:x", 499)
        self.load()
        self.assertEqual(self.one("SELECT reason FROM incidents"), "missed_deadline")
        self.assertEqual(self.one("SELECT state FROM incidents"), "resolved")

    def test_exact_deadline(self):
        schedule(self.db, "batch:x", 500)
        self.load()
        tick(self.db, 501)
        self.assertEqual(self.one("SELECT count(*) FROM incidents"), 0)

    def test_stream_resume(self):
        lines = (DATA / "stream.ndjson").read_text().splitlines()
        self.file.write_text(lines[0] + "\n" + lines[2])
        with self.assertRaises(ValueError):
            stream(self.db, self.file)
        self.assertEqual(self.one("SELECT count(*) FROM offsets"), 1)
        self.assertEqual(stream(self.db, DATA / "stream.ndjson"), 2)
        self.assertEqual(stream(self.db, DATA / "stream.ndjson"), 0)
        self.assertEqual(self.one("SELECT state FROM incidents"), "resolved")

    def test_changed_offset(self):
        stream(self.db, DATA / "stream.ndjson")
        self.file.write_text((DATA / "stream.ndjson").read_text().replace("500", "501"))
        with self.assertRaises(ValueError):
            stream(self.db, self.file)
        self.assertEqual(self.one("SELECT sum(amount_cents) FROM invoices"), 1600)

    def test_stale_sink(self):
        self.assertEqual(self.sample(1, 0, 300)["severity"], "info")
        self.assertEqual(self.sample(2, 0, 301)["severity"], "critical")

    def test_broken_recovery(self):
        for i, lag in enumerate([4500, 5100, 5600, 6000, 2000, 2000, 3000, 2000]):
            self.sample(i, lag)
        self.assertEqual(self.one("SELECT healthy FROM incidents"), 1)

    def test_reset(self):
        for i, lag in enumerate([4500, 5100, 5600, 6000]):
            self.sample(i, lag, epoch=int(i > 1))
        self.assertEqual(self.one("SELECT count(*) FROM incidents"), 0)

    def test_stall(self):
        for t in [0, 300, 600]:
            r = record(
                self.db,
                str(t),
                "p",
                t,
                "progress",
                completed=2,
                total=10,
                transfer_s=10,
                processing_s=20,
                deadline=5000,
            )
        self.assertEqual(r["reason"], "generation_stall")
        self.assertNotIn("arrival", r)

    def test_late_sample(self):
        self.sample(2, 0)
        self.assertEqual(self.sample(1, 0, 500)["reason"], "late_evidence")

    def test_knowledge(self):
        replay(self.db)
        i = propose(self.db, 2, "inspect_sink_commits", "first")
        with self.assertRaises(ValueError):
            review(self.db, i, "first")
        review(self.db, i, "second")
        self.assertEqual(self.one("SELECT status FROM knowledge"), "approved")

    def test_fake_citation(self):
        replay(self.db)
        investigate(
            self.db,
            "stub",
            lambda ctx, m: {"step": ctx["choices"][0], "evidence": "invented"},
        )
        self.assertEqual(
            json.loads(self.one("SELECT result FROM investigations"))["source"],
            "fallback",
        )
        self.assertEqual(self.one("SELECT count(*) FROM outbox"), 3)

    def test_model_response_validation(self):
        self.assertEqual(
            _decode_model_response(
                b'{"choices":[{"message":{"content":"{\\"step\\":\\"check\\"}"}}]}'
            ),
            {"step": "check"},
        )
        with self.assertRaises(ValueError):
            _decode_model_response(b"x" * (MAX_MODEL_RESPONSE_BYTES + 1))
        with self.assertRaises(TypeError):
            _decode_model_response(b'{"choices":[]}')

    def test_openrouter_request(self):
        class Response:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return None

            def read(self, size):
                return (
                    b'{"choices":[{"message":{"content":'
                    b'"{\\"step\\":\\"check_export_rate\\",\\"evidence\\":\\"evt\\"}"}}]}'
                )

        class Opener:
            def open(self, request, timeout):
                self.request = request
                self.timeout = timeout
                return Response()

        opener = Opener()
        with (
            patch.dict(os.environ, {"OPENROUTER_API_KEY": "test-key"}),
            patch("sre.assistant.urllib.request.build_opener", return_value=opener),
        ):
            result = openrouter_model(
                {"choices": ["check_export_rate"], "evidence": {"evt": {}}},
                "openai/gpt-5.4-nano",
            )
        self.assertEqual(result, {"step": "check_export_rate", "evidence": "evt"})
        self.assertEqual(
            opener.request.full_url, "https://openrouter.ai/api/v1/chat/completions"
        )
        self.assertEqual(opener.request.get_header("Authorization"), "Bearer test-key")
        self.assertEqual(opener.timeout, 20)
        request_body = json.loads(opener.request.data)
        self.assertEqual(request_body["model"], "openai/gpt-5.4-nano")
        self.assertEqual(request_body["response_format"], {"type": "json_object"})

    def test_model_context_uses_csv_and_earlier_failed_pipeline(self):
        replay(self.db)
        first_failure = self.db.execute(
            "SELECT event,at FROM history WHERE reason='growing_lag' AND state='open'"
        ).fetchone()
        for i, lag in enumerate([5101, 5102, 5103, 5104]):
            at = first_failure["at"] + (i + 1) * 60
            record(
                self.db,
                f"later-{i}",
                "later-partition",
                at,
                "sample",
                end=10000 + lag,
                committed=10000,
                produced=50,
                consumed=100,
                watermark=at - 1,
                epoch=7,
            )

        contexts = []

        def provider(context, model):
            contexts.append(context)
            return {
                "step": context["choices"][0],
                "evidence": next(iter(context["evidence"])),
            }

        investigate(self.db, "openai/gpt-5.4-nano", provider)
        context = next(
            context for context in contexts if "later-3" in context["evidence"]
        )
        self.assertEqual(
            context["knowledge"],
            [
                {
                    "step": "compare_partition_rates",
                    "hypothesis": "partition_imbalance",
                },
                {"step": "inspect_sink_commits", "hypothesis": "sink_backpressure"},
            ],
        )
        self.assertIn(
            first_failure["event"],
            [episode["event"] for episode in context["episodes"]],
        )

    def test_model_failure(self):
        replay(self.db)

        def timeout(ctx, m):
            raise TimeoutError

        investigate(self.db, "test", timeout)
        self.assertEqual(self.one("SELECT count(*) FROM investigations"), 2)

    def test_model_success_and_report(self):
        replay(self.db)
        investigate(
            self.db,
            "stub",
            lambda ctx, m: {
                "step": ctx["choices"][1],
                "evidence": next(iter(ctx["evidence"])),
            },
        )
        render(self.db, self.file)
        self.assertIn("openrouter", self.file.read_text())
        self.assertIn("07:25:00", self.file.read_text())

    def test_sor_to_pipeline(self):
        for line in (DATA / "sor.ndjson").read_text().splitlines():
            record(self.db, **json.loads(line))
        self.assertEqual(self.one("SELECT state FROM incidents"), "open")
        batch(
            self.db,
            DATA / "invoices.csv",
            DATA / "manifest.json",
            "export1",
            1781246000,
        )
        self.assertEqual(self.one("SELECT state FROM incidents"), "resolved")

    def test_reviewed_memory_reuse(self):
        replay(self.db)
        item = propose(self.db, 2, "inspect_sink_commits", "alice")
        review(self.db, item, "bob")
        for i, n in enumerate([4500, 5100, 5600, 6000]):
            self.sample(31000000 + i, n)
        investigate(self.db)
        last = json.loads(
            self.one("SELECT result FROM investigations ORDER BY rowid DESC LIMIT 1")
        )
        self.assertEqual(last["source"], "reviewed")
        self.assertEqual(last["next_check"], "inspect_sink_commits")
