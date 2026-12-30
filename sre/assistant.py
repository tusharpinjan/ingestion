"""Evidence-bound advisory enrichment. No execution tools."""

import json
import logging
import urllib.request

from .db import write
from .monitor import token

logger = logging.getLogger(__name__)
MAX_MODEL_RESPONSE_BYTES = 16 * 1024

STEPS = {
    "forecast_miss": ["check_export_rate", "check_transfer_queue"],
    "generation_stall": ["check_export_rate", "check_source_health"],
    "sor_timeout": ["check_source_health", "check_export_rate"],
    "growing_lag": ["compare_partition_rates", "inspect_sink_commits"],
    "stale_sink": ["inspect_sink_commits", "compare_partition_rates"],
    "control_failure": ["reconcile_manifest"],
    "missing_coverage": ["check_source_health"],
    "missed_deadline": ["verify_publication"],
    "invalid_sample": ["check_metric_epoch"],
}
HYPOTHESES = {
    "check_export_rate": "slow_generation",
    "check_transfer_queue": "transfer_delay",
    "check_source_health": "source_unavailable",
    "compare_partition_rates": "partition_imbalance",
    "inspect_sink_commits": "sink_backpressure",
    "reconcile_manifest": "incomplete_file",
    "verify_publication": "late_delivery",
    "check_metric_epoch": "metric_reset",
}


def propose(db, incident, step, author):
    with write(db):
        row = db.execute(
            "SELECT reason FROM incidents WHERE id=? AND state='resolved'", (incident,)
        ).fetchone()
        if not row or step not in STEPS[row[0]]:
            raise ValueError("Resolved incident and applicable check required")
        return db.execute(
            "INSERT INTO knowledge(incident,reason,step,author) VALUES(?,?,?,?)",
            (incident, row[0], step, token(author)),
        ).lastrowid


def review(db, item, reviewer):
    with write(db):
        if not db.execute(
            "UPDATE knowledge SET reviewer=?,status='approved' WHERE id=? AND author!=? AND status='draft'",
            (token(reviewer), item, reviewer),
        ).rowcount:
            raise ValueError("Separate reviewer required")


def local_model(context, model):
    prompt = (
        "Select a diagnostic check from choices. Return JSON with exactly step and evidence "
        "where evidence is one supplied event ID. " + json.dumps(context)
    )
    req = urllib.request.Request(
        "http://127.0.0.1:11434/api/generate",
        json.dumps(
            {
                "model": token(model),
                "prompt": prompt,
                "stream": False,
                "format": "json",
                "options": {"temperature": 0, "num_predict": 100},
            }
        ).encode(),
        {"Content-Type": "application/json"},
    )

    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args):
            return None

    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    with opener.open(req, timeout=5) as response:
        body = response.read(MAX_MODEL_RESPONSE_BYTES + 1)
    return _decode_model_response(body)


def _decode_model_response(body):
    """Decode the bounded Ollama envelope and its JSON-formatted model response."""
    if len(body) > MAX_MODEL_RESPONSE_BYTES:
        raise ValueError("Model response is too large")
    envelope = json.loads(body)
    if not isinstance(envelope, dict) or not isinstance(envelope.get("response"), str):
        raise TypeError("Invalid model response envelope")
    return json.loads(envelope["response"])


def investigate(db, model=None, provider=local_model):
    pending = db.execute("""SELECT h.*,s.scope,s.rowid AS seq FROM history h JOIN signals s ON h.event=s.id
        LEFT JOIN investigations i ON i.event=h.event WHERE h.state='open' AND i.event IS NULL
        ORDER BY s.rowid""").fetchall()
    for row in pending:
        # Goldfish context includes only evidence already available at this transition.
        evidence = {
            s["id"]: json.loads(s["result"])
            for s in db.execute(
                "SELECT id,result FROM signals WHERE scope=? AND rowid<=? ORDER BY rowid DESC LIMIT 6",
                (row["scope"], row["seq"]),
            )
        }
        options = STEPS[row["reason"]]
        knowledge = db.execute(
            """SELECT k.id,k.step FROM knowledge k JOIN incidents i ON i.id=k.incident
            WHERE k.status='approved' AND k.reason=? AND i.updated<? ORDER BY k.id DESC LIMIT 1""",
            (row["reason"], row["at"]),
        ).fetchone()
        step = knowledge["step"] if knowledge else options[0]
        source = "reviewed" if knowledge else "rules"
        cited = row["event"]
        if model:
            try:
                choice = provider({"choices": options, "evidence": evidence}, model)
                if (
                    not isinstance(choice, dict)
                    or set(choice) != {"step", "evidence"}
                    or not isinstance(choice["step"], str)
                    or not isinstance(choice["evidence"], str)
                    or choice["step"] not in options
                    or choice["evidence"] not in evidence
                ):
                    raise ValueError("Invalid suggestion")
                step, cited, source = choice["step"], choice["evidence"], "local_model"
            except (OSError, ValueError, KeyError, TypeError) as exc:
                logger.warning(
                    "Model suggestion failed; using rules-only result "
                    "(event=%s, error_type=%s)",
                    row["event"],
                    type(exc).__name__,
                )
                source = "fallback"
        result = {
            "source": source,
            "unconfirmed_hypothesis": HYPOTHESES[step],
            "next_check": step,
            "evidence": cited,
            "knowledge_id": knowledge["id"] if knowledge else None,
        }
        with write(db):
            db.execute(
                "INSERT OR IGNORE INTO investigations VALUES(?,?)",
                (row["event"], json.dumps(result)),
            )
