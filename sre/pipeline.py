"""Local CSV and append-only NDJSON source adapters."""

import csv
import hashlib
import io
import json

from .db import write
from .monitor import apply, number, record, token


def digest(data):
    return hashlib.sha256(data).hexdigest()


def batch(db, path, manifest, run, at):
    scope = "batch:" + token(run)
    raw = path.read_bytes()
    control = manifest.read_bytes()
    fingerprint = digest(raw) + digest(control)
    try:
        with write(db):
            prior = db.execute("SELECT digest FROM loads WHERE id=?", (run,)).fetchone()
            if prior:
                if prior[0] != fingerprint:
                    raise FileExistsError("Published run is immutable")
                return 0
            expected = json.loads(control)
            reader = csv.reader(io.StringIO(raw.decode()), strict=True)
            if next(reader, None) != ["invoice_id", "amount_cents"]:
                raise ValueError("Invalid header")
            rows = {}
            for key, val in reader:
                if key in rows or not val.isascii() or not val.isdecimal():
                    raise ValueError("Duplicate ID or invalid amount")
                rows[token(key)] = number(int(val))
            total = sum(rows.values())
            if (
                not rows
                or not isinstance(expected, dict)
                or set(expected) != {"count", "amount_cents"}
                or number(expected["count"]) != len(rows)
                or number(expected["amount_cents"]) != total
            ):
                raise ValueError("Balance or count mismatch")
            db.executemany(
                "INSERT INTO invoices VALUES(?,?,?)",
                [(scope, k, v) for k, v in rows.items()],
            )
            db.execute(
                "INSERT INTO loads VALUES(?,?,?,?)",
                (run, fingerprint, len(rows), total),
            )
            timer = db.execute(
                "SELECT deadline FROM timers WHERE scope=?", (scope,)
            ).fetchone()
            deadline = timer[0] if timer else 0
            if timer and at > deadline:
                apply(db, "late:" + run, scope, at, "missed_deadline")
            db.execute("UPDATE timers SET published=? WHERE scope=?", (at, scope))
            apply(db, "publish:" + run, scope, at, "published", deadline=deadline)
            return len(rows)
    except (ValueError, csv.Error):
        record(
            db,
            "reject:" + digest((scope + fingerprint + str(at)).encode()),
            scope,
            at,
            "control_failure",
        )
        raise


def _stream(db, path, channel="invoice-events"):
    """Re-read a local append-only log. Each offset and sink insert commit together."""
    count = 0
    token(channel)
    with path.open("rb") as f:
        for line in f:
            item = json.loads(line)
            if not isinstance(item, dict) or set(item) != {
                "invoice_id",
                "amount_cents",
                "offset",
            }:
                raise ValueError("Invalid stream schema")
            pos = number(item["offset"])
            key = token(item["invoice_id"])
            amount = number(item["amount_cents"])
            with write(db):
                old = db.execute(
                    "SELECT digest FROM offsets WHERE channel=? AND position=?",
                    (channel, pos),
                ).fetchone()
                if old:
                    if old[0] != digest(line.rstrip(b"\r\n")):
                        raise ValueError("Conflicting offset")
                    continue
                nxt = db.execute(
                    "SELECT COALESCE(MAX(position)+1,0) FROM offsets WHERE channel=?",
                    (channel,),
                ).fetchone()[0]
                if nxt != pos:
                    raise ValueError("Gap in offsets")
                db.execute(
                    "INSERT INTO invoices VALUES(?,?,?)",
                    ("stream:" + channel, key, amount),
                )
                db.execute(
                    "INSERT INTO offsets VALUES(?,?,?)",
                    (channel, pos, digest(line.rstrip(b"\r\n"))),
                )
                count += 1
    return count


def stream(db, path, channel="invoice-events"):
    import sqlite3
    import time

    scope = "stream:" + token(channel)
    now = int(time.time())
    try:
        count = _stream(db, path, channel)
    except (ValueError, sqlite3.IntegrityError):
        record(
            db,
            "reject-stream:" + digest((scope + str(now)).encode()),
            scope,
            now,
            "control_failure",
        )
        raise
    if count:
        with write(db):
            last = db.execute(
                "SELECT max(position) FROM offsets WHERE channel=?", (channel,)
            ).fetchone()[0]
            apply(
                db,
                "committed:" + channel + ":" + str(last),
                scope,
                now,
                "published",
                deadline=0,
            )
    return count
