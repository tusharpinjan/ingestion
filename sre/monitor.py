"""Deterministic controller. No external I/O or model calls inside decisions."""

import itertools
import json
import math
import re

from .db import write


def token(v):
    """Check that an event or scope name uses the allowed characters."""
    if not isinstance(v, str) or not re.fullmatch(r"[a-zA-Z0-9_.:-]{1,120}", v):
        raise ValueError("Invalid identifier")
    return v


def number(x):
    """Accept nonnegative whole numbers used for timestamps and measurements."""
    if type(x) is not int or not 0 <= x <= 253402300799:
        raise ValueError("Expected nonnegative integer")
    return x


def decide(kind, p, prior, active, at):
    """Calculate a result from one event and earlier evidence, without writing to the database."""
    r = {}

    def finding(reason, severity):
        # Include any calculated metrics along with the rule's decision.
        return dict(r, reason=reason, severity=severity)

    if kind == "progress":
        n, total = p["completed"], p["total"]
        if not total or n > total:
            raise ValueError("Invalid progress")
        # Compare progress with recent readings from the same generation.
        for old in prior:
            b = json.loads(old["body"])
            dt = at - old["at"]
            if dt > 900 or b["total"] != total or n < b["completed"]:
                break
            if dt < 300:
                continue
            delta = n - b["completed"]
            if not delta:
                if dt >= 600 and n < total:
                    return finding("generation_stall", "warning")
                continue
            # Estimate remaining generation time from the recent completion rate.
            arrival = at + math.ceil((total - n) * dt / delta) + p["transfer_s"]
            if arrival > 4102444800:
                return finding("in_progress", "info")
            pub = arrival + p["processing_s"]
            r.update(
                arrival=arrival,
                publication=pub,
                slack_s=p["deadline"] - pub,
                baseline_event=old["id"],
            )
            if pub > p["deadline"]:
                return finding("forecast_miss", "warning")
            break
        return finding("in_progress", "info")
    if kind == "sample":
        lag = p["end"] - p["committed"]
        age = at - p["watermark"]
        if lag < 0 or age < 0:
            return finding("invalid_sample", "warning")
        # Catch-up time is meaningful only when consumption is faster than production.
        r.update(
            lag=lag,
            age_s=age,
            catch_up_s=0
            if not lag
            else math.ceil(lag / (p["consumed"] - p["produced"]))
            if p["consumed"] > p["produced"]
            else None,
        )
        if age > 300:
            return finding("stale_sink", "critical")
        lags = [lag]
        # Use up to three earlier one-minute readings to check for a sustained rise.
        for i, row in enumerate(prior[:3], 1):
            b = json.loads(row["body"])
            if (
                at - row["at"] != 60 * i
                or b["epoch"] != p["epoch"]
                or b["end"] < b["committed"]
                or b["watermark"] > row["at"]
            ):
                break
            lags.append(b["end"] - b["committed"])
        # Four consecutive, increasing readings above the threshold indicate growing lag.
        if len(lags) == 4 and all(
            x > 5000 and x > y for x, y in itertools.pairwise(lags)
        ):
            return finding("growing_lag", "warning")
        if active and lag <= 2500 and age <= 240:
            # Recovery requires multiple healthy readings; a gap resets the count.
            r["healthy"] = 1 + (active["healthy"] if len(lags) > 1 else 0)
            return finding("healthy", "ok")
        return finding("observed", "info")
    if kind == "published":
        r["late"] = bool(p.get("deadline") and at > p["deadline"])
        return finding("published", "ok")
    if kind in (
        "control_failure",
        "missed_deadline",
        "missing_coverage",
        "sor_timeout",
    ):
        return finding(
            kind,
            "warning" if kind in ("missing_coverage", "sor_timeout") else "critical",
        )
    raise ValueError("Unknown event type")


FIELDS = {
    "progress": {"completed", "total", "transfer_s", "processing_s", "deadline"},
    "sample": {"end", "committed", "watermark", "produced", "consumed", "epoch"},
    "published": {"deadline"},
    "control_failure": set(),
    "missed_deadline": set(),
    "missing_coverage": set(),
    "sor_timeout": set(),
}


def record(db, event, scope, at, kind, **p):
    """Save an event and its decision in one database transaction."""
    with write(db):
        return apply(db, event, scope, at, kind, **p)


def apply(db, event, scope, at, kind, **p):
    """Validate and process an event; the caller must provide an open transaction."""
    if not db.in_transaction:
        raise RuntimeError("Write transaction required")
    token(event)
    token(scope)
    number(at)
    if FIELDS.get(kind) != set(p):
        raise ValueError("Unexpected fields")
    if at > 4102444800 or any(
        p.get(k, 0) > 31536000 for k in ("transfer_s", "processing_s")
    ):
        raise ValueError("Outside supported time range")
    for value in p.values():
        number(value)
    body = json.dumps(p, sort_keys=True)
    old = db.execute("SELECT * FROM signals WHERE id=?", (event,)).fetchone()
    if old:
        # Replaying identical input returns its saved result; reusing an ID differently is an error.
        if (old["scope"], old["at"], old["kind"], old["body"]) != (
            scope,
            at,
            kind,
            body,
        ):
            raise ValueError("Conflicting event ID")
        return json.loads(old["result"])
    latest = db.execute(
        "SELECT max(at) FROM signals WHERE scope=?", (scope,)
    ).fetchone()[0]
    previous = db.execute(
        "SELECT * FROM signals WHERE scope=? AND kind=? AND at<? ORDER BY at DESC,rowid DESC LIMIT 32",
        (scope, kind, at),
    ).fetchall()
    active = db.execute(
        "SELECT * FROM incidents WHERE scope=? AND state!='resolved'", (scope,)
    ).fetchone()
    r = decide(kind, p, previous, active, at)
    if latest is not None and at < latest:
        # Keep out-of-order evidence, but do not let it rewrite the current decision.
        r = {"reason": "late_evidence", "severity": "info"}
    db.execute(
        "INSERT INTO signals VALUES(?,?,?,?,?,?)",
        (event, at, scope, kind, body, json.dumps(r)),
    )
    severity, reason = r["severity"], r["reason"]
    transition = False
    if severity in ("warning", "critical"):
        # A new warning opens an incident; later findings update that same incident.
        state = "open"
        if active:
            # A lower-severity warning must not downgrade an existing critical incident.
            if active["severity"] == "critical" and severity == "warning":
                severity, reason = active["severity"], active["reason"]
            transition = (
                active["state"] != state
                or active["severity"] != severity
                or active["reason"] != reason
            )
            incident = active["id"]
        else:
            incident = db.execute(
                "INSERT INTO incidents(scope,opened) VALUES(?,?)", (scope, at)
            ).lastrowid
            transition = True
    elif active and severity == "ok":
        incident = active["id"]
        # Publication resolves an incident immediately; stream recovery needs three healthy readings.
        state = "resolved" if kind == "published" or r["healthy"] >= 3 else "recovering"
        transition = state != active["state"]
        severity, reason = active["severity"], active["reason"]
    elif active and active["state"] == "recovering" and reason == "observed":
        incident, state, severity, reason = (
            active["id"],
            "open",
            active["severity"],
            active["reason"],
        )
        transition = True
    else:
        return r
    db.execute(
        "UPDATE incidents SET updated=?,state=?,severity=?,reason=?,healthy=? WHERE id=?",
        (at, state, severity, reason, r.get("healthy", 0), incident),
    )
    if transition:
        # Record state changes once and queue a message for delivery outside this transaction.
        db.execute(
            "INSERT INTO history VALUES(?,?,?,?,?,?)",
            (event, incident, at, state, severity, reason),
        )
        if state != "recovering":
            db.execute(
                "INSERT INTO outbox VALUES(?,?)",
                (
                    event,
                    json.dumps(
                        {
                            "incident": incident,
                            "scope": scope,
                            "state": state,
                            "severity": severity,
                            "reason": reason,
                            "evidence": event,
                            "metrics": r,
                        }
                    ),
                ),
            )
    return r


def schedule(db, scope, deadline):
    """Create a durable deadline; an existing scope cannot be assigned a new deadline."""
    with write(db):
        db.execute(
            "INSERT OR IGNORE INTO timers(scope,deadline) VALUES(?,?)",
            (token(scope), number(deadline)),
        )
        if (
            db.execute(
                "SELECT deadline FROM timers WHERE scope=?", (scope,)
            ).fetchone()[0]
            != deadline
        ):
            raise ValueError("Changed deadline")


def tick(db, now):
    """Raise missing-coverage events for deadlines that have passed and have not fired."""
    with write(db):
        for t in db.execute(
            "SELECT * FROM timers WHERE deadline<? AND published IS NULL AND fired=0",
            (number(now),),
        ).fetchall():
            s = t["scope"]
            apply(db, "due:" + s, s, now, "missing_coverage")
            db.execute("UPDATE timers SET fired=1 WHERE scope=?", (s,))
