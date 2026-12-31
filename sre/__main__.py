import argparse
import json
import os
import time
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

from .assistant import investigate, openrouter_model, propose, review
from .db import connect
from .email_alert import send_pending
from .monitor import record, schedule, tick
from .pipeline import batch, stream
from .report import render

DATA = Path(__file__).resolve().parent.parent / "data"


def stamp(hm):
    return int(datetime.fromisoformat("2026-06-12T" + hm + ":00+00:00").timestamp())


def clock(t):
    return datetime.fromtimestamp(t, UTC).strftime("%H:%M")


def replay(db):
    a, b, c = json.loads((DATA / "cases.json").read_text())
    g, m = json.loads((DATA / "events.json").read_text())
    for eid, hm, n in [
        ("g-41", a["prior_at"], a["prior_count"]),
        (g["event_id"], a["at"], a["count"]),
    ]:
        forecast = record(
            db,
            eid,
            "daily-invoices:r42",
            stamp(hm),
            "progress",
            completed=n,
            total=a["total"],
            transfer_s=a["transfer_min"] * 60,
            processing_s=a["processing_min"] * 60,
            deadline=stamp(a["deadline"]),
        )
    results = {
        "B01": {
            "arrival": clock(forecast["arrival"]),
            "publication": clock(forecast["publication"]),
            "slack_min": forecast["slack_s"] // 60,
            "severity": forecast["severity"],
        }
    }
    for case in (b, c):
        for i, lag in enumerate(case["lag"]):
            if case == c and i == 0:
                continue
            at = stamp("05:30") + 60 * (i - 3 if case == b else i)
            eid = m["event_id"] if at == stamp("05:30") else "m-" + str(at)
            end = m["payload"]["end_offset"] + (at - stamp("05:30")) * 2
            r = record(
                db,
                eid,
                "invoice-events:warehouse:3",
                at,
                "sample",
                end=end,
                committed=end - lag,
                produced=case["producer_per_s"],
                consumed=case["consumer_per_s"],
                watermark=at - case["freshness_s"],
                epoch=7,
            )
        if case == b:
            results["S01"] = {"severity": r["severity"], "catch_up_s": r["catch_up_s"]}
        else:
            results["S02"] = {
                "last_catch_up_s": r["catch_up_s"],
                "state": db.execute(
                    "SELECT state FROM incidents WHERE scope='invoice-events:warehouse:3' ORDER BY id DESC LIMIT 1"
                ).fetchone()[0],
            }
    if results != {i["id"]: i["expected"] for i in (a, b, c)}:
        raise RuntimeError("Replay differed from fixture expectations")
    return results


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(
        description="SQLite ingestion monitor • local shadow mode"
    )
    parser.add_argument("--db", default="monitor.db")
    parser.add_argument("--model", help="Optional OpenRouter model ID")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in [
        "demo",
        "status",
        "tick",
        "investigate",
        "watch",
        "test-openrouter",
    ]:
        sub.add_parser(name)
    p = sub.add_parser("batch")
    p.add_argument("run")
    p.add_argument("csv", type=Path)
    p.add_argument("manifest", type=Path)
    sub.add_parser("stream").add_argument("path", type=Path)
    p = sub.add_parser("schedule")
    p.add_argument("run")
    p.add_argument("deadline", type=int)
    sub.add_parser("events").add_argument("path", type=Path)
    p = sub.add_parser("propose")
    p.add_argument("incident", type=int)
    p.add_argument("step")
    p.add_argument("author")
    p = sub.add_parser("review")
    p.add_argument("item", type=int)
    p.add_argument("reviewer")
    args = parser.parse_args()
    model = args.model or os.environ.get("OPENROUTER_MODEL")
    if model is None and os.environ.get("OPENROUTER_API_KEY"):
        model = "openai/gpt-5.4-nano"
    if args.command == "test-openrouter":
        model = model or "openai/gpt-5.4-nano"
        response = openrouter_model(
            {"choices": ["check_export_rate"], "evidence": {"connection-test": {}}},
            model,
        )
        print("OpenRouter API response:")
        print(json.dumps(response, indent=2, sort_keys=True))
        print(f"OpenRouter connection successful (model: {model})")
        return
    with closing(connect(args.db)) as db:
        cmd = args.command
        if cmd == "demo":
            print(
                "CSV inserts:",
                batch(
                    db,
                    DATA / "invoices.csv",
                    DATA / "manifest.json",
                    "sample",
                    stamp("05:00"),
                ),
            )
            print("Stream inserts:", stream(db, DATA / "stream.ndjson"))
            print(json.dumps(replay(db), indent=2))
        elif cmd == "batch":
            print(batch(db, args.csv, args.manifest, args.run, int(time.time())))
        elif cmd == "stream":
            print(stream(db, args.path))
        elif cmd == "schedule":
            schedule(db, "batch:" + args.run, args.deadline)
        elif cmd == "events":
            with args.path.open() as f:
                for line in f:
                    signal = json.loads(line)
                    if signal.get("kind") not in {"progress", "sample", "sor_timeout"}:
                        raise ValueError("Source adapters may supply telemetry only")
                    print(record(db, **signal))
        elif cmd == "propose":
            print(propose(db, args.incident, args.step, args.author))
        elif cmd == "review":
            review(db, args.item, args.reviewer)
        elif cmd in ("tick", "watch"):
            while True:
                tick(db, int(time.time()))
                if cmd == "tick":
                    break
                investigate(db, model)
                sent = send_pending(db)
                if sent:
                    print("Email alerts sent:", sent)
                render(db, Path(args.db + ".html"))
                time.sleep(5)
        if cmd != "status":
            investigate(db, model)
        sent = send_pending(db)
        if sent:
            print("Email alerts sent:", sent)
        for row in db.execute("SELECT id,scope,state,severity,reason FROM incidents"):
            print(*row)
        target = Path(args.db + ".html")
        render(db, target)
        print("Local report:", target)


if __name__ == "__main__":
    main()
