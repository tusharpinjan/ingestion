import html
import json
import os
import tempfile
from datetime import UTC, datetime


def fmt(t):
    return datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%d %H:%M:%S")


def render(db, target):
    def esc(x):
        return html.escape(str(x).replace("_", " "))

    def table(headers, rows):
        return (
            "<div><table><tr>"
            + "".join("<th>" + h + "</th>" for h in headers)
            + "</tr>"
            + "".join(
                "<tr>" + "".join("<td>" + esc(x) + "</td>" for x in row) + "</tr>"
                for row in rows
            )
            + "</table></div>"
        )

    page = """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
    <title>Ingestion monitor</title><style>
    body{font:16px/1.5 system-ui;background:#f4f7fa;color:#142d42;max-width:1120px;margin:4% auto;padding:16px}
    small{font-weight:bold;letter-spacing:2px;color:#08695b} h1{font-size:36px;margin:6px 0}
    h2{margin:32px 0 10px;font-size:20px}div{overflow:auto;border-radius:12px;border:1px solid #dee6eb}
    table{border-collapse:collapse;width:100%;background:white;text-align:left;font-size:14px}
    td,th{padding:13px;border-bottom:1px solid #e9eef2}th{background:#183549;color:white}
    p{color:#476272}b{color:#9c5112}</style><body><small>SRE &nbsp; / &nbsp; SHADOW MODE &nbsp; / &nbsp; UTC</small>
    <h1>Ingestion monitor</h1><p>Local snapshot · No notifications or recovery actions sent</p>"""
    page += "<h2>Incidents</h2>" + table(
        ["ID", "Scope", "State", "Peak severity", "Finding"],
        db.execute(
            "SELECT id,scope,state,severity,reason FROM incidents ORDER BY id DESC"
        ),
    )
    rows = []
    for row in db.execute(
        "SELECT h.*,s.result FROM history h JOIN signals s ON s.id=h.event ORDER BY h.at DESC,s.rowid DESC"
    ):
        r = json.loads(row["result"])
        metrics = ""
        if "arrival" in r:
            metrics = f"Arrival {fmt(r['arrival'])[-8:]} · publication {fmt(r['publication'])[-8:]} · slack {r['slack_s'] // 60} min"
        elif "lag" in r:
            drain = r["catch_up_s"]
            metrics = f"Lag {r['lag']:,} · sink age {r['age_s']}s · catch-up " + (
                "unbounded" if drain is None else str(drain) + "s"
            )
        rows.append(
            (fmt(row["at"]), row["incident"], row["state"], row["event"], metrics)
        )
    page += "<h2>Decision timeline</h2>" + table(
        ["Time", "ID", "Transition", "Evidence", "Measurements"], rows
    )
    checks = []
    for event, result in db.execute("SELECT event,result FROM investigations"):
        x = json.loads(result)
        checks.append(
            (
                event,
                x["source"],
                x["unconfirmed_hypothesis"],
                x["next_check"],
                x["evidence"],
            )
        )
    page += "<h2>Suggested checks</h2>" + table(
        ["Alert", "Source", "Unconfirmed hypothesis", "Next check", "Evidence"], checks
    )
    page += "<h2>Committed invoices</h2>" + table(
        ["Channel", "Rows", "Total cents"],
        db.execute(
            "SELECT channel,count(*),sum(amount_cents) FROM invoices GROUP BY channel"
        ),
    )
    with tempfile.NamedTemporaryFile(
        "w", dir=target.parent, delete=False, encoding="utf8"
    ) as f:
        f.write(page + "</body></html>")
    os.replace(f.name, target)
