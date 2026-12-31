# Ingestion SRE • SQLite proof of concept

Run from the extracted ingestion directory with Python 3.12. No packages, accounts, cloud access or container runtime are required. The demo uses a local file, synthetic records, UTC and shadow alerts. Use a private directory on a local disk.

## Start on Mac or Linux

```sh
python3 -m sre demo
open monitor.db.html
python3 -m unittest -v
```

On Linux open the HTML file in your browser instead of using open. On Windows use py -3.12 instead of python3. The HTML is a snapshot. Run python3 -m sre status to refresh it. Replaying on the same database inserts no duplicate invoices. For a clean run choose another database with python3 -m sre --db second.db demo. Keep the demo database separate from custom data.

## What to verify

| Input | Expected output |
|---|---|
| data/invoices.csv and manifest.json | Three invoices committed together, 19,500 cents reconciled |
| data/stream.ndjson | Three events committed individually, 1,600 cents, last offset 2 |
| B01, 300 to 400 records over 10 minutes | At 05:30, 60 minutes generation remain. Add 15 minutes transfer and 40 processing. Predicted arrival 06:45 and publication 07:25, 25 minutes late |
| S01, partition 3 | Lag 4,500 → 5,100 → 5,600 → 6,000. Warning. Production 120/s exceeds consumption 100/s |
| S02, same partition | Lag 2,400 → 2,000 → 1,800. Resolved after three healthy samples. At 20/s net drain, 90 seconds remain |

The original example envelopes and cases are copied from Ingestion_SRE_Requirements.md into data/events.json and data/cases.json. Replay builds intermediate snapshots from the lag arrays and checks the answers. Rates describe the end of each window. These are simulated production metrics independent of the six actual local inserts. The B01 warning deliberately stays open until publication evidence arrives.

## Exercise a pipeline with upstream monitoring

```sh
python3 -m sre --db lab.db events data/sor.ndjson
python3 -m sre --db lab.db batch export1 data/invoices.csv data/manifest.json
python3 -m sre --db lab.db stream data/stream.ndjson
python3 -m sre --db lab.db status
```

The first command reads normalized SOR generation logs and raises a forecast warning. The second links the run through batch:export1, checks the published sample file against its manifest and resolves the warning. Synthetic upstream counts describe export work units. The three invoice rows use their own authoritative count. The lab uses wall time for actual publication. Use the replay for the exact historical timing assertions.

Open warning and critical incidents are emailed automatically after a CLI operation when Gmail is configured. Set `GMAIL_ADDRESS` to the Gmail sender, `GMAIL_APP_PASSWORD` to its Google App Password, and `ALERT_TO` to the recipient before running an operation that can raise a warning. When an investigation is available, the email includes its source, suggested next check, unconfirmed hypothesis and cited event; these are advisory only. Use a Google App Password rather than your account password. To retry pending alerts after configuration or a delivery failure, run:

```sh
python3 -m sre.email_alert --db lab.db
```

Email is sent outside the incident transaction. An alert is marked delivered only after Gmail accepts it; if delivery succeeds but the process fails before recording that result, retrying may send a duplicate.

Change count in a copy of the manifest to 4 and use a fresh run ID to exercise rejection. Expect a nonzero exit and a control_failure incident. Run status following an exception to refresh the report. Retry the same run with a correct manifest. Published run IDs are immutable. A changed file needs a new run ID. NDJSON offsets start at zero, increment by one and cannot change content. Append a complete new line with offset 3 and a new invoice ID and rerun stream. An invalid line stops the reader. Fix the input and replay from the start. Previously committed offsets are skipped.

## Monitor missing files

```sh
python3 -m sre --db lab.db schedule tonight "$(($(date +%s)+30))"
python3 -m sre --db lab.db watch
```

Watch checks durable file deadlines and refreshes the report every five seconds. Stop with Ctrl+C. A missing file creates an unverified delivery warning. In another terminal use the batch command above with run ID tonight to publish. A late publication retains a recorded breach. Schedule before ingesting. Use tick for a single evaluation after restart. Watch does not collect external logs or tail a broker. Supply normalized telemetry through events, one JSON object per line with a unique event ID, stable scope and Unix UTC seconds. See data/sor.ndjson and the sample branch in sre/monitor.py. A stream sample uses event, scope, at, kind set to sample, end, committed, watermark, produced, consumed and epoch. Use one scope per partition and per generation attempt. Invalid inputs stop the command. Correct them and replay. Older signals are retained without rewriting prior decisions.

## Investigation and memory

The controller writes signals, state changes and shadow delivery intents together. Incident investigations run after commit. Use investigate to process pending items following interruption. Goldfish uses up to six scoped evidence records available at the decision. Elephant retrieves a previously approved check for the same finding. Try the following after a fresh demo.

```sh
python3 -m sre propose 2 inspect_sink_commits alice
python3 -m sre review 1 bob
```

The label-based reviewer check demonstrates the process only. The CLI trusts the supplied author and reviewer labels; it does not authenticate users or enforce service roles. Do not expose these operations as a service without identity-backed authorization. Rules choose a check offline. To enable dynamic diagnostic-check selection through OpenRouter, set `OPENROUTER_API_KEY`; the default model is `openai/gpt-5.4-nano`. Override it with `OPENROUTER_MODEL` or the `--model` option.

```sh
export OPENROUTER_API_KEY=YOUR_OPENROUTER_API_KEY
python3 -m sre test-openrouter
python3 -m sre --db model-demo.db demo
```

`test-openrouter` makes one live completion request using synthetic context, displays the decoded JSON response, and does not create or modify a database. The request may incur a small provider charge. Set `OPENROUTER_MODEL` or pass `--model MODEL_ID` before the subcommand to test a different model. Set `OPENROUTER_DEBUG_PAYLOAD=1` to print separate sections for model instructions, diagnostic choices, knowledge, SQLite episodic memory, pipeline/test evidence, response settings, and the exact JSON request body to stderr; the E2E regression enables this automatically. The payload can include operational evidence, so only enable it when that output is appropriate to display. The automated connection test uses an injected response and does not contact OpenRouter.

To run the opt-in integration test through the CLI and make a live request:

```sh
export OPENROUTER_INTEGRATION=1
python3 -m unittest -v tests.test_openrouter.OpenRouterIntegrationTests
```

The end-to-end regression in `tests/test_openrouter_e2e.py` creates an isolated synthetic generation-stall incident, uses `tests/fixtures/openrouter_e2e_knowledge.csv`, calls the live OpenRouter model, and sends a real email to `ALERT_TO`. It is skipped unless `OPENROUTER_EMAIL_E2E=1`, `OPENROUTER_API_KEY`, `GMAIL_ADDRESS`, `GMAIL_APP_PASSWORD`, and `ALERT_TO` are set. It may incur model charges and sends an email; use a test recipient or SRE test list.

```sh
export OPENROUTER_EMAIL_E2E=1
python3 -m unittest -v tests.test_openrouter_e2e
```

Use a new database because each investigation is cached. `data/knowledge.csv` supplies reason-matched diagnostic checks and hypotheses. The assistant also retrieves up to five earlier open incidents with the same finding from the SQLite history and includes their event IDs and bounded signal details. When OpenRouter is enabled, the current evidence, matched CSV entries, and retrieved episodes are sent to the configured model. Do not enable this for sensitive operational data unless its disclosure to OpenRouter is approved. Responses are limited to 16 KiB, and the selected check and cited event are validated before storage. Provider failures are logged before falling back to rules; model output cannot execute actions.

## Code map and operations

| File | Responsibility |
|---|---|
| sre/db.py | Schema v1, WAL, foreign keys and immediate transactions |
| sre/pipeline.py | Batch reconciliation and resumable local stream |
| sre/monitor.py | Rule engine, timers, incidents and outbox |
| sre/email_alert.py | Gmail SMTP delivery for pending alerts |
| sre/assistant.py | Scoped evidence, reviewed memory and optional OpenRouter model |
| sre/report.py | Escaped local HTML snapshot |
| sre/__main__.py | CLI and replay |
| tests/test_poc.py, tests/test_openrouter.py | Automated regression and OpenRouter connection tests |

Inspect with a SQLite browser or Python's sqlite3. Start with SELECT * FROM history ORDER BY rowid and SELECT * FROM outbox. Back up with SQLite's backup API or stop all writers and close connections before copying. Restore into a different path, check PRAGMA integrity_check and run status. The database and HTML contain local operational information. Restrict access. Data persists until you remove the local demo files.

## Release boundary

The included specification is the target architecture. This local, single-domain CLI covers a subset. Its tests are implementation tests, not certification of the full requirements matrix. SQLite serializes writers. The CSV reader holds the batch in memory. The local stream rereads the file and emits completion separately from offset commits. A crash after a commit may require manual incident reconciliation. There is one active incident per scope. No retention job or automatic deletion runs. Only supply trusted synthetic inputs. Optional Gmail email alerts and OpenRouter model calls are supported; no recovery actions are enabled.

Before live use, replace fixture adapters with authenticated sources and validate correlation, calendar and lineage. Add tenant isolation, verified identities, protected audit and retention, durable orchestration, reliable multi-channel alert delivery and deduplication, source silence detection for streaming, historical anomaly baselines, review expiry and remediation approval controls. Validate load, recovery, provider behavior and operational targets in shadow mode. Keep existing monitoring in place.
