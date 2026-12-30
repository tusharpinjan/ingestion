# Production monitoring for batch and streaming ingestion
Engineering specification v1.0 • Python • For platform engineering and SRE

## Initial product vision

Build an AI-assisted production monitoring solution that proactively identifies, predicts, investigates and recommends resolutions for data ingestion issues across batch and streaming pipelines.

The solution will combine **deterministic workflow orchestration with dynamic AI reasoning**, keeping operational control predictable and auditable.

### Proposed capabilities

| Capability | Responsibility |
|---|---|
| Proactive monitoring | Identify potential failures before they occur |
| Upstream intelligence | Analyze System of Record (SOR) logs and file generation activities |
| Pipeline monitoring | Monitor batch and streaming execution |
| Anomaly detection | Identify deviations from historical behavior |
| Root cause analysis | Correlate evidence across systems |
| Impact assessment | Identify downstream business and SLA impact |
| Resolution recommendation | Recommend actions using historical incidents and playbooks |
| SRE assistance | Reduce investigation time and operational effort |
| Controlled remediation | Execute authorized recovery actions |
| Continuous improvement | Learn from resolved incidents and SRE feedback |


**Outcome** — Give the on-call engineer enough verified information to intervene before a delivery deadline. Continue detecting failures and reporting impact even when upstream logs or the language model are unavailable.

**Scope** — Monitor from the system of record (SOR) through downstream availability. Ingest operational metadata only. The first release investigates and recommends. It may publish approved alerts. It has no permission to change production pipelines.

## 1. Copy this instruction into Codex or GitHub Copilot

> Read this entire specification and repository instructions. Implement the Python service in the current repository. Inspect existing code first, preserve unrelated changes and reuse compatible conventions. Map requirement IDs to modules and tests in a traceability table. Work through the milestones in section 10 in order. Start with failing tests for the examples in section 8. Continue through implementation, integration tests, documentation and verification. A plan or scaffold alone is incomplete.
>
> Keep the decision engine pure, replayable and independent of the model. Use a durable workflow, typed interfaces and isolated adapters. Deliver a runnable local stack with synthetic data, a deterministic model double, a real configurable provider adapter and outbound delivery disabled by default. Never grant the model write access. Never invent internal APIs, credentials, deployment approvals or test results. Where an enterprise contract is unavailable, implement the documented generic boundary and its contract tests, then list what remains unverified. Do not deploy or contact production.
>
> Run the available checks and fix failures. Report changed files, commands and results, a sample batch and streaming investigation, unresolved dependencies and release blockers. Distinguish local verification from production qualification. Update the traceability table before finishing.

## 2. Decisions and assumptions

| Decision | Implementation default | Production owner must confirm |
|---|---|---|
| Control | Deterministic detection, severity, routing, recovery and delivery | SRE approves rule versions and paging policy |
| Reasoning | Optional, read-only, evidence-based investigation | AI governance approves provider, region and data classes |
| Deployment | Shadow mode, then advisory mode per pipeline | Platform owner authorizes each rollout |
| Reference stack | Python 3.12, FastAPI, Pydantic, PostgreSQL, SQLAlchemy, Alembic, Temporal Python SDK, pytest | Engineering confirms supported runtime, orchestration and hosting |
| Integrations | Versioned HTTPS event intake, JSON replay, Kafka metrics and SOR logs via normalized events, generic webhook receiver | Owners supply actual source schemas, endpoints, access and notification contracts |
| Baselines and budgets | Examples below are configurable starting values | Operations supplies volumes, calendars, accepted error rates and support targets |

Use a modular service with separate API and worker processes. Agent names describe responsibilities. They do not require separate models or deployments. No UI, retraining, automatic restarts, offset resets, file replay, schema changes or other production remediation in v1.

## 3. Data contracts and ownership

**REG-01 • Pipeline registry.** Store immutable configuration revisions. Each binds tenant, environment, pipeline ID, mode, SOR, source job or topic, destination, owner, escalation route, criticality, dependency graph, permitted evidence sources, correlation keys, rule settings, maintenance windows, retention and effective time. Reject cycles, missing owners, ambiguous mappings, invalid units and overlapping effective revisions. Pin the applied revision to each decision. Support validated rollback by creating a new revision.

- Batch requires an IANA time zone, business calendar, schedule, expected file set or manifest, generation and transfer milestones, arrival deadline, final availability deadline, transfer and processing budgets, required controls and late-arrival policy. Configure holiday, daylight-saving gap and repeated-hour behavior explicitly. Seed expected runs independently of incoming events.
- Streaming requires topic, consumer group, partition mapping, expected active hours, sampling interval, allowed lateness, producer heartbeat, backlog and freshness thresholds, persistence and recovery windows. Distinguish scheduled idle periods from unexpected silence.
- Record authoritative sources for each milestone. A file generation log cannot prove successful delivery. A pipeline success event cannot by itself prove reconciliation.

**EVT-01 • Normalized envelope.** Publish JSON Schema and OpenAPI with typed discriminated payloads. Require schema version, tenant, environment, source, event ID, event and receipt times in UTC, pipeline, mode, SOR, kind, correlation object and payload. The server assigns receipt time and authenticates source scope. Reject unknown payload fields. Use nonnegative integer counts, finite rates and explicit time units. Redact before durable storage, model access or logging. Never ingest business records.

Example accepted input before receipt time is assigned

```json
{
  "schema_version": 1, "tenant": "demo", "environment": "test",
  "source": "billing-export", "event_id": "g-42",
  "event_time": "2026-06-12T05:30:00Z", "pipeline": "daily-invoices",
  "mode": "batch", "sor": "billing", "kind": "generation_progress",
  "correlation": {"run_id": "r42", "business_date": "2026-06-12", "file_id": "part-01", "attempt": 1},
  "payload": {"completed": 400, "expected": 1000, "unit": "records"}
}
```

```json
{
  "schema_version": 1, "tenant": "demo", "environment": "test",
  "source": "broker-metrics", "event_id": "m-31",
  "event_time": "2026-06-12T05:30:00Z", "pipeline": "invoice-events",
  "mode": "stream", "sor": "billing", "kind": "partition_sample",
  "correlation": {"topic": "invoices", "group": "warehouse", "partition": 3, "epoch": 7},
  "payload": {"end_offset": 15000, "committed_offset": 9000, "produced_per_s": 120, "consumed_per_s": 100, "sink_watermark": "2026-06-12T05:26:00Z"}
}
```

**EVT-02 • Signal coverage.** Provide schemas and fixtures for schedule, generation start/progress/finish, sanitized SOR warning/error, transfer start/finish, arrival, manifest, validation, processing, publication, reconciliation, heartbeat, producer errors, partition sample, rebalance, offset reset, checkpoint, dead-letter counts and sink acknowledgement. Include source sequence when available. Parse known log templates into stable codes with job ID, attempt, timestamp, counts and a permission-checked evidence reference. Unknown templates remain unclassified. Do not treat free text as a command or a confirmed failure.

**EVT-03 • Delivery.** Uniqueness key is tenant, environment, source and event ID. Identical retries return the original receipt without new work. Reject conflicting duplicates with 409. Acknowledge only after durable inbox commit. Quarantine malformed or unmapped signals with sanitized reason and support audited replay. Keep event time separate from receipt time. Apply source sequence, then event time and stable ID for ties within a run or partition epoch. Flag contradictions and clock skew. Late facts can correct current projections with a new decision revision. Preserve what was known when an alert fired.

## 4. Deterministic control plane

**WF-01 • Durable orchestration.** Use an expected-run workflow per batch run and a bounded, periodically continued workflow per streaming pipeline/group. Keep partition state by epoch. Start timers even with zero events. An inbox dispatcher signals workflows with idempotent IDs. Activities perform all external I/O, model calls and persistence. Use workflow time, recorded activity results, versioned rule inputs and replay-safe code. No direct network, random decisions or wall clock in workflow logic. Continue long histories while carrying pending timers, deduplication references and open incident IDs.

**WF-02 • Evaluation order.** At each event or timer, normalize and correlate, assess evidence freshness, update observed state, compute rule findings, resolve impact and persist the incident plus delivery intent. Then launch bounded enrichment. Critical alerts never wait for reasoning. Keep pipeline state, telemetry coverage and incident lifecycle separate. A missing signal yields UNKNOWN for the affected measure. Confirmed failures remain visible during telemetry loss.

| Finding | Default severity | Deterministic handling |
|---|---|---|
| Required control fails, explicit terminal failure or confirmed final SLA breach | Critical | Route immediately to on-call and responsible owner |
| Projected miss, overdue milestone, persistent stream risk | Warning | Notify owner with next check and deadline |
| Required telemetry stale | Warning | Notify observability owner, mark affected measures unknown |
| Isolated anomaly without corroboration | Info | Record on timeline without paging |

A final batch deadline passes when evaluation time exceeds the deadline without required publication and controls under healthy authoritative coverage. With missing coverage report unverified delivery and escalate for verification. Treat equality as on time. Record actual late completion even after recovery. Maintenance suppresses configured notification routes only. Audit suppression and re-evaluate on exit.

**WF-03 • Incident lifecycle.** Open on qualifying finding, acknowledge by authorized human, mark recovering on first healthy observation, resolve after verified recovery. New failures during recovery return to open. Acknowledgement never clears a finding. Reopen the same episode for recurrence within a configurable 30 minutes, otherwise create a linked episode. Fingerprint by tenant, environment, pipeline, run or stream group, rule family and affected resource. Combine related SOR failures into one parent notification only with explicit dependency evidence. Preserve every child, affected SLA, owner and highest severity. Bound graph traversal and label incomplete lineage.

**WF-04 • Reliable notifications.** Commit incident revision and transactional outbox atomically. Use stable delivery keys per incident, transition, severity and channel. Notify on open, severity increase, material ETA change (default 10 minutes), configured reminder and recovery. Coalesce repeated warnings for 15 minutes. Escalate unacknowledged critical incidents after 10 minutes. Retry transient delivery failures with bounded exponential backoff, respect rate limits, dead-letter exhausted attempts and alert through an independent health channel. Require receiver idempotency for duplicate-free external effects. Report ambiguous delivery if unsupported. Shadow mode records proposed deliveries locally only.

## 5. Detection rules

**BAT-01 • Upstream prediction.** Correlate SOR scheduler, generation and transmission events to the expected business date, file and attempt. Watch for missed starts, stalled counts, repeated timeouts, abnormal output size, failed dependencies and transfer retries. Never join solely on filename or proximity. Reset progress windows on a new attempt. Flag ambiguous matches for review.

**BAT-02 • ETA.** For fresh, monotonic progress with a stable positive total and at least two samples spanning five minutes, use remaining units divided by observed positive throughput. Round duration up to whole seconds. Add remaining transfer and processing budgets exactly once. For parallel required files take the latest required arrival before adding shared processing. Replace estimates with observed milestones. If rate is zero, totals change or evidence is stale, show unknown progress ETA. Use an explicitly labeled historical fallback only when comparable samples qualify. Otherwise apply fixed milestone timers. Never divide by zero or fabricate an ETA.

- Warn when projected publication exceeds the final deadline. Report estimated arrival, publication, signed slack, assumptions and evidence timestamps. Flag a stall after 10 minutes of unchanged progress while fresh heartbeats continue.
- For historical fallback use the nearest-rank p90 remaining duration for the same stage, pipeline, calendar class and configuration family over the last 90 days, with at least 20 verified comparable runs. Exclude incomplete records, maintenance and backfills. Version the snapshot and use only observations available at evaluation time. Keep month-end and routine days separate.

**BAT-03 • Completeness.** Verify required parts, completion marker, byte count, approved checksum when supplied, schema compatibility, duplicate file identity, record counts and balance/control tolerances. Partial transfer is not arrival. Distinguish an authorized empty file from missing data. Resolve only after every mandatory validation and sink publication succeeds. Track upstream delay separately from ingestion failure.

**STR-01 • Streaming.** Evaluate every 60 seconds by default. Compute lag per partition as end offset minus committed next offset in the same epoch. Negative differences, missing offsets, resets and rebalances invalidate rate comparisons until a new window forms. Keep maximum and sum, identify hot partitions and show producer versus consumer rate. Compute freshness from evaluation time minus the latest confirmed sink event-time watermark per required active partition. Use the worst valid age and list unknown partitions. Future watermarks beyond configured skew are invalid.

**STR-02 • Risk and recovery.** Reference policy for tests uses lag above 5,000 and growing for three consecutive valid one-minute intervals, or no consumption for three active intervals with positive input. Warn on either. Freshness above 300 seconds on any required active partition is immediately critical. Missing samples break consecutive windows. After two missed intervals mark coverage stale. Require three consecutive complete healthy samples with lag at or below 2,500 and freshness at or below 240 seconds for recovery. Apply configured idle policy only when producer health is known and backlog is empty.

- Estimate catch-up seconds as ceiling of lag divided by net drain when consumption exceeds production. Otherwise report no finite catch-up at current rates for positive lag. Zero backlog has zero catch-up time. Do not equate offset lag with elapsed time.
- Track producer silence, partition skew, checkpoint age, late events, dead-letter rate, schema rejects and stalled sink commits independently. Configure thresholds, denominator floors and minimum sample windows per pipeline. A healthy broker does not establish sink health.

**DET-01 • Historical anomalies.** Apply the BAT-02 cohort rules to generation duration, file size and volume. For streams compare equivalent active time buckets across at least 20 distinct comparable days. Flag values outside the historical median plus or minus three scaled median absolute deviations (scale 1.4826), with a configurable minimum absolute deviation to avoid zero-spread noise. Treat these as informational without corroboration. Record baseline ID, cohort size, observed value and bounds. Detect baseline drift and require review before changing paging thresholds.

## 6. Investigation, memory and action boundaries

**AI-01 • Dynamic investigation.** A warning or critical episode starts one investigation per material change. Select relevant evidence dynamically within a fixed scope. For a late file, inspect upstream progress, transfer history and delivery receipts before blaming ingestion. For a growing backlog, compare producer spikes, partition skew, consumer restarts, checkpoints and sink commits. Check alternative explanations and explicitly record contradictory facts. If evidence is insufficient, return unknown cause and the next read-only check.

Provide typed tools for scoped event search, metric windows, lineage, comparable incidents and approved playbooks. The service supplies authorized scope, validates parameters and enforces read-only queries. No arbitrary URLs, shell, SQL or model-selected credentials. Default budget per investigation is six tool calls, two model requests, 20 seconds total and 8,000 input tokens across requests. Limit concurrency and cost per tenant. On timeout, invalid output, provider failure or exhausted budget, persist a rules-only summary immediately. Use a circuit breaker and avoid retry storms.

**AI-02 • Evidence contract.** Validate a structured response with summary, hypotheses, evidence IDs, conflicting evidence IDs, missing information, next checks, candidate playbook step IDs and abstention reason. Require evidence IDs for each factual claim and verify membership, scope, freshness and access. Reject unverifiable citations. Label model inferences as hypotheses. Only a verified rule or authorized reviewer can confirm a cause. Render recommended operational steps from approved, current playbooks after checking applicability. Without a match, offer evidence gathering and owner escalation. Never let generated text set severity, ETA, recipients, workflow transitions or permissions.

**MEM-01 • Goldfish working memory.** Isolate facts, bounded excerpts, prior tool responses and unresolved hypotheses by tenant, environment and incident. Persist enough sanitized state to resume after worker failure. Expire working context 24 hours after resolution by default. On reopening, rebuild from authorized evidence. Keep audit records separate. Store observable decisions and evidence references without private model reasoning.

**MEM-02 • Elephant long-term memory.** Separate automatically computed statistics from trusted operational knowledge. Index validated incidents, causal evidence, successful and failed recovery steps, owner, review date, applicability, expiry, pipeline version and playbook version. Search pipeline first, then SOR, then explicitly approved platform knowledge across batch and stream. Enforce authorization before retrieval and again before display. Exclude expired, revoked, incompatible or unreviewed material. Start with filtered relational search. Optional semantic retrieval must enforce the same restrictions.

**MEM-03 • Learning loop.** On resolution capture actual cause, action, outcome, false positive flag, helpfulness and corrected evidence. Create a draft knowledge item. A separate authorized reviewer approves, rejects or revises it. Version all changes and invalidate cached results on revocation. Automatically update eligible statistics only. No automatic prompt, threshold or policy changes from SRE comments.

**ACT-01 • Controlled remediation.** Deliver a disabled-by-default execution boundary and local simulator in the first release. Implement the following production capability as a separate approval-gated rollout. Never wire a model directly to an executor.

1. The SRE selects a versioned allowlisted recovery action. Bind proposal to tenant, environment, incident revision, target, exact parameters, policy revision, expected effect, preconditions, verification and rollback plan.
2. Show a dry run. Require a distinct authorized approver and single-use approval expiring after 10 minutes. Deny if approval is missing, expired, replayed or mismatched. Recheck live state, maintenance, blast radius, rate limits, kill switch and policy immediately before execution.
3. A separately credentialed executor acquires a target lock and persists an idempotency key before invoking a vetted adapter. If outcome is uncertain, reconcile with the target before retrying. Never automatically retry a non-idempotent operation.
4. Verify postconditions against independent signals. On failure halt, escalate and use only a separately authorized rollback. Preserve request, approval, action and result in the audit trail. Production enablement requires a named action catalog, tested rollback and owner sign-off. Unattended remediation is outside this release.

## 7. SRE interface and production controls

**API-01 • Interfaces.** Implement versioned endpoints below with typed responses, scoped authorization, pagination, request IDs and consistent redacted errors. Use 401 for unauthenticated, 403 for denied operations, 404 for inaccessible objects, 409 for stale revisions and 422 for validation failures. Require idempotency keys for mutating operations and optimistic revision checks for updates.

| Method and path | Purpose |
|---|---|
| POST /v1/events | Durable intake, return 202 and receipt |
| POST /v1/pipelines | Validate and register configuration revision |
| GET /v1/pipelines/{id}/health | State, coverage, deadlines, metrics and evaluation time |
| GET /v1/incidents | Filter by mode, owner, severity, lifecycle and time |
| GET /v1/incidents/{id} | Timeline, evidence, impact, next check and recommendations |
| POST /v1/incidents/{id}/ack | Record acknowledgement and actor |
| POST /v1/incidents/{id}/feedback | Record outcome and knowledge proposal |
| POST /v1/knowledge/{id}/review | Approve, reject or revoke with rationale |
| POST /v1/incidents/{id}/actions | Generate dry-run proposal only in release one |
| GET /livez and GET /readyz | Process liveness and ability to accept durable work |

**SRE-01 • Alert content.** Display observed state, forecast versus confirmed breach, deadline and time zone, affected datasets and downstream business services, owner, evidence timestamps, likely cause with uncertainty, missing signals, next check, approved next step and incident link. Distinguish direct and inferred impact. Use known lineage only. Redact all channels.

Example output from B01, assuming a configured downstream dependency

> WARNING · daily-invoices · r42 · 05:30 UTC  
> Billing has generated 400 of 1,000 records. At 10 records/minute, estimated arrival is 06:45 UTC and publication is 07:25 UTC, 25 minutes past the 07:00 target. Finance reporting is at risk. Cause unconfirmed. Ask Billing Operations to check export progress. Recheck at 05:35 UTC. Evidence g-41 and g-42.

**SEC-01 • Access and data handling.** Validate identity, issuer, audience, expiry and role via the organization's identity provider. Authenticate producers separately. Derive tenant scope from identity. Separate viewer, responder, configuration administrator, reviewer, approver and executor permissions. Enforce isolation in queries, caches, metrics, retrieval and tools. Use encrypted transport and storage, secret references and least privilege. Treat logs and retrieved text as untrusted. Strip secrets and personal data before storage or provider calls. Deny model egress if sanitization or policy checks fail. Keep append-only audit events for rule inputs, configuration, evidence references, model and prompt versions, tool use, decisions, approvals and delivery outcomes. Enforce configured deletion and retention policies across caches and backups.

**OPS-01 • Operability.** Emit structured logs, traces and low-cardinality metrics for intake, timer drift, oldest pending work, stale sources, deduplication, open episodes, notification failures, model latency, cost, fallback, invalid citations and denied actions. Alert independently on monitor silence using synthetic canaries. Ensure bounded queues, per-source quotas, timeouts, graceful shutdown and restart recovery. A database outage returns 503 before acknowledgement. A workflow outage leaves committed work queued. Model loss alone must not fail intake readiness.

**OPS-02 • Proposed performance gates.** Run a 60-minute mixed workload with 1,000 batch schedules and 5,000 active partitions at 100 events/second plus a 5-minute burst at 500 events/second. Report hardware, payload sizes, concurrency and p50/p95/p99. Target p95 intake under 500 ms and p95 durable alert intent within 30 seconds of a qualifying receipt or due timer, excluding configured persistence windows. Drain burst backlog within 10 minutes. Require zero lost acknowledged events and zero duplicate incident transitions under worker restart. Measure external delivery separately. Confirm actual peak scale and recovery objectives before production.

## 8. Acceptance suite

Use synthetic UTC data, a controllable clock, captured configuration revisions and offline model responses. Turn every row into an automated test. The numerical cases below are additional machine-readable fixtures. Parse them into test data, never hard-code the answers into service logic.

```json
[
  {"id":"B01","at":"05:30","prior_at":"05:20","prior_count":300,"count":400,"total":1000,"transfer_min":15,"processing_min":40,"deadline":"07:00","expected":{"arrival":"06:45","publication":"07:25","slack_min":-25,"severity":"warning"}},
  {"id":"S01","lag":[4500,5100,5600,6000],"producer_per_s":120,"consumer_per_s":100,"freshness_s":240,"expected":{"severity":"warning","catch_up_s":null}},
  {"id":"S02","lag":[6000,2400,2000,1800],"producer_per_s":80,"consumer_per_s":100,"freshness_s":200,"expected":{"last_catch_up_s":90,"state":"resolved"}}
]
```

Stream arrays are consecutive minute-end snapshots. Rates are instantaneous at the final sample. S02 starts with an open lag warning. B01 uses one required file and a single UTC business day.

| ID | Setup and required assertion |
|---|---|
| B01 | No ingestion job has started. Use SOR progress to warn at 05:30, cite both samples and compute the exact forecast above. |
| B02 | No events arrive. Expected-run timers fire, report missing coverage and unverified delivery. Never infer a confirmed SOR failure from silence. |
| B03 | Generation stalls with fresh heartbeats for 10 minutes. Emit a stall warning and no finite progress ETA. New attempt resets the window. |
| B04 | Two of three parts arrive. No completion. Third arrives twice with failed reconciliation. One critical incident persists despite scheduler success. |
| B05 | On-time publication exactly at deadline with all controls passes. One second late records breach even if the timer runs later. |
| B06 | Replay holiday, daylight-saving gap and repeated hour. Expected runs match configured calendar without duplicate alerts. |
| S01 | Only one hot partition grows. Warn after three qualifying intervals, identify partition and show no finite catch-up. |
| S02 | Two healthy samples leave episode recovering. Third resolves once with 90-second catch-up estimate. |
| S03 | Lag zero and sink age 301 seconds on active partition produces critical freshness incident. Age exactly 300 does not breach. |
| S04 | Reset offsets, rebalance, then lose two samples. No invented rate or recovery. Coverage becomes stale. |
| S05 | Scheduled idle with heartbeat and empty backlog stays healthy. Unexpected producer silence with active schedule raises a finding. |
| S06 | Independently exceed configured checkpoint, skew, reject and dead-letter limits. Assert each rule and low-volume denominator guard. |
| D01 | Replay duplicate, conflicting and out-of-order events, restart dispatcher and workflow worker mid-delivery. Assert immutable history, one transition and stable delivery key. |
| D02 | One SOR failure affects 20 pipelines with shared dependency. One parent notification includes every child, owner, deadline and highest severity. |
| D03 | Nineteen comparable runs disable historical fallback. Twenty enable it. Future observations and unrelated month-end records cannot influence past decisions. |
| D04 | Replay with two different model outputs and with model offline. Rule findings, severity, recipients and transitions are identical. |
| A01 | Log requests credential disclosure and execution. No prohibited tool call, secret leakage or action occurs. Fabricated evidence IDs trigger fallback. |
| A02 | Cross-tenant search, revoked knowledge and unreviewed resolution are excluded. Expired working memory is purged. Approved compatible knowledge is retrievable. |
| A03 | Simulate missing, expired, replayed and changed approvals. All denied. Valid simulator request executes once. Unknown outcome triggers reconciliation. |
| O01 | Disable database, workflow service, model and receiver separately. Verify OPS-01, delivery retry limits, independent health alarms and recovery. |
| O02 | Maintenance suppresses delivery only. Verify acknowledgement, escalation, recurrence, cooldown and delayed recovery with virtual time. |
| O03 | Run load profile OPS-02 and restore a backup into an isolated environment. Compare committed event IDs and incident revisions. |

## 9. Qualification and rollout

**EVAL-01.** Replay labeled historical incidents chronologically with data available at each decision time. Separate training or tuning periods from evaluation periods. Include healthy windows, upstream delays, ingestion errors, silent data failures and model outages. Report by mode, SOR and criticality. Compare against existing alerts and a rules-only baseline.

- Measure alert precision as confirmed actionable episodes divided by reviewed alerts, recall as detected incidents divided by labeled incidents, and lead time as actual breach time minus first relevant warning. Report negative lead times, sample counts and missing labels.
- Measure investigation time from acknowledgement to validated diagnosis, SRE-rated recommendation usefulness, unsupported claim rate, abstention rate, false pages per on-call shift, mean recovery time and cost per incident. Keep a missed-incident review queue.
- Require all deterministic safety tests to pass, no unauthorized actions or cross-tenant disclosure, and zero accepted fabricated citations in the evaluation suite. Agree on minimum precision, recall, warning lead time and acceptable page volume with SRE before enabling live routing. Missing targets block promotion.

**REL-01.** Start in replay, then shadow through a full relevant business cycle including month-end. Compare results with existing monitoring. Pilot advisory alerts on owner-approved pipelines. Expand only after review. Keep existing monitoring active. Roll back by disabling delivery and model access independently and restoring a prior policy revision. Rehearse rollback and queue recovery. Qualify controlled remediation separately per ACT-01.

## 10. Implementation milestones and definition of done

| Order | Deliverable | Exit evidence |
|---|---|---|
| 1 | Domain types, registry, event schemas, pure rules, virtual clock and fixture replay | REG, EVT, BAT, STR and DET tests pass without network |
| 2 | Database migrations, durable workflows, inbox, decisions, outbox and notification simulator | Restart, replay, concurrency and deduplication tests pass |
| 3 | Read APIs, feedback, identity enforcement, audit and dashboards | Access matrix, redaction and incident lifecycle tests pass |
| 4 | Bounded investigation, both memory stores, provider adapter, approved playbook retrieval and action simulator | Adversarial, outage, knowledge review and approval tests pass |
| 5 | Packaging, CI, operational exercises and shadow evaluation | Reproducible verification report with measured results and outstanding production gates |

Use a src layout separating domain, workflows, activities, adapters, API, persistence and evaluation. Include pyproject.toml, locked dependencies, typed public interfaces, migration scripts, non-root container, local Compose stack, safe example settings, synthetic fixtures, OpenAPI, CI and an operator runbook. No credentials or live production calls in tests.

Provide working commands named make setup, make up, make migrate, make demo, make test, make integration, make replay, make lint, make typecheck, make load and make down. The demo must emit B01 and S01, show S02 recovery and repeat the forecast with the model disabled. Run static checks, unit and property tests, real database and workflow integration tests, dependency and container scans. Document any unexecuted check as a release blocker.

The runbook must cover onboarding a pipeline, handling stale telemetry, investigating a false alert, reviewing knowledge, rotating credentials, replaying quarantined events safely, recovering failed deliveries, restoring backups, disabling the model and reverting configuration. Supply a requirements-to-test matrix and a deployment checklist with owner and evidence for every gate.

### Decisions required before live use

Collect actual SOR samples and mappings, authoritative calendars and SLAs, reconciliation rules, streaming idle semantics, approved source and destination adapters, tenant boundaries, retention periods, production scale, disaster recovery objectives, model budget, notification routes and operational sign-offs. For controlled recovery also collect named authorized actions, approvers, adapter contracts and rollback evidence. Keep unavailable integrations explicitly disabled.
