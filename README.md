# BudgetBeacon

BudgetBeacon is a stateful SLO error-budget and deployment gate service. It accepts probe outcomes and cumulative counters, evaluates service windows, records incident exclusions, delivers alert transitions over HTTP, and issues deployment decisions with replayable evidence.

## Start the service

Use Linux with Node.js 22.18 or later.

```sh
npm ci
npm run build
npm test
npm start -- --config budgetbeacon.config.json
```

The supplied configuration listens on `127.0.0.1:8787`. The service is designed for a trusted operator and deployment network. Use an authenticated upstream proxy for shared access. Set `notify.url` to an HTTP(S) receiver and configure its idempotency handling before enabling external delivery. The server prints its listening address and journal position as JSON. It closes the HTTP listener and finishes queued writes on SIGINT or SIGTERM.

Relative journal paths resolve from the configuration file directory. With no configuration argument, paths resolve from the process working directory. The config uses milliseconds. `evaluation.intervalMs` controls background evaluation and `notify.intervalMs` controls outbox dispatch. Zero selects manual operation for that interval. The initial configuration uses manual evaluation and has the receiver disabled. If the receiver is disabled, budget and alert transitions still persist and notices remain queued.

```sh
npm run demo
npm run bench
node dist/cli.js help
```

The demo creates an isolated journal, starts the actual HTTP API and a separate HTTP alert receiver, and drives both from a fixed clock. It asserts counter wrap, a frozen release, opening and resolving notices, an incident exclusion, an approved release, and readback after restart. The benchmark prints exact checksums and elapsed milliseconds for history append, multi-service calculation, indexed window reads, and verified journal replay. Its default workload processes 60,250 observations across 24 services. Tune `BENCH_SERVICES`, `BENCH_POINTS`, `BENCH_HISTORY_BATCHES`, and `BENCH_WINDOW_READS` when comparing machines or changes.

## Measure and publish

Register a service objective, then its source assignments. Example v1 request payloads follow. All POST bodies use `Content-Type: application/json`. Timestamps are Unix milliseconds or explicit UTC ISO-8601 strings. Policy contracts use contiguous per-service versions and increasing effective times. A source assignment is effective at observation time. Published and accepted historical assignments retain their original service ownership.

```sh
curl -sS http://127.0.0.1:8787/v1/objectives \
  -H 'Content-Type: application/json' \
  -d '{"service":"store","version":1,"effectiveAt":0,"target":0.999,"calendar":{"kind":"rolling","durationMs":86400000},"maxGapMs":600000,"minimumRequests":1,"gateShortMs":300000,"gateMaxBurn":2,"rules":[{"id":"fast","shortMs":300000,"longMs":1800000,"threshold":4,"recovery":0.5,"openAfter":1,"resolveAfter":2,"severity":"critical"}]}'

curl -sS http://127.0.0.1:8787/v1/sources \
  -H 'Content-Type: application/json' \
  -d '{"source":"http-probe","effectiveAt":0,"service":"store","kind":"probe"}'

at=$(($(date +%s)*1000-1000))
curl -sS http://127.0.0.1:8787/v1/observations \
  -H 'Content-Type: application/json' \
  -d "{\"observations\":[{\"source\":\"http-probe\",\"generation\":\"startup\",\"sequence\":1,\"at\":$at,\"kind\":\"probe\",\"outcome\":\"good\"}]}"

curl -sS http://127.0.0.1:8787/v1/services/store/budget \
  -H 'Content-Type: application/json' -d '{}'
```

An observation ID is the tuple of source, generation, and sequence. Exact retries are accepted idempotently. A conflicting ID rejects the batch. Late observations preserve their event time and can revise the current published tick. Watermarks track highest sequence, latest event time, and unique receipt count per source generation.

Counter sources use `kind: "counter"` and readings with `total` and `bad`. A source may declare an exclusive positive modulus. Within a generation and route revision, the first sample is an anchor. Later contiguous samples yield a delta attached to the later reading's event time. A decrease with a declared modulus uses a single modular wrap. An unbounded decrease reports a reset. A sequence gap, a time gap beyond the objective, or a delta with more errors than requests contributes uncertainty. Agents should change generation after a known restart and sample often enough to prevent ambiguous multi-wrap readings.

Windows use half-open intervals `[start, end)`. Rolling windows use UTC elapsed time. Local-day and local-month budgets use IANA zone boundaries, including 23-hour and 25-hour days. The budget accounting window begins at the later of the period start and the objective's effective time. Rolling alert and gate windows measure their full configured span and apply the current enabled objective. Sources are considered expected at the end of a window. Missing recent measurements and counter anomalies are exposed in quality fields. `window-audit` also reports internal gaps per source for investigation.

### Grouped probe coverage

A service measured by several redundant probes can declare `groups` on its objective. Each group lists the `sources` that measure the same signal, a `minimumSources` count, and whether it is `critical`:

```sh
curl -sS http://127.0.0.1:8787/v1/objectives \
  -H 'Content-Type: application/json' \
  -d '{"service":"store","version":2,"effectiveAt":0,"target":0.999,"calendar":{"kind":"rolling","durationMs":86400000},"maxGapMs":600000,"minimumRequests":1,"gateShortMs":300000,"gateMaxBurn":2,"rules":[],"groups":[{"id":"edge","sources":["edge-a","edge-b","edge-c"],"minimumSources":2},{"id":"canary","sources":["canary"],"minimumSources":1,"critical":true}]}'
```

Coverage is judged per group against the sources expected in each window, so a group's surplus never covers another group's shortfall; a `critical` group demands all of its own sources, and one of its probes going silent fails the budget and gate even when the rest of the service is healthy. A non-critical group admits up to `minimumSources` measured probes; with two or more redundant probes the default `minimumSources` is one fewer than the group size, so a single redundant probe may be missing while the budget and admission are still evaluated from the measured traffic. A source may appear in only one group per contract, and sources listed in no group must all report.

When a contract declares groups, a window whose only defect is a tolerated silent probe stays usable: `hasWindowData` admits it as long as every group meets its threshold, while gaps, resets and invalid counter deltas still withhold evidence. `windows`, `budget` and `window-audit` expose `quality.coverage` with each group's expected, measured and missing sources. Objectives published before grouped coverage omit `groups` entirely, so their stored form, fingerprints, alerts and gate receipts replay unchanged; a later grouped contract does not reinterpret the earlier evidence.

An earned budget is `requests × (1,000,000 − target_ppm)` microrequests. Spent budget is `errors × 1,000,000`. The balance persists integer strings and threshold comparisons use exact rational arithmetic. `burnRate` and `remainingFraction` are display ratios. An unavailable ratio is represented as JSON null. Evidence insufficient to admit a change fails closed.

## Incident, notification, and gate

Use `POST /v1/incidents` with `service`, `id`, `confirmedBy` and `note`. Optionally pass `fromAlert` as an episode ID belonging to the same service. A linked alert episode can confirm one incident. Use `POST /v1/exclusions` with `service`, `incidentId`, `revision`, `start`, `end`, `state`, `sources`, `operator` and `reason`. Use `sources: null` for service-wide coverage or an array of valid source IDs. Revisions start at 1 and progress contiguously. Use `revoked` for a revocation revision. Overlapping scopes are unioned before accounting. Publish a fresh budget to apply the revision. Older budgets retain their original evidence.

An alert opens when both of its windows meet the opening threshold for the configured number of distinct evaluation ticks. It resolves when both windows reach the recovery threshold for the configured healthy streak. Intermediate and unknown signals interrupt the relevant streak. Unknown signals preserve open episodes. A retired rule resolves its episode with the retired signal. Evaluating an updated budget in the same tick revises the evidence without adding a second tick.

The budget event and its derived outbox transitions commit together. Dispatch posts an opened or resolved notice with a stable `Idempotency-Key` and records the HTTP receipt. HTTP 2xx acknowledges delivery. Failures retry with bounded exponential backoff. The opening notice is acknowledged before the matching resolution is sent. A crash after receiver acceptance may repeat the POST. The receiving endpoint can make repeated delivery harmless by storing the idempotency key.

Use `POST /v1/changes` with `id`, `service`, `actor`, `kind` and `description`. Supported kinds are `routine` and `emergency`, both subject to the published gate policy. Issuance serializes the budget and alert checks with the decision write. A receipt has `approved` or `frozen`, machine-readable reasons, the budget/freeze fingerprints, short-window evidence, objective and exclusion revisions, and any active critical episode IDs. Retry with the same ID and fields to read the original result. Submitting different fields for an existing ID yields HTTP 409.

## HTTP readback

Prepend `/v1` to the paths below. Services, change IDs, incident IDs and source IDs go in the indicated path segments. A query without a revision reads the latest published budget. Observation and audit offsets are zero-based. Change and trace cursors are journal sequence numbers.

| Method and path | Result |
| --- | --- |
| GET `/status` | Journal readiness, v1 head and recovered tail byte count |
| GET `/services` | Registered service IDs |
| POST `/evaluations` | Evaluate selected services at one time using optional `services` and `asOf` |
| GET `/services/{service}/status` | Objective, latest published budget, stale input reasons and source activity |
| GET `/services/{service}/observations?start=&end=&source=&after=&limit=` | Accepted observations and effective source assignments |
| GET `/sources?source=` and GET `/watermarks?source=` | Route contract history and intake watermarks |
| GET `/sources/{source}/activity?start=&end=` | Time-scoped assignment and generation diagnostics |
| GET `/services/{service}/objectives` | Service objective versions |
| GET `/services/{service}/budget?revision=` | Published balance, freeze reasons, and evidence |
| GET `/services/{service}/budget-history?after=&limit=` | Published revision summaries |
| GET `/services/{service}/windows?revision=` | Indexed rolling and accounting windows |
| GET `/services/{service}/window-audit?revision=&window=&after=&limit=` | Replay of included, excluded and unmeasured contributions |
| GET `/services/{service}/preview?asOf=&through=` | Ephemeral calculation against current inputs or a historical journal prefix |
| GET `/services/{service}/reconciliation?from=&to=` | Changes in inputs, totals, windows and freezes across two revisions |
| GET `/services/{service}/incidents` | Confirmed incidents |
| GET `/services/{service}/incidents/{id}/exclusions` | Scope revision history |
| GET `/services/{service}/incidents/{id}/impact?revision=&window=` | Historically covered, shared and uniquely excluded contributions |
| GET `/services/{service}/alerts?limit=` | Current alert states and recent episodes |
| GET `/notices?service=` and GET `/notices/{digest}` | Pending notices and stored delivery attempts |
| POST `/dispatch` | Send due notices using optional `limit` |
| GET `/services/{service}/changes?after=&limit=` | Paginated decision receipts |
| GET `/changes/{id}`, GET `/changes/{id}/replay`, GET `/changes/{id}/proof` | Archived decision, verified prefix and linked evidence |
| GET `/trace?after=&limit=&service=&through=` and GET `/trace/{seq}` | Journal metadata and per-entry evidence links |

## V1 persistence, recovery, and samples

`samples/checkout.v1.jsonl` is a journal created by the same service used in the demo. Its eight frames contain an objective, source assignments, raw counters and probes, an incident and exclusion, and two complete published balances. The corresponding exchange carries portable facts and arithmetic checkpoints. Exchange import regenerates each checkpoint from the original facts before publishing the destination. Use a new destination for import and restore.

```sh
node dist/cli.js verify --config samples/native.config.json
node dist/cli.js entry --config samples/native.config.json --seq 8
node dist/cli.js balance --config samples/native.config.json --service checkout --revision 1
node dist/cli.js reconcile --config samples/native.config.json --service checkout --from 1 --to 2
node dist/cli.js audit-window --config samples/native.config.json --service checkout --window budget
node dist/cli.js import-v1 --config budgetbeacon.config.json --input samples/checkout.v1.exchange.json
node dist/cli.js snapshot --config budgetbeacon.config.json --output backup.v1.jsonl
```

Each newline-terminated v1 journal frame has a sequence number, receipt time, parent digest, event body and SHA-256 digest. The single writer synchronizes an append before projecting it. Complete malformed records stop replay. Opening with the writer truncates an unterminated final frame and reports the number of recovered bytes. The journal is append-only and the process keeps indexes in memory. Use a local Linux filesystem that supports hard links and synchronizing directories. A verified snapshot can preserve an entire journal or a chosen `--through` prefix, including pending delivery and gate history. A portable exchange is for measurement histories with arithmetic checkpoints.

Use `decision --id changeId` against a journal that contains deployment requests to reconstruct a receipt, the policy active at its evaluation, the published balance and critical episode references. Use `entry --seq n` to inspect a linked journal entry.

Offline `ingest-file` reads one observation JSON object per line. It uses the same validation and idempotency rules as HTTP. Pass `--batch-size` to bound the transaction size. If a later batch fails, accepted earlier batches remain durable and the input can be retried once corrected.

A writer lock surviving an unclean exit protects the ledger from concurrent writers. Use `recover-lock` offline in the original host and PID namespace after the writer exits. If the owner cannot be verified, inspect the writer state before clearing the lock manually. Keep copies of raw journals for upgrade validation, including their Node/ICU timezone version where local calendar replay is required.

`ManualClock` and an injectable `Boundary` let tests conditionally interrupt the budget publication, alert transport, and gate issuance. The native suite uses real subprocess exits and an HTTP receiver to verify durable behavior at these boundaries.

## Source layout

| Directory | Entry point |
| --- | --- |
| `src/ingest` | `IngestIndex`, `observationBatch` and offline `ingestFile` |
| `src/windows` | `evaluateWindows`, counter contributions, grouped coverage and archived audit |
| `src/policy` | `PolicyIndex`, calendar periods and exclusion coverage |
| `src/budget` | `calculateBudget`, `BudgetLedger` and revision reconciliation |
| `src/alerts` | `AlertLedger`, dual-window evaluation and webhook delivery |
| `src/changegate` | `decide` and `GateLedger` |
| `src/journal` | v1 framing, exclusive writer, replay input and archive boundaries |
| `src/runtime`, `src/http` | `Beacon`, `Projection`, command serialization and HTTP resources |
