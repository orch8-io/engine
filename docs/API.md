# Orch8 Engine — API Reference

> **Stability: stable**, covered by the [1.0 stability contract](../STABILITY.md).

Canonical base URL: `http://localhost:8080/api/v1` (listen address configurable via `ORCH8_HTTP_ADDR`)

> **Scope:** this is a curated guide to common requests and concepts, not the
> complete wire contract. The running server's `/api-docs/openapi.json` and
> `/swagger-ui` are generated from the current code and are authoritative for
> fields, status codes, and routes.

The Durable Agent Handoff Protocol endpoints—portable work offers, policy
compilation, gateway validation, receipts, profiles, conformance certificates
and badges, and commercial relay validation—are covered in
[Agent continuity product](AGENT_CONTINUITY_PRODUCT.md) and generated under the
`continuity-product` OpenAPI tag.

All request/response bodies are JSON. Dates use ISO 8601 / RFC 3339 format.

Product routes are served under `/api/v1`. Bare product paths remain compatibility
aliases for pre-versioned clients. New integrations should always use `/api/v1`.
Health, metrics, Swagger UI, and the OpenAPI JSON remain at root paths.

Bare compatibility responses advertise their lifecycle at runtime:

- `Deprecation: @1767225600` marks them deprecated since 2026-01-01 using the
  RFC 9745 structured timestamp.
- `Sunset: Sat, 01 Jan 2028 00:00:00 GMT` is the earliest planned removal date.
- `Link: </api/v1/...>; rel="successor-version"` preserves the path and query
  of the canonical replacement.

The headers do not change legacy response behavior. `/api/v1` responses omit
them. CI exercises both mounts so new route groups cannot silently escape the
version lifecycle contract.

## Authentication

When `ORCH8_API_KEY` is set, every endpoint requires an `x-api-key` header — including `/metrics`, `/swagger-ui`, and `/api-docs/openapi.json`. `ORCH8_REQUIRE_TENANT_HEADER` defaults to `true`; authenticated requests must also carry an `x-tenant-id` header unless a capability-scoped tenant key supplies the authoritative tenant. Disabling tenant-header enforcement requires the explicit `ORCH8_ALLOW_NO_TENANT_ISOLATION=1` risk acknowledgement. Tenant-owned resources remain scoped to the authenticated tenant.

Only the health probes (`/health/live`, `/health/ready`, `/info`) and inbound public webhooks (`POST /webhooks/{slug}`, which use their own per-trigger secrets) stay public, so load-balancer checks and third-party webhook callers keep working.

Tenant API keys are capability-scoped principals. `POST /api/v1/api-keys`
accepts any combination of `operator`, `worker`, `device`, `publisher`,
`approver`, and `auditor`; omission defaults to `operator`. The root key alone
mints/revokes keys. `operator` covers the tenant API, while narrower roles are
restricted before routing: workers to worker protocol paths, devices to mobile
paths, publishers to sequence/release paths plus read-only plugin paths
(plugin registration and `POST /sequences/migrate-instance` need `operator`),
approvers to approvals and `custom:human_input:<block>` instance signals (any
other signal type answers 403), and auditors to read-only requests. Existing keys migrate
with the compatibility grant and can be replaced progressively with
least-privilege keys.

---

## Health

### Liveness Probe

```
GET /health/live
```

Returns 200 while the process is running. On nodes that run the engine it returns 503 once the scheduler tick loop has not completed an iteration for `engine.liveness_stale_secs` (default 300, `ORCH8_LIVENESS_STALE_SECS`; `0` disables the check), so the orchestrator restarts a wedged scheduler.

**Response:** `200 OK` or `503 Service Unavailable`

---

### Readiness Probe

```
GET /health/ready
```

Returns 200 only if the database is reachable **and** the engine tick loop is running and has completed an iteration within `max(10 × tick_interval, 90 s)`. A server whose scheduler has died reports 503 even with a healthy database, so the load balancer stops routing work to a node that would accept instances but never execute them.

**Response:** `200 OK` or `503 Service Unavailable`

---

## Diagnosis and remediation

`GET /api/v1/instances/{id}/diagnosis` returns ranked, read-only findings.
`GET /api/v1/instances/{id}/remediations` converts applicable findings into
state-bound previews. Applying one requires `POST
/api/v1/instances/{id}/remediations/apply` with the exact `preview_id`; the
server re-diagnoses immediately, rejects stale/manual recipes, requires
`acknowledge_side_effect_risk: true` when appropriate, and returns durable
before/after evidence. Existing API-key and tenant authorization applies.

For an operator-wide read-only pass, run:

```bash
orch8 doctor --config orch8.toml --instance "<uuid>"
```

The command checks local configuration, readiness, CLI/server compatibility,
sequence storage, worker inventory, continuity control, and optional instance
diagnosis. `--strict` turns warnings into a non-zero exit status for CI.

---

## Durable tenant change feed

`GET /api/v1/changes` returns immutable audit-backed state changes in ascending
`(created_at, id)` order. Pass its opaque `next_cursor` back as `cursor` to
resume exclusively; same-timestamp batches cannot create gaps or duplicates.
The tenant comes from `X-Tenant-Id` (and overrides a query value), so a feed is
never cross-tenant.

`GET /api/v1/changes/stream` exposes the same contract over bounded SSE. Each
event's `id` is the next opaque cursor. Reconnect with `Last-Event-ID` (or an
explicit `cursor`, which takes precedence) to replay only changes after the
last committed client position. Streams are process-limited, use bounded
backpressure, and emit a redacted error event before retrying transient storage
failures. Audit entries are immutable, so rollback is represented as a later
state-change event rather than cursor rewinding.

---

## Sequences

### Create Sequence

```
POST /sequences
```

**Request Body:**

```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "tenant_id": "acme",
  "namespace": "default",
  "name": "welcome-campaign",
  "version": 1,
  "blocks": [
    {
      "type": "step",
      "id": "send_welcome",
      "handler": "email_send",
      "params": { "template": "welcome" },
      "retry": {
        "max_attempts": 3,
        "initial_backoff": 1000,
        "max_backoff": 60000,
        "backoff_multiplier": 2.0
      },
      "timeout": 30000
    },
    {
      "type": "step",
      "id": "wait_3_days",
      "handler": "sleep",
      "params": { "duration_ms": 259200000 }
    },
    {
      "type": "router",
      "id": "check_engagement",
      "routes": [
        {
          "condition": "data.opened == true",
          "blocks": [
            {
              "type": "step",
              "id": "send_followup",
              "handler": "email_send",
              "params": { "template": "followup" }
            }
          ]
        }
      ],
      "default": [
        {
          "type": "step",
          "id": "send_reminder",
          "handler": "email_send",
          "params": { "template": "reminder" }
        }
      ]
    }
  ],
  "input_schema": {
    "type": "object",
    "properties": {
      "email": { "type": "string" },
      "age": { "type": "integer", "minimum": 0 }
    },
    "required": ["email"]
  },
  "created_at": "2024-01-15T10:00:00Z"
}
```

**`input_schema`** (optional): a [JSON Schema](https://json-schema.org/) object describing the shape of `context.data` for instances of this sequence. When present:

- The schema itself is checked for well-formedness at sequence-create time — a broken schema is rejected with `400 Bad Request`.
- Every instance create (single and batch) validates its `context.data` against the schema. A payload that fails validation is rejected with `422 Unprocessable Entity` (the body lists each violation with its JSON-pointer path) **before** the instance is persisted.
- The schema doubles as the contract the dashboard renders a Run form from.

Omit `input_schema` (or set it to `null`) to accept any `context.data` unchecked.

**`sla`** (optional): an alert-only SLA policy `{ "max_runtime": <ms>, "max_step_runtime": <ms> }` (both fields optional, milliseconds). When an active instance's wall-clock lifetime exceeds `max_runtime`, or its current step's runtime exceeds `max_step_runtime`, the scheduler emits an `instance.sla_breached` webhook and increments the `orch8_sla_breached_total{type=...}` metric — **once per breach** (de-duplicated). The instance is **not** paused or failed; this is an alert, not a state change. (For a hard per-step deadline that fails the step, use `deadline` on a step instead.)

**`on_failure` / `on_cancel`** (optional): block lists run **best-effort** when the instance reaches terminal `Failed` / `Cancelled`. Each top-level **step** block is dispatched once with the instance's final context (its output is recorded under the step's block id); errors are swallowed (the instance is already terminal). Use to release a lock, post a death notification, etc. — so a failed/cancelled run doesn't silently vanish. v1 runs step blocks only (non-step blocks are skipped with a warning). `on_cancel` fires on both signal-driven cancellation and cancellation that completes through evaluation.

**Response:** `201 Created`

```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000"
}
```

---

### Get Sequence

```
GET /sequences/{id}
```

**Response:** `200 OK` — full `SequenceDefinition` object.

---

### Get Sequence by Name

```
GET /sequences/by-name?tenant_id=acme&namespace=default&name=welcome-campaign&version=1
```

| Parameter   | Required | Description                          |
| ----------- | -------- | ------------------------------------ |
| `tenant_id` | Yes      | Tenant identifier                    |
| `namespace` | Yes      | Namespace                            |
| `name`      | Yes      | Sequence name                        |
| `version`   | No       | Specific version (latest if omitted) |

**Response:** `200 OK` — full `SequenceDefinition` object.

---

## Instances

### Create Instance

```
POST /instances
```

**Request Body:**

```json
{
  "sequence_id": "550e8400-e29b-41d4-a716-446655440000",
  "tenant_id": "acme",
  "namespace": "default",
  "priority": "normal",
  "timezone": "America/New_York",
  "metadata": { "campaign": "spring-2024", "segment": "enterprise" },
  "context": {
    "data": { "email": "john@acme.com", "name": "John" },
    "config": { "sender": "noreply@orch8.io" }
  },
  "next_fire_at": "2024-01-15T14:00:00Z",
  "concurrency_key": "contact:john@acme.com",
  "max_concurrency": 1,
  "idempotency_key": "welcome:john@acme.com:2024-01-15"
}
```

| Field                  | Type     | Default      | Description                                                                                                                                                                                                                          |
| ---------------------- | -------- | ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `sequence_id`          | UUID     | **required** | Sequence to execute                                                                                                                                                                                                                  |
| `tenant_id`            | string   | **required** | Tenant identifier                                                                                                                                                                                                                    |
| `namespace`            | string   | **required** | Namespace                                                                                                                                                                                                                            |
| `priority`             | string   | `"normal"`   | `low`, `normal`, `high`, `critical`                                                                                                                                                                                                  |
| `timezone`             | string   | `"UTC"`      | IANA timezone                                                                                                                                                                                                                        |
| `metadata`             | object   | `{}`         | Arbitrary JSON metadata                                                                                                                                                                                                              |
| `context`              | object   | `{}`         | Execution context (data, config sections)                                                                                                                                                                                            |
| `next_fire_at`         | datetime | now          | When to start execution                                                                                                                                                                                                              |
| `concurrency_key`      | string   | null         | Key for concurrency limiting                                                                                                                                                                                                         |
| `max_concurrency`      | integer  | null         | Max parallel instances with same key                                                                                                                                                                                                 |
| `idempotency_key`      | string   | null         | Deduplication key                                                                                                                                                                                                                    |
| `dry_run`              | boolean  | `false`      | Simulate the run: side-effecting steps (HTTP/LLM/MCP calls, agent loops, event/signal emission, memory writes, block injection, external plugins) skip their real effect and return a stub; control flow and templating run normally |
| `dry_run_auto_approve` | boolean  | `false`      | With `dry_run`, auto-approve `human_review` gates with the default choice so the simulation flows past them. Ignored unless `dry_run` is true                                                                                        |
| `budget`               | object   | null         | Resource budget (token/step caps) enforced by the scheduler; when exceeded the instance is paused with `metadata.paused_reason = "budget_exceeded"`                                                                                  |

**Response:** `201 Created`

```json
{
  "id": "a1b2c3d4-...",
  "deduplicated": false
}
```

If `idempotency_key` matches an existing instance:

```json
{
  "id": "existing-instance-id",
  "deduplicated": true
}
```

---

### Create Instances (Batch)

```
POST /instances/batch
```

**Request Body:**

```json
{
  "instances": [
    { "sequence_id": "...", "tenant_id": "acme", "namespace": "default" },
    { "sequence_id": "...", "tenant_id": "acme", "namespace": "default" }
  ]
}
```

**Response:** `201 Created`

```json
{
  "count": 2
}
```

---

### Get Instance

```
GET /instances/{id}
```

**Response:** `200 OK`

```json
{
  "id": "a1b2c3d4-...",
  "sequence_id": "550e8400-...",
  "tenant_id": "acme",
  "namespace": "default",
  "state": "running",
  "next_fire_at": "2024-01-15T14:00:00Z",
  "priority": "normal",
  "timezone": "America/New_York",
  "metadata": { "campaign": "spring-2024" },
  "context": {
    "data": { "email": "john@acme.com" },
    "config": {},
    "audit": [],
    "runtime": { "current_step": "send_welcome", "attempt": 0 }
  },
  "concurrency_key": "contact:john@acme.com",
  "max_concurrency": 1,
  "idempotency_key": "welcome:john@acme.com:2024-01-15",
  "created_at": "2024-01-15T10:00:00Z",
  "updated_at": "2024-01-15T14:00:05Z"
}
```

---

### List Instances

```
GET /instances?tenant_id=acme&namespace=default&state=running,scheduled&limit=50&offset=0
```

| Parameter        | Type    | Default | Description                                                                                                          |
| ---------------- | ------- | ------- | -------------------------------------------------------------------------------------------------------------------- |
| `tenant_id`      | string  | —       | Filter by tenant                                                                                                     |
| `namespace`      | string  | —       | Filter by namespace                                                                                                  |
| `sequence_id`    | UUID    | —       | Filter by sequence                                                                                                   |
| `state`          | string  | —       | Comma-separated states to include                                                                                    |
| `offset`         | integer | `0`     | Pagination offset                                                                                                    |
| `limit`          | integer | `100`   | Page size, clamped to 1–1000 (`0` is treated as `1`)                                                                 |
| `metadata.<key>` | string  | —       | Filter to instances whose `metadata.<key>` equals the value. Repeatable — multiple `metadata.*` params AND together. |

**Metadata search.** Any query parameter prefixed `metadata.` filters on the instance's `metadata` object by top-level key — e.g. `GET /instances?metadata.env=prod&metadata.team=core` returns instances whose metadata has both `env=prod` and `team=core`. Matching is string-equality on top-level keys. On Postgres this is a JSONB containment (`@>`) query served by the existing GIN index on `metadata` (no Elasticsearch required, unlike Temporal search attributes); on SQLite it falls back to `json_extract`.

```
GET /instances?metadata.env=prod&metadata.team=core
```

**Response:** `200 OK` — paginated envelope:

```json
{ "items": [], "has_more": false }
```

`items` contains `TaskInstance` objects. `has_more` is true when the page is full
(another page may exist at the next `offset`).

---

### List Child Instances

```
GET /instances/{id}/children
```

Returns the instances spawned by `{id}` as sub-sequences (those whose `parent_instance_id` equals `{id}`). `parent_instance_id` is already present on every `TaskInstance` response, so a child can link back to its parent and a parent can enumerate its children. `404` if the parent does not exist (or is owned by another tenant).

**Response:** `200 OK` — array of `TaskInstance` objects.

---

### List Step Logs

```
GET /instances/{id}/logs
```

Returns the step logs for an execution, oldest first, each annotated with its `block_id`. Two sources feed this: in-process handler logs (captured by a tracing layer scoped to each step's span) and logs an external worker attached when completing/failing a task. Each entry is `{ block_id, ts, level, message }`.

**Response:** `200 OK` — array of step-log entries.

To attach worker logs, include a `logs` array in the complete/fail body:

```
POST /workers/tasks/{id}/complete   # { worker_id, claim_epoch, output, logs: [{ ts, level, message }] }
POST /workers/tasks/{id}/fail       # { worker_id, claim_epoch, message, retryable, logs: [...] }
```

### Committed Instance Events

```
GET /instances/{id}/events?after_seq=0&limit=100
```

Events are returned in ascending sequence order. The cursor is exclusive and
the page size is 1 to 1,000. Send `Accept: text/event-stream` for SSE. Each
`instance_event` carries its committed sequence as the SSE `id`. On
reconnect, the server uses the greater of `after_seq` and `Last-Event-ID`.

A cursor ahead of committed history returns HTTP 400. If its required history
has expired, HTTP 410 returns `error.code: event_cursor_expired` and
`error.details.resume_after` gives the earliest usable cursor.

In the dashboard, open an execution and select **Execution data → Events**.
The tab shows 25 committed events per page, oldest first. Expand an event
to inspect its operation ID, schema version, and payload. **Refresh events**
reloads the current page. If history has expired, **Show retained events**
starts a new page at the earliest available event.

---

### Batch Action

```
POST /instances/batch-action
```

Apply one control action to every instance matching a filter. Always tenant-scoped (a `tenant_id` in the filter is required). Capped and audited.

**Request Body:**

```json
{
  "filter": {
    "tenant_id": "acme",
    "namespace": "default",
    "states": ["failed"],
    "metadata": { "env": "prod" }
  },
  "action": "retry",
  "signal_type": null,
  "payload": {},
  "dry_run": false,
  "limit": 1000
}
```

| Field         | Description                                                                                                                                                                                                                            |
| ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `filter`      | Same shape as the list filters: `tenant_id` (required), `namespace`, `sequence_id`, `states`, and `metadata` (top-level equality map).                                                                                                 |
| `action`      | One of `retry`, `pause`, `resume`, `cancel`, `signal`. `retry` re-runs `Failed` instances; `pause`/`resume`/`cancel` enqueue the matching control signal; `signal` enqueues a custom signal named by `signal_type` carrying `payload`. |
| `signal_type` | Required when `action` is `signal` (the custom name, no `custom:` prefix).                                                                                                                                                             |
| `dry_run`     | When `true`, only count matching instances; apply nothing.                                                                                                                                                                             |
| `limit`       | Hard cap on instances acted on. Default `1000`, max `10000`.                                                                                                                                                                           |

**Response:** `200 OK`

```json
{ "matched": 42, "applied": 40, "skipped": 2, "failed": 0, "dry_run": false }
```

`skipped` counts instances the action did not apply to (e.g. `retry` of a non-`Failed` instance, or a signal to a terminal instance); `failed` counts storage errors. Every applied action writes a `batch_action` audit-log entry.

---

### Update Instance State

```
PATCH /instances/{id}/state
```

**Request Body:**

```json
{
  "state": "paused",
  "next_fire_at": "2024-01-16T09:00:00Z"
}
```

**Valid state transitions:**

| From      | To                                                                                                                                                                     |
| --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Scheduled | Running, Paused, Cancelled                                                                                                                                             |
| Running   | Scheduled, Waiting, Completed, Failed, Paused, Cancelled                                                                                                               |
| Waiting   | Running, Scheduled, Cancelled, Failed, Paused (resume re-schedules it; it re-parks on whatever it was waiting for, and answers that arrived while paused stay pending) |
| Paused    | Scheduled, Cancelled                                                                                                                                                   |
| Failed    | Scheduled (retry)                                                                                                                                                      |
| Completed | _(terminal)_                                                                                                                                                           |
| Cancelled | _(terminal)_                                                                                                                                                           |

**Response:** `200 OK`

Returns `400 Bad Request` if the transition is invalid.

---

### Update Instance Context

```
PATCH /instances/{id}/context
```

This endpoint replaces the full context. Omitted sections receive their defaults.
Use the data-patch endpoint below when changing selected values in an active execution.

**Request Body:**

```json
{
  "context": {
    "data": { "opened": true, "clicked_link": "pricing" }
  }
}
```

**Response:** `200 OK`

---

### Patch Instance Data

```
PATCH /instances/{id}/context/data
```

```json
{
  "patch": { "opened": true, "clicked_link": "pricing" },
  "remove_keys": ["obsolete_setting"]
}
```

Shallow-merges the supplied keys into `context.data`. Optional `remove_keys` removes
only the named top-level keys before merging; a key also supplied in `patch` takes
the patch value. Removing an absent key is harmless. Other omitted data keys and the
`config`, `audit`, and `runtime` sections are preserved. Nested values supplied
in the patch replace the value at that key; JSON `null` is stored as a value.
The existing data must be an object. Unknown request fields are rejected.

**Response:** `200 OK` after the context write succeeds. On SQL storage backends,
a compare-and-swap write detects concurrent updates; the API re-reads and retries
up to five times, then returns `409 Conflict`. Retry a conflicted data patch with
bounded backoff. Oversized merged context returns `413`; non-object existing data
returns `400`. The instance must belong to the caller's tenant.

This route requires an engine build that includes it. Clients must not fall back
to whole-context replacement when the route is unavailable.

---

### Send Signal

```
POST /instances/{id}/signals
```

**Request Body:**

```json
{
  "signal_type": "pause",
  "payload": {}
}
```

| Signal Type      | Effect                          |
| ---------------- | ------------------------------- |
| `pause`          | Pause execution                 |
| `resume`         | Resume from Paused              |
| `cancel`         | Cancel instance                 |
| `update_context` | Merge payload into context.data |
| `custom:*`       | Application-defined signal      |

**Response:** `201 Created`

```json
{
  "signal_id": "b5c6d7e8-..."
}
```

---

### Get Outputs

```
GET /instances/{id}/outputs
GET /instances/{id}/effects?tenant_id={tenant_id}
```

**Response:** `200 OK`

```json
[
  {
    "id": "f1e2d3c4-...",
    "instance_id": "a1b2c3d4-...",
    "block_id": "send_welcome",
    "output": { "email_id": "msg-abc123", "status": "sent" },
    "output_ref": null,
    "output_size": 52,
    "attempt": 0,
    "created_at": "2024-01-15T14:00:03Z"
  }
]
```

---

### Inspect an Execution

`GET /instances/{id}/workbench` returns the execution state, redacted context,
execution nodes, and a timeline of audit events, outputs, and step logs.

- `limit` controls the timeline page size. The default is 500 and the maximum is 2000.
- Pass `next_cursor` back as `cursor` to continue the timeline. Events sort by timestamp, event type, and ID.
- Pass `next_node` back as `nodes_after` to continue the execution nodes, which are paged independently at 500 per page.
- `outputs` summarizes the output events on that timeline page. Use [Get Outputs](#get-outputs) for payloads.

---

### Retry Failed Instance

```
POST /instances/{id}/retry
```

Instance must be in `failed` state. Resets to `scheduled` with `next_fire_at = now`.

**Response:** `200 OK`

```json
{
  "id": "a1b2c3d4-...",
  "state": "scheduled"
}
```

---

### Bulk Update State

```
PATCH /instances/bulk/state
```

**Request Body:**

```json
{
  "filter": {
    "tenant_id": "acme",
    "namespace": "default",
    "sequence_id": "550e8400-...",
    "states": ["scheduled", "running"]
  },
  "state": "cancelled"
}
```

**Response:** `200 OK`

```json
{
  "count": 47
}
```

---

### List Dead Letter Queue

```
GET /instances/dlq?tenant_id=acme&namespace=default&limit=50
```

Same parameters as List Instances. Returns only `failed` instances.

**Response:** `200 OK` — array of `TaskInstance` objects.

---

## Cron Schedules

### Create Cron Schedule

```
POST /cron
```

**Request Body:**

```json
{
  "tenant_id": "acme",
  "namespace": "default",
  "sequence_id": "550e8400-...",
  "cron_expr": "0 9 * * MON-FRI *",
  "timezone": "America/New_York",
  "metadata": { "type": "daily-report" },
  "enabled": true
}
```

| Field            | Type    | Default      | Description                                                                                                          |
| ---------------- | ------- | ------------ | -------------------------------------------------------------------------------------------------------------------- |
| `tenant_id`      | string  | **required** | Tenant identifier                                                                                                    |
| `namespace`      | string  | **required** | Namespace                                                                                                            |
| `sequence_id`    | UUID    | **required** | Sequence to instantiate                                                                                              |
| `cron_expr`      | string  | **required** | 7-field cron expression                                                                                              |
| `timezone`       | string  | `"UTC"`      | IANA timezone for schedule                                                                                           |
| `metadata`       | object  | `{}`         | Passed to created instances                                                                                          |
| `enabled`        | boolean | `true`       | Whether schedule is active                                                                                           |
| `overlap_policy` | string  | `"allow"`    | What to do when a fire is due while a previous run is still active: `allow`, `skip`, `buffer_one`, `cancel_previous` |

**Overlap policies** — when a fire is due and a previous run from this
schedule is still active (scheduled/running/waiting/paused):

- `allow` (default) — fire regardless.
- `skip` — skip the occurrence; increments `skipped_fires`, stamps
  `last_skipped_at`, and bumps the `orch8_cron_skipped_total` metric.
- `buffer_one` — defer until the previous run finishes, then fire once
  (multiple missed occurrences collapse into a single buffered fire).
- `cancel_previous` — cancel still-active runs, then fire.

Previous runs are attributed via `metadata.cron_schedule_id`, which the
engine stamps on every cron-created instance.

**Cron expression format (7 fields):**

```
second  minute  hour  day  month  day_of_week  year
  0       9      *     *     *      MON-FRI      *
```

Standard 5-field Unix cron (`m h dom mon dow`) is also accepted and
normalized (seconds `0`, year `*`).

**DST behavior (explicit, unit-tested):**

- **Nonexistent local time** (spring forward — e.g. a 02:30 schedule in
  `America/New_York` on the day clocks jump 02:00 → 03:00): the occurrence
  fires at the **first valid instant after the gap** (03:00 local). It is
  never silently skipped.
- **Ambiguous local time** (fall back — a 01:30 schedule on the day clocks
  rewind 02:00 → 01:00): the occurrence fires **once**, at the first
  (pre-transition) occurrence. Never twice.

**Response:** `201 Created`

```json
{
  "id": "c1d2e3f4-...",
  "next_fire_at": "2024-01-16T14:00:00Z"
}
```

---

### Get Cron Schedule

```
GET /cron/{id}
```

**Response:** `200 OK` — full `CronSchedule` object.

---

### List Cron Schedules

```
GET /cron?tenant_id=acme
```

**Response:** `200 OK` — array of `CronSchedule` objects.

---

### Update Cron Schedule

```
PUT /cron/{id}
```

**Request Body (all fields optional):**

```json
{
  "cron_expr": "0 10 * * * *",
  "timezone": "Europe/London",
  "enabled": false,
  "metadata": { "type": "weekly-digest" },
  "overlap_policy": "skip"
}
```

**Response:** `200 OK` — updated `CronSchedule`.

---

### Preview Next Fires

```
GET /cron/{id}/next-fires?n=5
```

Returns the schedule's upcoming fire instants (UTC, DST-correct) without waiting for them. `n` defaults to 5, max 50.

**Response:** `200 OK`

---

### Delete Cron Schedule

```
DELETE /cron/{id}
```

**Response:** `204 No Content`

---

## External Workers

### Poll for Tasks

```
POST /workers/tasks/poll
```

**Request Body:**

```json
{
  "handler_name": "email_send",
  "worker_id": "node-worker-42",
  "limit": 10
}
```

| Field          | Type    | Default      | Description                                                                                                                                                                                   |
| -------------- | ------- | ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `handler_name` | string  | **required** | Handler to claim tasks for                                                                                                                                                                    |
| `worker_id`    | string  | **required** | Unique worker identifier                                                                                                                                                                      |
| `limit`        | integer | `1`          | Max tasks to claim                                                                                                                                                                            |
| `version`      | string  | null         | Worker build/deploy version, recorded on the worker registry and checked against [version pins](#worker-version-pins)                                                                         |
| `capabilities` | object  | null         | `RuntimeCapabilities` advertisement (`runtime_id` must equal `worker_id`, lifetime ≤ 5 min). Required to claim placed steps (`$runtime`); see [Distributed runtimes](DISTRIBUTED_RUNTIMES.md) |

**Response:** `200 OK`

```json
{
  "tasks": [
    {
      "id": "d4e5f6a7-...",
      "instance_id": "a1b2c3d4-...",
      "block_id": "send_welcome",
      "handler_name": "email_send",
      "params": { "template": "welcome", "to": "john@acme.com" },
      "context": { "data": { "name": "John" }, "config": {} },
      "attempt": 0,
      "timeout_ms": 30000,
      "state": "claimed",
      "worker_id": "node-worker-42",
      "claimed_at": "2024-01-15T14:00:00Z",
      "heartbeat_at": "2024-01-15T14:00:00Z",
      "claim_epoch": 1,
      "completed_at": null,
      "output": null,
      "error_message": null,
      "error_retryable": null,
      "created_at": "2024-01-15T13:59:58Z",
      "effect_id": "0190f5a0-...",
      "continuity_epoch": 0,
      "lease_secs": 60
    }
  ],
  "lease_secs": 60,
  "heartbeat_interval_secs": 15,
  "poll_after_ms": 1000
}
```

Returns an empty `tasks` array if no tasks are available. Clients should use
the advertised heartbeat and poll intervals instead of hard-coded timing.

**Mechanics:**

- Uses `FOR UPDATE SKIP LOCKED` — concurrent workers never get the same task.
- Sets `state = claimed`, `worker_id`, `claimed_at`, and `heartbeat_at`.

**Distributed-execution fields** (all optional; older workers ignore them):

| Field                                 | Description                                                                                                                                                                                |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `effect_id`                           | Deterministic id of this attempt's effect receipt, fixed at dispatch. Pass it to handlers / downstream APIs as an idempotency key. The server settles the receipt by this stored id.       |
| `continuity_epoch`                    | Owner epoch of the instance when the task was dispatched. Lease mutations are fenced on it (409 after a handoff).                                                                          |
| `lease_secs`                          | Lease for this claim: browser 30, mobile 120, otherwise the server default. Heartbeat well within it (e.g. every `lease_secs / 3`). The top-level `lease_secs` is only the server default. |
| `target_runtime_id` / `runtime_kinds` | Echo of the step's `$runtime` placement, for debugging.                                                                                                                                    |
| `claimed_runtime_kind`                | Kind from the claimant's capability advertisement.                                                                                                                                         |

A browser claimant receives a filtered `context` (no `config`, no audit
trail, no credential-bearing entries, redaction policy applied) and is never
handed a task whose params referenced `credentials://` material.

---

### Complete Task

```
POST /workers/tasks/{task_id}/complete
```

**Request Body:**

```json
{
  "worker_id": "node-worker-42",
  "claim_epoch": 1,
  "output": {
    "email_id": "msg-abc123",
    "delivered": true
  }
}
```

| Field         | Type    | Description                                         |
| ------------- | ------- | --------------------------------------------------- |
| `worker_id`   | string  | Must match the worker that claimed the task         |
| `claim_epoch` | integer | Must match the claim generation returned by polling |
| `output`      | JSON    | Result JSON (saved as BlockOutput)                  |

**Response:** `200 OK`. A retry by the same lease holder of an already
completed task is idempotent (`200`). `409` when the lease or the continuity
owner epoch changed. A browser runtime's output larger than
`ORCH8_BROWSER_OUTPUT_MAX_BYTES` (default 1 MiB) is refused with `413` (the
lease stays claimed; fail the task). The runtime kind/id that produced a
remote output is recorded as provenance (audit event
`worker_output_provenance`, plus a `remote_step_output` continuity provenance
entry when the instance is enrolled).

Before accepting the first report, the server checks the resulting serialized
context against `engine.max_context_bytes`. Ordinary object output merges into
`context.data`; a delegation result is wrapped under
`context.data.delegations.<id>`, including scalar, array and null output. Replacing
an existing delegation entry measures its replacement, rather than retaining both
values. Oversized context returns HTTP `413` (gRPC `InvalidArgument`), leaving the
claim held without settling its effect, so the worker can report a bounded result
with the same valid claim. Do not repeat the provider operation solely because
reporting its result was rejected.

Once a result is accepted, a changed retry body cannot replace it. A later context
change may defer native application; recovery retains and uses the accepted body.

**Side effects:**

1. Worker completion, its original accepted output and admitted effect settlement
   commit together.
2. Recovery atomically writes the block output, merged context, native transition
   and application receipt when the original execution is still valid and the
   context fits. Hosted parents become scheduled unless paused; a delegation
   proxy becomes terminal rather than running its sequence. A paused proxy waits
   for application to resume.

---

### Fail Task

```
POST /workers/tasks/{task_id}/fail
```

**Request Body:**

```json
{
  "worker_id": "node-worker-42",
  "claim_epoch": 1,
  "message": "SMTP connection refused",
  "retryable": true
}
```

| Field         | Type    | Default      | Description                                         |
| ------------- | ------- | ------------ | --------------------------------------------------- |
| `worker_id`   | string  | **required** | Must match claimer                                  |
| `claim_epoch` | integer | **required** | Must match the claim generation returned by polling |
| `message`     | string  | **required** | Error description                                   |
| `retryable`   | boolean | `false`      | Whether the error is transient                      |

**Response:** `200 OK`. Re-sending a failure for a task this lease already
failed is idempotent (`200`); once a retry replaced the task the old id is
`404`; a changed lease/owner epoch is `409`.

**Retryable failure:**

- Worker task deleted (allows re-dispatch on next tick)
- Instance reset to `Scheduled`

**Permanent failure:**

- If instance has composite blocks: execution node marked `Failed`, instance re-scheduled for evaluator (try-catch can recover)
- If instance is step-only: instance marked `Failed` (enters DLQ)

---

### Heartbeat Task

```
POST /workers/tasks/{task_id}/heartbeat
```

**Request Body:**

```json
{
  "worker_id": "node-worker-42",
  "claim_epoch": 1
}
```

**Response:** `200 OK`

Send heartbeats well within the task's `lease_secs` (browser 30, mobile 120,
otherwise the server default). When a lease expires the reaper:

- **requeues** a pure task (no unresolved effect receipt), or
- for a side-effecting task (receipt `dispatched`), moves the receipt to
  `unknown` and applies the step's retry policy as a retryable failure (a new
  attempt with a new `effect_id`, else the node/instance fails). It never
  silently hands the same effect to a second node.

Tasks whose `timeout_ms` elapses always advance the instance (retry or fail);
a task that was never claimed abandons its receipt.

All complete, fail, heartbeat, and checkpoint requests must echo the
`claim_epoch` returned by polling. A stale generation receives `409 Conflict`,
even if a replacement process uses the same `worker_id`. Inspect durable lease
history with `GET /workers/tasks/{task_id}/attempts?limit=100`.

An activity may make the heartbeat durable and resumable by also sending
`checkpoint_seq` plus a JSON `checkpoint` (maximum 256 KiB). The response
returns the incremented sequence. A reclaimed worker receives the latest value
as `resume_checkpoint` on the polled task; stale writers receive `409`.

---

### Release Task

```
POST /workers/tasks/{task_id}/release
```

```json
{ "worker_id": "tab-7f3c", "claim_epoch": 1, "started": false }
```

Voluntary give-back (tab closing, app backgrounding); works from
`fetch(url, {keepalive: true})` during `pagehide`. `started: false` returns
the task to `pending` immediately with its effect receipt untouched.
`started: true` is treated like a lease expiry after start (receipt `unknown`
for a side-effecting step, then the retry policy). **Response:** `204`; `409`
for a stale claim or changed owner epoch; `404` only if the task no longer
exists.

---

### Browser Sessions

```
POST /runtimes/browser-sessions
```

Operator/Admin only — called by the customer's app backend, never by the
browser.

```json
{
  "runtime_id": "optional-uuid",
  "handlers": ["read_dom"],
  "ttl_secs": 900,
  "queues": []
}
```

Returns `201 {token, runtime_id, expires_at, handlers}`. `ttl_secs` defaults
to 900 (max 3600). The `bst_…` token is sent as `x-api-key` (or
`Authorization: Bearer`) and may only call poll / poll-queue / complete /
fail / heartbeat / release; polls must use `worker_id = runtime_id`, kind
`browser`, and an allowlisted handler/queue (`403` otherwise). See
[Distributed runtimes](DISTRIBUTED_RUNTIMES.md).

### Device Sessions

```
POST /runtimes/device-sessions
```

Operator/Admin only — called by the customer's app backend, never by the
phone. The phone must not ship an operator (or any stored) API key.

```json
{
  "device_id": "iphone-7F3A",
  "runtime_id": "uuid",
  "handlers": ["scan_document"],
  "queues": ["phone-scans"],
  "ttl_secs": 3600
}
```

Returns `201 {token, device_id, runtime_id, expires_at, handlers, queues}`
(`queues` is omitted when empty).
`runtime_id` is the phone's persisted runtime id (`MobileEngine.nodeRuntimeId()`);
`queues` is optional, with at most 16 nonblank names of at most 256 bytes each.
Normal polling claims only the default queue. For named work use
`POST /workers/tasks/poll/queue` with an explicitly granted `queue_name`.
`handlers` may be empty (a delegation-only node); `ttl_secs` defaults to 3600
(max 86400). `400` for an empty `device_id`, a blank handler/queue, an oversized queue allowlist, or a ttl out of
range; `409` when the device is registered to another tenant. The `dst_…`
token (`x-api-key` or `Authorization: Bearer`) reaches only the device's own
`/mobile/devices/register`, `/mobile/devices/{device_id}/runtime` and
`/mobile/sync`, the lease protocol (poll / complete / fail / heartbeat /
release as its runtime, allowlisted handlers), `POST /continuity/executions`
(runtime-hosted, own runtime), `POST /continuity/grants` (accept, own
executions), `POST /continuity/delegations/claim` (own runtime as source),
`GET /continuity/delegations/{id}` (source or destination), and
`GET /runtimes`; everything else is `403`, expired or forged tokens `401`.
For a device session `GET /runtimes` lists only the runtimes it could
delegate to now (not itself, not draining or expired, at least `registered`
trust, advertising `orch8.delegation`) with only `runtime_id`, `kind`,
`handlers`, `observed_at` and `expires_at` (`trust` reported as
`registered`); other callers get the full records.
`POST /continuity/delegations/claim` also accepts
`"step": {"handler", "block_id"}` to have the control plane publish an
isolated delegated step's one-step sequence. See
[Distributed runtimes](DISTRIBUTED_RUNTIMES.md#phone-runtimes-device-sessions).

`device_node` (like `browser_worker`) is a session-only capability: `POST
/api-keys` refuses it (`400`). Stored keys with Operator capability (and the
root key) calling `/mobile/*` get the response header
`x-orch8-principal-scope: operator|root`, which the mobile SDK reports as a
warning.

---

## Metrics

### Prometheus Metrics

```
GET /metrics
```

**Response:** `200 OK` — Prometheus text format (v0.0.4)

When `ORCH8_API_KEY` is set, the scraper must send it as `x-api-key` (and an `x-tenant-id` when `ORCH8_REQUIRE_TENANT_HEADER` is set) — the metrics endpoint is behind the same auth as the rest of the management surface.

**Counters:**

| Metric                                       | Description                                                                                   |
| -------------------------------------------- | --------------------------------------------------------------------------------------------- |
| `orch8_instances_claimed_total`              | Instances claimed by scheduler                                                                |
| `orch8_instances_completed_total`            | Instances completed successfully                                                              |
| `orch8_instances_failed_total`               | Instances failed (entered DLQ)                                                                |
| `orch8_steps_executed_total`                 | Steps executed                                                                                |
| `orch8_steps_failed_total`                   | Steps that failed                                                                             |
| `orch8_steps_retried_total`                  | Retry attempts                                                                                |
| `orch8_signals_delivered_total`              | Signals processed                                                                             |
| `orch8_rate_limits_exceeded_total`           | Rate limit deferrals                                                                          |
| `orch8_recovery_stale_instances_total`       | Stale instances recovered at startup                                                          |
| `orch8_webhooks_sent_total`                  | Webhooks delivered                                                                            |
| `orch8_webhooks_failed_total`                | Webhook delivery failures                                                                     |
| `orch8_webhooks_parked_total`                | Webhooks parked in the outbox after exhausting retries                                        |
| `orch8_cron_triggered_total`                 | Cron instances created                                                                        |
| `orch8_cron_skipped_total`                   | Cron fires skipped by the `skip` overlap policy                                               |
| `orch8_sla_breached_total`                   | SLA breach events (`type` label: runtime vs step runtime)                                     |
| `orch8_background_loop_restarts_total{loop}` | Supervised background loop restarted after it panicked or exited while the engine was running |

**Histograms:**

| Metric                              | Description                    |
| ----------------------------------- | ------------------------------ |
| `orch8_tick_duration_seconds`       | Scheduler tick latency         |
| `orch8_step_duration_seconds`       | Individual step execution time |
| `orch8_instance_processing_seconds` | Total instance processing time |

**Gauges:**

| Metric                                                   | Description                                                                                                                                                                                                  |
| -------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `orch8_queue_depth`                                      | Instances claimed in current tick                                                                                                                                                                            |
| `orch8_queue_depth{capability,region,priority_lane}`     | Pending worker backlog for autoscaling ([Placement](PLACEMENT.md))                                                                                                                                           |
| `orch8_placement_unsatisfied{capability,region}`         | Pending placed tasks no live runtime satisfies                                                                                                                                                               |
| `orch8_active_tasks`                                     | Currently in-flight step executions                                                                                                                                                                          |
| `orch8_background_loop_last_run_timestamp_seconds{loop}` | Unix time of the last completed pass of a background loop (`tick`, `cron`, `node_heartbeat`, `node_reaper`, `worker_reaper`, `instance_reaper`, `gc`, `backlog_metrics`); alert on `time() - x > N × period` |

---

## Block Definition Reference

All blocks are defined in the `blocks` array of a sequence. Blocks can nest arbitrarily.

### Step

```json
{
  "type": "step",
  "id": "unique_block_id",
  "handler": "handler_name",
  "params": {},
  "delay": {
    "duration": 3600000,
    "business_days_only": false,
    "jitter": 300000
  },
  "retry": {
    "max_attempts": 3,
    "initial_backoff": 1000,
    "max_backoff": 60000,
    "backoff_multiplier": 2.0
  },
  "timeout": 30000,
  "rate_limit_key": "resource:identifier"
}
```

**Built-in handlers:**

| Handler          | Params                                                                                                                                                                                                    | Output                                                                                                                                               |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `noop`           | _(none)_                                                                                                                                                                                                  | `{}`                                                                                                                                                 |
| `log`            | `message` (string), `level` ("debug"/"info"/"warn")                                                                                                                                                       | `{ "message": "..." }`                                                                                                                               |
| `sleep`          | `duration_ms` (integer, default 100; over 60000 the instance is parked durably for that long, like the step `delay` field, instead of sleeping in-process; the sequence lint still warns, prefer `delay`) | `{ "slept_ms": N }`                                                                                                                                  |
| `fail`           | `message` (string)                                                                                                                                                                                        | _(step fails with the given message)_                                                                                                                |
| `http_request`   | `url`, `method` ("GET"/"POST"/"PUT"/"DELETE"), `body`, `timeout_ms` (default 10000)                                                                                                                       | `{ "status": 200, "body": "..." }`                                                                                                                   |
| `llm_call`       | `provider`, `model`, `messages`, `temperature`, `max_tokens`                                                                                                                                              | `{ "content": "...", "usage": {...} }`                                                                                                               |
| `tool_call`      | `tool_name`, `arguments`                                                                                                                                                                                  | _(tool-specific output)_                                                                                                                             |
| `mcp_call`       | `url`, `action` ("call"/"list"), `tool_name`, `arguments`, `headers`, `timeout_ms`                                                                                                                        | _(MCP tool result, or tool list for `"list"`)_                                                                                                       |
| `agent`          | `goal` or `messages`, `system`, `tools`, `tool_dispatch`, `max_iterations` (default 6), `auto_memory`, plus `llm_call` config passthrough                                                                 | `{ "final": "...", "iterations": N, "stop_reason": "completed"\|"max_iterations", "tool_calls_made": M, "messages": [...] }`                         |
| `embed`          | `input`, plus embedding config (`model`, `api_key`/`api_key_env`, `base_url`, `timeout_ms`)                                                                                                               | `{ "embedding"\|"embeddings", "model", "dimensions" }`                                                                                               |
| `memory_store`   | `text`, optional `embedding`, `model` (labels a precomputed vector), `key`, `metadata`, `scope` (`instance` default or `tenant`), `namespace`, `retention_secs`, `residency`                              | `{ "key": "...", "dimensions": N, "scope": "...", "namespace": "...", "residency": "...", "retention_secs": N, "policy_version": N }`                |
| `memory_search`  | `query` or `query_embedding`, optional `model` (filters known mismatches), integer `top_k` (1–100, default 5), `scope`, `namespace`, `residency`                                                          | `{ "results": [{ key, text, embedding_model, score, metadata, provenance }], "count": N, "scope": "...", "namespace": "...", "expired_deleted": N }` |
| `memory_delete`  | `key`, optional `scope`, `namespace`, `residency`                                                                                                                                                         | `{ "key": "...", "deleted": true, "scope": "...", "namespace": "...", "policy_version": N }`                                                         |
| `blob_put`       | `text` or `data` (base64), `content_type`, `max_size_bytes` (default 25 MiB)                                                                                                                              | _(an `ArtifactRef` to pass between steps)_                                                                                                           |
| `blob_get`       | `ref` (ArtifactRef), `encoding`                                                                                                                                                                           | _(the stored content)_                                                                                                                               |
| `human_review`   | `prompt`, `timeout_ms`, `escalation_handler`                                                                                                                                                              | `{ "approved": bool, "reviewer": "...", "comments": "..." }`                                                                                         |
| `self_modify`    | `blocks` (array of block definitions to inject)                                                                                                                                                           | `{ "injected": N }`                                                                                                                                  |
| `emit_event`     | See [Workflow coordination handlers](#workflow-coordination-handlers)                                                                                                                                     | `{ instance_id, sequence_name, deduped }`                                                                                                            |
| `send_signal`    | See [Workflow coordination handlers](#workflow-coordination-handlers)                                                                                                                                     | `{ signal_id }`                                                                                                                                      |
| `query_instance` | See [Workflow coordination handlers](#workflow-coordination-handlers)                                                                                                                                     | `{ found, state?, context?, created_at?, updated_at? }`                                                                                              |
| `set_state`      | `key` (string), `value` (any)                                                                                                                                                                             | `{}`                                                                                                                                                 |
| `get_state`      | `key` (string)                                                                                                                                                                                            | `{ "value": ... }`                                                                                                                                   |
| `delete_state`   | `key` (string)                                                                                                                                                                                            | `{}`                                                                                                                                                 |
| `merge_state`    | `data` (object)                                                                                                                                                                                           | `{}`                                                                                                                                                 |
| `transform`      | `expression` (string), `target` (string)                                                                                                                                                                  | `{ "result": ... }`                                                                                                                                  |
| `assert`         | `condition` (string), `message` (string)                                                                                                                                                                  | `{}`                                                                                                                                                 |

Any handler name not registered as built-in is automatically dispatched to the external worker queue.

Tenant-scoped memory fails closed unless trusted host code has installed a
namespace policy. See [Governed durable memory](GOVERNED_MEMORY.md) for the
authorization, retention, residency, deletion, provenance, and compatibility
rules.

Embedding requests accept at most 2,048 input strings and 10 MiB of input text
in total; a single input string cannot exceed 10 MiB. These limits apply to
`embed` batches and to provider-generated embeddings in memory handlers.
An explicitly supplied `base_url` must be an HTTP(S) URL without credentials,
query, or fragment; malformed values are rejected rather than falling back to
the default provider. `timeout_ms` must be an integer from 1 to 300,000.

---

### Workflow coordination handlers

Three built-in handlers let one workflow coordinate with another **within the same tenant**. Cross-tenant targets always fail with `Permanent` — the engine reads the caller's `tenant_id` from its running instance and rejects mismatches.

> **Template resolution:** step handler `params` are resolved through the template engine before dispatch. Both the in-process scheduler and the external-worker path receive already-resolved params, so `{{ context.data.target_id }}`, `{{ outputs.prev_step.id }}`, and `{{ foo | fallback }}` all work inside any handler's `params` block — including the coordination handlers below.

#### `emit_event`

Fires an event trigger → spawns a new child workflow instance.

**Params:**

| Field          | Type   | Required | Notes                                                                                                                                                                                                                                                        |
| -------------- | ------ | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `trigger_slug` | string | yes      | Slug of an enabled event trigger in the caller's tenant                                                                                                                                                                                                      |
| `data`         | object | no       | Event payload; becomes the child's `context.data` (default `{}`)                                                                                                                                                                                             |
| `meta`         | object | no       | Extra metadata merged into the child's metadata. `source` and `parent_instance_id` are always set by the engine and cannot be spoofed                                                                                                                        |
| `dedupe_key`   | string | no       | Non-empty string. When present, dedupe is recorded atomically — subsequent calls with the same `(scope, key)` pair return the existing child and set `deduped: true`. Empty string is rejected                                                               |
| `dedupe_scope` | string | no       | `"parent"` (default) scopes dedupe to `(parent_instance_id, dedupe_key)`. `"tenant"` scopes it to `(tenant_id, dedupe_key)` so different parents in the same tenant cannot both spawn a child for the same key. Only meaningful when `dedupe_key` is present |

**Returns:** `{ "instance_id": "<uuid>", "sequence_name": "<name>", "deduped": <bool> }`

**Errors:**

| Condition                                                | Variant     |
| -------------------------------------------------------- | ----------- |
| Missing `trigger_slug`; `dedupe_key` empty or non-string | `Permanent` |
| Invalid `dedupe_scope` (not `"parent"` or `"tenant"`)    | `Permanent` |
| Trigger not found, disabled, or in another tenant        | `Permanent` |
| Caller instance not found                                | `Permanent` |
| Storage connection / pool / query failure                | `Retryable` |
| Other storage failure                                    | `Permanent` |

**Dedupe semantics:**

- `dedupe_scope: "parent"` (default) — key is `(parent_instance_id, dedupe_key)`. Different parent instances can reuse the same key without colliding. Use this for the common fan-out case (e.g. one parent fires-once per external event).
- `dedupe_scope: "tenant"` — key is `(tenant_id, dedupe_key)`. All parents within the tenant share the namespace, so the child workflow fires at most once per key across the whole tenant. Use this when the dedupe identity is global (e.g. a webhook delivery id you refuse to process twice across the system).

Dedupe rows are swept by the TTL sweeper (default 30 days).

**Example:**

```json
{
  "type": "step",
  "id": "fan_out_order",
  "handler": "emit_event",
  "params": {
    "trigger_slug": "on-order-created",
    "data": { "order_id": "ord_123", "total_cents": 4200 },
    "dedupe_key": "ord_123"
  }
}
```

#### `send_signal`

Enqueues a signal on an existing instance. Target must be non-terminal.

**Params:**

| Field         | Type             | Required | Notes                                                     |
| ------------- | ---------------- | -------- | --------------------------------------------------------- |
| `instance_id` | string (UUID)    | yes      | Target instance                                           |
| `signal_type` | string \| object | yes      | See variants below                                        |
| `payload`     | any              | no       | Arbitrary JSON delivered with the signal (default `null`) |

`signal_type` accepts all `SignalType` variants in snake_case:

- `"pause"`, `"resume"`, `"cancel"`, `"update_context"`
- custom signals use the tagged form: `{ "custom": "my_signal_name" }`

**Returns:** `{ "signal_id": "<uuid>" }`

**Errors:**

| Condition                                                            | Variant     |
| -------------------------------------------------------------------- | ----------- |
| Missing / invalid `instance_id`; missing / invalid `signal_type`     | `Permanent` |
| Target not found; target in another tenant; target in terminal state | `Permanent` |
| Enqueue conflict (UUID collision; indicates a bug)                   | `Permanent` |
| Storage connection / pool / query failure                            | `Retryable` |

**Example:**

```json
{
  "type": "step",
  "id": "cancel_child",
  "handler": "send_signal",
  "params": {
    "instance_id": "0194d2e6-7f44-7e2a-9c3e-1a2b3c4d5e6f",
    "signal_type": "cancel"
  }
}
```

Custom signal:

```json
{
  "type": "step",
  "id": "notify_child",
  "handler": "send_signal",
  "params": {
    "instance_id": "0194d2e6-7f44-7e2a-9c3e-1a2b3c4d5e6f",
    "signal_type": { "custom": "approval_granted" },
    "payload": { "reviewer": "alice" }
  }
}
```

#### `query_instance`

Reads another instance's context and state.

**Params:**

| Field         | Type          | Required |
| ------------- | ------------- | -------- |
| `instance_id` | string (UUID) | yes      |

**Returns (found):** `{ "found": true, "state": "<state>", "context": { ... }, "created_at": "<ts>", "updated_at": "<ts>" }`

**Returns (missing):** `{ "found": false }` — note this is NOT an error.

**Errors:**

| Condition                                 | Variant                                                                                                                                                                       |
| ----------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Missing / invalid `instance_id`           | `Permanent`                                                                                                                                                                   |
| Caller instance not found                 | `Permanent`                                                                                                                                                                   |
| Target in another tenant                  | `Permanent` (intentional — `query_instance` errors rather than masking cross-tenant as `{ found: false }`, so a missing target and a cross-tenant target are distinguishable) |
| Storage connection / pool / query failure | `Retryable`                                                                                                                                                                   |

**Example:**

```json
{
  "type": "step",
  "id": "read_child",
  "handler": "query_instance",
  "params": {
    "instance_id": "0194d2e6-7f44-7e2a-9c3e-1a2b3c4d5e6f"
  }
}
```

---

### Parallel

```json
{
  "type": "parallel",
  "id": "notify_all",
  "branches": [
    [{ "type": "step", "id": "email", "handler": "email_send", "params": {} }],
    [{ "type": "step", "id": "sms", "handler": "sms_send", "params": {} }],
    [{ "type": "step", "id": "push", "handler": "push_send", "params": {} }]
  ]
}
```

Branches progress independently; the block completes when all branches finish and fails if any branch fails. External-worker steps can be in flight on their queues simultaneously; in-process steps (built-in handlers) are dispatched one at a time per instance and interleave. See [SEQUENCES.md — Parallel](SEQUENCES.md#parallel).

---

### Race

```json
{
  "type": "race",
  "id": "fastest_provider",
  "branches": [
    [
      {
        "type": "step",
        "id": "provider_a",
        "handler": "send_via_a",
        "params": {}
      }
    ],
    [
      {
        "type": "step",
        "id": "provider_b",
        "handler": "send_via_b",
        "params": {}
      }
    ]
  ],
  "semantics": "first_to_succeed"
}
```

The first branch to complete **successfully** wins and the losing branches are cancelled. A failing branch does not decide the race; the block fails only if every branch fails. (The `semantics` field is accepted by the schema but not currently consulted — behavior is always first-success-wins.)

---

### Router

```json
{
  "type": "router",
  "id": "segment_users",
  "routes": [
    {
      "condition": "plan == enterprise",
      "blocks": [
        {
          "type": "step",
          "id": "vip_flow",
          "handler": "vip_onboard",
          "params": {}
        }
      ]
    },
    {
      "condition": "plan == pro",
      "blocks": [
        {
          "type": "step",
          "id": "pro_flow",
          "handler": "pro_onboard",
          "params": {}
        }
      ]
    }
  ],
  "default": [
    {
      "type": "step",
      "id": "free_flow",
      "handler": "free_onboard",
      "params": {}
    }
  ]
}
```

Evaluates conditions in order against `context.data`. First match wins. Falls through to `default` if none match.

**Condition syntax:** `path == value` (equality) or `path` (truthy check). Dot notation for nested paths (e.g., `user.plan == enterprise`).

---

### TryCatch

```json
{
  "type": "try_catch",
  "id": "safe_send",
  "try_block": [
    { "type": "step", "id": "primary", "handler": "smtp_send", "params": {} }
  ],
  "catch_block": [
    { "type": "step", "id": "fallback", "handler": "ses_send", "params": {} }
  ],
  "finally_block": [
    {
      "type": "step",
      "id": "log_result",
      "handler": "log",
      "params": { "message": "send attempted" }
    }
  ]
}
```

- **try_block:** Executes first. If all steps succeed, catch is skipped.
- **catch_block:** Executes only if try failed. If catch succeeds, the overall block succeeds.
- **finally_block:** Always executes, regardless of try/catch outcome. Optional.

---

### Loop

```json
{
  "type": "loop",
  "id": "poll_status",
  "condition": "status.pending",
  "body": [
    {
      "type": "step",
      "id": "check",
      "handler": "http_request",
      "params": { "url": "https://api.example.com/status" }
    }
  ],
  "max_iterations": 50
}
```

Repeats body while `condition` evaluates to truthy in `context.data`. Safety cap via `max_iterations` (default 1000). Optional `retain_iterations: N` bounds storage on long-running loops — only the N most recent body-step output rows per block are kept; older rows are compacted at each iteration boundary (unset = keep everything).

---

### ForEach

```json
{
  "type": "for_each",
  "id": "process_batch",
  "collection": "items",
  "item_var": "item",
  "body": [
    { "type": "step", "id": "process", "handler": "process_item", "params": {} }
  ],
  "max_iterations": 500
}
```

Iterates over `context.data[collection]` (must be an array). Each iteration has `item_var` available in context. Empty or missing collection completes immediately. Supports the same optional `retain_iterations: N` output-compaction bound as `Loop`.

---

### ABSplit

```json
{
  "type": "ab_split",
  "id": "experiment_onboarding",
  "variants": [
    {
      "name": "control",
      "weight": 70,
      "blocks": [
        {
          "type": "step",
          "id": "standard_flow",
          "handler": "standard_onboard",
          "params": {}
        }
      ]
    },
    {
      "name": "variant_a",
      "weight": 30,
      "blocks": [
        {
          "type": "step",
          "id": "new_flow",
          "handler": "new_onboard",
          "params": {}
        }
      ]
    }
  ]
}
```

Routes traffic to one of several variants by weight. Useful for A/B testing different workflow branches. The selected variant is recorded in the instance context for analytics.

---

### CancellationScope

```json
{
  "type": "cancellation_scope",
  "id": "critical_section",
  "blocks": [
    {
      "type": "step",
      "id": "charge",
      "handler": "payment_charge",
      "params": {}
    },
    { "type": "step", "id": "confirm", "handler": "send_receipt", "params": {} }
  ]
}
```

An external cancel signal stops unprotected workflow work and lets children in an already-entered cancellation scope finish, including children waiting for input. The engine records the cancellation before acknowledging it and resumes the drain after a restart. Once the protected work settles, the instance becomes `cancelled`. Handlers that perform external side effects still need their own idempotency and transaction guarantees.

---

## Mobile Sync

Mobile sync endpoints require `ORCH8_MOBILE_SYNC_ENABLED=true`. All endpoints are tenant-scoped when `X-Tenant-Id` is provided: device ownership is enforced, so syncing against, re-registering, or queueing commands for a device that belongs to another tenant is rejected.

### Sync

**`POST /mobile/sync`** — Bidirectional sync endpoint. Devices push status updates, approval requests, and step delegations; server responds with pending commands.

**Request body:**

| Field               | Type   | Description                                                                                                                                                                                                                                                                                                                                        |
| ------------------- | ------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `device_id`         | string | Device identifier (required)                                                                                                                                                                                                                                                                                                                       |
| `status_updates`    | array  | Instance status updates from device                                                                                                                                                                                                                                                                                                                |
| `approval_requests` | array  | Human-in-the-loop approval requests                                                                                                                                                                                                                                                                                                                |
| `step_delegations`  | array  | Step delegation requests: the server resolves `credentials://` references in `params` and returns them in a `step_result` command. **Off by default** — enable with `ORCH8_MOBILE_SYNC_RESOLVE_CREDENTIALS=true` (any `device` key could then read tenant secrets); otherwise each gets a failed `step_result`. Always refused for device sessions |
| `command_acks`      | array  | Command IDs the device has processed                                                                                                                                                                                                                                                                                                               |

**Response:** `{ "commands": [...], "sync_interval_secs": 30 }`

### Register Device

**`POST /mobile/devices/register`** — Register a mobile device for push notifications.

**`POST /mobile/devices/{device_id}/runtime`** — Advertise the registered
device as a live `mobile` runtime in the capability-placement mesh. The body is
`{ "capabilities": RuntimeCapabilities }`; normal five-minute liveness,
trust, battery, signing-key, and bounded-fact validation applies. The server
adds a non-secret `device:{device_id}` hardware fact and enforces device tenant
ownership, allowing placement policy to target the exact device without
sharing mutable workflow state.

### List Devices

**`GET /mobile/devices`** — List registered mobile devices.

### List Approvals

**`GET /mobile/approvals`** — List pending human-in-the-loop approval requests.

### Resolve Approval

**`POST /mobile/approvals/{id}/resolve`** — Resolve a pending approval request.

### List Status

**`GET /mobile/status`** — List mobile instance status reports.

### Create Command

**`POST /mobile/commands`** — Queue a command for a mobile device.

---

## Webhook Outbox

An outbound webhook that exhausts all its retries is parked in the outbox instead of being dropped, so a delivery is never silently lost. (Each parking increments the `orch8_webhooks_parked_total` metric.)

```
GET    /webhooks/outbox?limit=100        # list parked deliveries (newest first)
POST   /webhooks/outbox/{id}/redeliver   # fresh send-with-retry; removes the row on success
DELETE /webhooks/outbox/{id}             # discard a parked delivery
```

`redeliver` returns `200 { "redelivered": true }` and deletes the row when the delivery succeeds, or **502** (row kept) when it fails again. Each entry carries `url`, `event_type`, `instance_id`, the original `payload` (replayed verbatim), `attempts`, `last_error`, and `created_at`.

---

## Queue Dispatch Mode (poll / push)

By default workers poll queues. A queue can instead be configured for **push**: when a task is enqueued to it, the engine POSTs a signed **wake-up hint** to a target URL. The hint is id-only — `{"task_id": "…", "runtime_id": "…" | null, "reason": "task_available"}` — and never carries params or context; the receiver polls the default queue (`POST /workers/tasks/poll`) or the explicitly granted named queue (`POST /workers/tasks/poll/queue`), which claims the task under a lease and returns its payload. The durable task row is still written (completion is reported the usual way).

```
POST   /queues/dispatch                       # { tenant_id, queue_name, mode: "poll"|"push", push_url?, secret? }
GET    /queues/dispatch?tenant_id=acme        # list (secrets never returned)
DELETE /queues/dispatch/{tenant_id}/{queue_name}
```

`push` requires a non-empty `push_url`. When a `secret` is set, the envelope is HMAC-signed (`X-Orch8-Timestamp` + `X-Orch8-Signature: sha256=…` over `"{ts}.{body}"`) — the same scheme as outbound webhooks. A push failure leaves the task pending; flip the queue back to `poll` to recover.

On an existing config, omitting `secret` preserves it; set `secret` to `null` to remove it. Secrets are never returned by the API. The `created_at` timestamp remains unchanged when a config is updated.
When storage encryption is enabled, newly written dispatch secrets are encrypted at rest. Existing plaintext rows remain readable through the encrypted storage wrapper and are encrypted when their secret is next replaced.

---

## Worker Version Pins

Pin a minimum worker version per `(tenant, handler)`. A worker reporting a version below the pin is given no tasks for that handler at poll time — roll a fixed build out before older workers pick up affected work.

```
POST   /workers/version-pins                        # { tenant_id, handler_name, min_version } (upsert)
GET    /workers/version-pins?tenant_id=acme         # list
DELETE /workers/version-pins/{tenant_id}/{handler_name}
```

Versions compare numerically (`1.10.0 ≥ 1.9.0`; `"2"` == `"2.0.0"`), with a lexical fallback for non-numeric schemes. A worker that reports no `version` never satisfies a pin.

---

## Worker Control Channel

Queue control commands for a specific worker. The worker polls its channel and acts on pending commands.

```
POST   /workers/commands              # { worker_id, command: "drain"|"reload"|"ping", payload? }
GET    /workers/{worker_id}/commands  # the worker's pending commands, oldest first
DELETE /workers/commands/{id}         # ack a delivered command
```

`drain` asks the worker to stop claiming new tasks and finish in-flight ones; `reload` to re-read config / re-register handlers; `ping` is a liveness probe. Commands are delivered via this dedicated channel rather than piggybacking the task-poll response, so the task-poll contract is unchanged.

---

## Queue Routing Rules

Override the queue an external-worker task lands on, per `(tenant, handler)`, evaluated at enqueue time — move a handler's traffic to a dedicated queue without redeploying the sequence.

```
POST   /routing-rules                                  # create
GET    /routing-rules?tenant_id=acme&handler_name=x    # list (filters optional)
GET    /routing-rules/{id}                             # get
DELETE /routing-rules/{id}                             # delete
```

A rule body is `{ tenant_id, handler_name, queue_override, match_queue?, priority?, enabled? }`. `match_queue` (optional) makes the rule apply only when the task's declared queue equals that value (remap X→Y); omit it to match any. The highest-`priority` enabled matching rule wins; if none match, the step's own `queue_name` is used.

---

## Additional Endpoints

### Durable continuity stream windows

`GET /continuity/streams/{id}/windows` groups durable, committed stream frames
into `tumbling`, `sliding`, or `session` event-time windows. Required query
parameters are `tenant_id`, `kind`, and respectively `width_ms`,
`width_ms` + `slide_ms`, or `gap_ms`. Optional `after_sequence`, `frame_limit`,
and tumbling `offset_ms` support bounded replay and aligned windows. Retracted
frames do not contribute.

### Safe workflow releases

Pin a baseline and candidate sequence version, inspect their semantic difference,
replay recorded baseline executions without side effects, and route a guarded
canary cohort.

```
POST /releases                         # create a draft
GET  /releases                         # list newest first
GET  /releases/{id}                    # current state and evidence summary
GET  /releases/{id}/diff               # semantic operational diff
GET  /releases/{id}/decisions          # immutable transition audit
POST /releases/{id}/validate           # historical effect-free replay
POST /releases/{id}/canary             # { "percent": 10 }
POST /releases/{id}/evaluate           # evaluate gates; auto-rollback on fail
POST /releases/{id}/promote            # { "force": false }
POST /releases/{id}/pause              # return traffic to baseline; resumable
POST /releases/{id}/rollback           # terminal rollback
POST /sequences/releases/diff           # compare any exact sequence IDs
```

See [Safe workflow releases](RELEASES.md) for complete CLI and curl examples,
state transitions, and denominator semantics.

### Extended route groups

The generated OpenAPI JSON at `/api-docs/openapi.json` is authoritative for
request and response schemas. The running engine also exposes these groups,
which are summarized rather than repeated field-by-field here:

- **Sessions** — Stateful multi-instance coordination
- **Pools** — Resource pool management with weighted allocation
- **Credentials** — Encrypted credential vault with OAuth2 refresh
- **Triggers** — Webhook and event-driven instance creation
- **Circuit Breakers** — Per-tenant/handler state, manual reset
- **Plugins** — WASM and gRPC plugin registration
- **Approvals** — Human-in-the-loop approval inbox
- **Cluster** — Node listing, heartbeat, drain
- **Diagnosis and remediation** — Ranked instance findings, state-bound previews, and audited apply
- **Tenant change feed** — Cursor-resumable polling and bounded SSE over immutable audit changes
- **Webhooks** — Webhook subscription management
- **Telemetry** — Execution telemetry and rollback history
- **API Keys and principals** — Per-tenant capability-scoped key create/list/revoke (`/api-keys`)
- **Admission entitlements** — Namespace, context-size, batch-size, and active-instance limits on instance creation
- **Sequence lifecycle** — List, delete, versions, promote/deprecate/unpublish, status, and `POST /sequences/migrate-instance`
- **Execution introspection** — `GET /instances/{id}/tree` (execution tree), `/timeline`, `/audit`, `/artifacts`, `/effects`, and SSE streaming at `GET /instances/{id}/stream`
- **Checkpoints & recovery** — `GET|POST /instances/{id}/checkpoints`, `/checkpoints/latest`, `/checkpoints/prune`, `POST /instances/{id}/fork`, `POST /instances/{id}/resume-from/{block_id}`, `POST /instances/{id}/inject-blocks`
- **Continuity control** — Ownership handoff, provenance, budgets, evidence gates, migrations, compensations, attention, residency, federation, fault lab, and stream windows
- **Bulk reschedule** — `PATCH /instances/bulk/reschedule` (shift `next_fire_at` by `offset_secs`)
- **Rollback policies** — `/rollback-policies` CRUD
- **Usage & info** — `GET /usage`, `GET /info` (version + environment label)
  `GET /usage` rounds each displayed model cost to six decimals but sums the
  unrounded estimates before rounding `total_cost_usd`. The response sets
  `total_cost_is_complete` to `false` when any model is unpriced or an estimate
  cannot be represented; the total then covers only priced rows (or is `null`
  if the sum overflows). Usage windows are half-open (`start` inclusive, `end`
  exclusive). PostgreSQL stores timestamps to microsecond precision; query
  bounds with sub-microsecond fractions are rounded up to the next microsecond
  when selecting stored events. Events within the same microsecond cannot be
  distinguished on that backend.
- **MCP server** — `POST /mcp` (expose the engine itself as an MCP server)
- **Safe releases** — `/releases` diff, validation, canary gates, decisions, promotion, pause, and rollback

---

## Error Responses

All error responses follow this format:

```json
{
  "error": "Human-readable error message"
}
```

| Status Code | Meaning                                                                          |
| ----------- | -------------------------------------------------------------------------------- |
| `400`       | Bad request (invalid JSON, missing required field, invalid argument)             |
| `401`       | Unauthorized (missing or invalid API key)                                        |
| `403`       | Forbidden (insufficient permissions)                                             |
| `404`       | Resource not found (instance, sequence, cron schedule, worker task)              |
| `409`       | Conflict (state transition not allowed, duplicate resource)                      |
| `413`       | Payload too large (instance context or session data exceeds `max_context_bytes`) |
| `422`       | Unprocessable entity (`context.data` fails the sequence's `input_schema`)        |
| `500`       | Internal server error                                                            |
| `503`       | Service unavailable (storage connection failure)                                 |

### Retarget an existing trigger

`PATCH /triggers/{slug}/target` updates the workflow binding without deleting the
trigger or rotating its secret. Read the trigger first and send its `updated_at`
value as the concurrency receipt:

```json
{
  "sequence_id": "01900000-0000-7000-8000-000000000001",
  "expected_updated_at": "2026-09-06T00:00:00Z"
}
```

The referenced sequence must belong to the trigger's tenant. The handler resolves
its namespace/name/version and pins that version. It rejects a name/version
lookup that selects a different sequence; callers should use unique workflow
names for independent replacement attempts. The trigger's enabled state, secret,
configuration, type and creation time remain unchanged. This endpoint does not
start or cancel executions, reset polling cursors, or move triggers between hosts.

Success returns **204**. A stale receipt or concurrent update returns **409**;
reload before deciding whether to retry. Missing/cross-tenant targets return
**404**. Unknown request fields are rejected. SQLite and PostgreSQL use an atomic
conditional update; the encryption adapter preserves encrypted fields. Custom
storage backends must implement the atomic operation explicitly and fail closed
when unsupported. Older engines do not expose this endpoint; clients must report
unsynchronized webhooks rather than delete/recreate them as a fallback.
