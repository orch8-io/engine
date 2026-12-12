# gRPC management API deprecation (I-H14)

The service retains all 37 RPCs, their request/response messages, package,
field numbers, authorization, and runtime behavior. The 28 management RPCs
below have protobuf `MethodOptions.deprecated = true`. Existing clients remain
supported. Use REST under `/api/v1` for new management integrations.

The retained methods are Health, IngestTelemetryBatch, PollTasks, CompleteTask,
FailTask, HeartbeatTask, ReleaseTask, WorkerStream, and ArtifactTransfer.
This is nine retained methods and **28 deprecated methods**, correcting the
release TODO's stale count of 27.

| Deprecated RPC | REST replacement (relative to `/api/v1`) |
| --- | --- |
| CreateSequence | `POST /sequences` |
| GetSequence | `GET /sequences/{id}` |
| GetSequenceByName | `GET /sequences/by-name` (tenant_id/namespace/name/version query parameters) |
| CreateInstance | `POST /instances` |
| CreateInstancesBatch | `POST /instances/batch` |
| GetInstance | `GET /instances/{id}` |
| ListInstances | `GET /instances` |
| UpdateState | `PATCH /instances/{id}/state` |
| UpdateContext | `PATCH /instances/{id}/context` |
| SendSignal | `POST /instances/{id}/signals` |
| GetOutputs | `GET /instances/{id}/outputs` |
| GetExecutionTree | `GET /instances/{id}/tree` |
| RetryInstance | `POST /instances/{id}/retry` |
| BulkUpdateState | `PATCH /instances/bulk/state` |
| BulkReschedule | `PATCH /instances/bulk/reschedule` |
| CreateCron | `POST /cron` |
| GetCron | `GET /cron/{id}` |
| ListCron | `GET /cron` |
| UpdateCron | `PUT /cron/{id}` |
| DeleteCron | `DELETE /cron/{id}` |
| CreatePool | `POST /pools` |
| GetPool | `GET /pools/{id}` |
| ListPools | `GET /pools` |
| DeletePool | `DELETE /pools/{id}` |
| AddResource | `POST /pools/{pool_id}/resources` |
| ListResources | `GET /pools/{pool_id}/resources` |
| UpdateResource | `PUT /pools/{pool_id}/resources/{resource_id}` |
| DeleteResource | `DELETE /pools/{pool_id}/resources/{resource_id}` |

REST payloads and response envelopes follow the REST contract; migration is
not a byte-for-byte translation of protobuf JSON. Preserve tenant metadata and
authentication when changing transports.

The listener's existing `GrpcAuthLayer` increments
`orch8_grpc_deprecated_rpc_requests_total{rpc="GetInstance"}` once when each
request enters the boundary, including rejected authentication/authorization
attempts. `rpc` can take only the 28 fixed deprecated method names. Unknown
paths and retained methods do not create a series; no identity labels are used.
Direct in-process Rust handler calls bypass this network usage metric.

## Generated contracts and release checklist

- `proto/orch8.proto` remains the source of truth. No checked-in Rust gRPC client
  exists; `orch8-grpc/build.rs` regenerates client, server, and
  `OUT_DIR/orch8_descriptor.bin` using `tonic-prost-build` on Cargo builds.
- Run `cargo test -p orch8-grpc --test deprecation_descriptor` to regenerate and
  assert the exact retained/deprecated sets and streaming flags.
- Run `cargo test -p orch8-grpc --lib deprecated_rpc_requests_count_once_at_auth_boundary`
  for the shared boundary metric contract.
- Run `cargo test -p orch8-grpc` for the existing authorized management and worker
  request regression suites.
- The existing `scripts/export-contracts.mjs` and contracts workflow export
  REST OpenAPI/JSON Schema. They do not generate gRPC clients and need no
  protobuf deprecation changes. External language SDK generators should consume
  the updated proto before the release; no external SDK artifacts are stored
  in this checkout.
- Release checklist count: 37 present = 9 retained + 28 deprecated; zero removed.
