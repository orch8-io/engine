# Generated contract closing review

Read-only review on 2026-12-05 found the new list-instance-events OpenAPI route
in production source. Its referenced `InstanceEvent` component is present;
references in an available direct example export resolved. The checked-in
`contracts/openapi.json` predates this source change. The available previously
built example fingerprint differed from `orch8-api/openapi.sha256`; that binary
is not evidence for the final source fingerprint and its hash was not copied.

The event handler supports SSE by Accept negotiation, while its current
OpenAPI operation declares the JSON page media type only. This is a remaining
machine-documentation gap for SSE clients, not a missing runtime route.

Run from final source, under the parent's central build coordination:

```sh
cargo run --locked -p orch8-api --example export_openapi -- contracts/openapi.json
node scripts/export-contracts.mjs contracts
cargo run --locked --quiet -p orch8-api --example client_contract -- fingerprint > orch8-api/openapi.sha256
./scripts/check-generated-clients.sh
```

The generated-client script generates Rust/JavaScript examples, compiles/runs
the consumers and compares the source-generated route fingerprint. Also retain
the central gRPC descriptor/deprecated-metric suite. This review launched no
Cargo commands and does not claim the generated contract gate has passed.

## Source resolution

The events operation now declares both `application/json` pages and
`text/event-stream` responses, the `Last-Event-ID` resume header, and the stream
limit response. A structural contract regression checks both media types and
the header. Final API unit and generated-contract execution remain centrally
owned; the earlier gap describes the review state before this fix.

## Closing execution

OpenAPI/schema export, fingerprint regeneration and the generated Rust/JavaScript
client gate all passed from the final contract source. The API suite passed
387 tests, including JSON/SSE media types and the resume header. See the
[closing validation record](release-validation-report.md) for logs and scope.
