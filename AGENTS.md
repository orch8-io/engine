# Engine implementation rules

- Instance state writes outside storage must use guarded lifecycle commands or `InstanceStore::apply_instance_tx`. Running mutations retain execution-claim and continuity fences. The only unclaimed Running commands are pure operator pause/cancel stops with audit/outbox data; they cannot carry context, outputs, nodes or waits. A permanently retired physical row may only be halted through the guarded lifecycle compatibility adapter. See `clippy.toml`; production engine/API/gRPC/CLI builds deny the disallowed blind method. Test fixture setup and storage compatibility implementations are exempt.
- Multi-write instance mutations must commit snapshot changes, outputs/signals and typed events in one transaction. Do not implement atomic APIs as sequential trait defaults.
- Encrypted storage must seal every new sensitive field and preserve stable replay identity across randomized encryption.
- Published migrations are immutable. Add new migrations and guarded rollback scripts; run `scripts/check-migration-immutability.sh`.
- Dependency policy lives in `deny.toml`. Do not replace maintained YAML support with an abandoned implementation.
- Run `make lint`, focused regression tests, and the backend matrix for storage changes. PostgreSQL legs skipped for missing configuration are not release evidence.
- Preserve concurrent edits and the approved next-release checklist in `docs/superpowers/plans/2026-12-04-engine-next-release.md`.
