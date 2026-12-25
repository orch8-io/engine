use utoipa::openapi::path::{HttpMethod, OperationBuilder};
use utoipa::openapi::response::{Response, ResponsesBuilder};
use utoipa::{Modify, OpenApi};

/// Continuity operations are registered centrally because their handlers are
/// intentionally split across a broad, evolving protocol surface. Keeping the
/// operation IDs here makes every route available to SDK generators while the
/// endpoint-specific schemas are migrated to `utoipa::path` annotations.
pub(crate) struct ContinuityOpenApi;

pub(crate) const CONTINUITY_OPERATIONS: &[(&str, HttpMethod, &str)] = &[
    (
        "/continuity/executions",
        HttpMethod::Post,
        "create_execution",
    ),
    (
        "/continuity/executions/{id}",
        HttpMethod::Get,
        "get_execution",
    ),
    (
        "/continuity/executions/{id}/locations",
        HttpMethod::Get,
        "list_locations",
    ),
    (
        "/continuity/executions/{id}/handoff-preview",
        HttpMethod::Post,
        "handoff_preview",
    ),
    ("/continuity/handoffs", HttpMethod::Post, "create_handoff"),
    ("/continuity/handoffs/{id}", HttpMethod::Get, "get_handoff"),
    (
        "/continuity/handoffs/{id}/export",
        HttpMethod::Post,
        "export_handoff",
    ),
    (
        "/continuity/handoffs/{id}/attach-device-capsule",
        HttpMethod::Post,
        "attach_device_capsule",
    ),
    (
        "/continuity/handoffs/{id}/accept",
        HttpMethod::Post,
        "accept_handoff",
    ),
    (
        "/continuity/handoffs/{id}/accept-external",
        HttpMethod::Post,
        "accept_external_handoff",
    ),
    (
        "/continuity/handoffs/{id}/reject",
        HttpMethod::Post,
        "reject_handoff",
    ),
    (
        "/continuity/handoffs/{id}/resume",
        HttpMethod::Post,
        "resume_handoff",
    ),
    (
        "/continuity/handoffs/{id}/resume-external",
        HttpMethod::Post,
        "resume_external_handoff",
    ),
    (
        "/continuity/handoffs/{id}/revoke",
        HttpMethod::Post,
        "revoke_handoff",
    ),
    (
        "/continuity/capsules/import",
        HttpMethod::Post,
        "import_capsule",
    ),
    (
        "/continuity/grants",
        HttpMethod::Post,
        "issue_continuation_grant",
    ),
    (
        "/continuity/grants/consume",
        HttpMethod::Post,
        "consume_continuation_grant",
    ),
    (
        "/continuity/executions/{id}/effects",
        HttpMethod::Get,
        "list_effects",
    ),
    (
        "/continuity/executions/{id}/effects/{effect_id}",
        HttpMethod::Get,
        "get_execution_effect",
    ),
    (
        "/instances/{id}/effects",
        HttpMethod::Get,
        "list_instance_effects",
    ),
    ("/continuity/effects/review", HttpMethod::Get, "list_review"),
    (
        "/continuity/effects/{id}/resolve",
        HttpMethod::Post,
        "resolve_effect",
    ),
    (
        "/continuity/executions/{id}/provenance",
        HttpMethod::Get,
        "list_provenance",
    ),
    (
        "/continuity/executions/{id}/provenance",
        HttpMethod::Post,
        "record_provenance_boundary",
    ),
    (
        "/continuity/executions/{id}/provenance/verify",
        HttpMethod::Get,
        "verify_provenance",
    ),
    (
        "/continuity/executions/{id}/provenance/entries/{entry_id}",
        HttpMethod::Get,
        "get_provenance_entry",
    ),
    (
        "/continuity/executions/{id}/provenance/boundary",
        HttpMethod::Get,
        "review_exact_provenance_boundary",
    ),
    (
        "/continuity/executions/{id}/provenance/boundary",
        HttpMethod::Post,
        "append_exact_provenance_boundary",
    ),
    ("/runtimes/register", HttpMethod::Post, "register_runtime"),
    ("/runtimes", HttpMethod::Get, "list_runtimes"),
    (
        "/continuity/executions/{id}/placement",
        HttpMethod::Post,
        "choose_placement",
    ),
    ("/continuity/streams", HttpMethod::Post, "create_stream"),
    (
        "/continuity/streams/{id}/frames",
        HttpMethod::Get,
        "list_stream_frames",
    ),
    (
        "/continuity/streams/{id}/frames",
        HttpMethod::Post,
        "append_stream_frame",
    ),
    (
        "/continuity/streams/{id}/windows",
        HttpMethod::Get,
        "list_stream_windows",
    ),
    (
        "/continuity/streams/{id}/retract",
        HttpMethod::Post,
        "retract_stream_frames",
    ),
    ("/continuity/invariants", HttpMethod::Get, "list_invariants"),
    (
        "/continuity/invariants/{rule_id}",
        HttpMethod::Get,
        "get_invariant_rule",
    ),
    (
        "/continuity/invariants",
        HttpMethod::Post,
        "create_invariant",
    ),
    (
        "/continuity/executions/{id}/invariants/evaluate",
        HttpMethod::Post,
        "evaluate_invariants",
    ),
    (
        "/continuity/executions/{id}/invariants/results",
        HttpMethod::Get,
        "list_invariant_results",
    ),
    (
        "/continuity/executions/{id}/invariants/results/{result_id}",
        HttpMethod::Get,
        "get_invariant_result",
    ),
    (
        "/continuity/executions/{id}/evaluations",
        HttpMethod::Get,
        "list_evaluations",
    ),
    (
        "/continuity/executions/{id}/evaluations",
        HttpMethod::Post,
        "append_evaluation",
    ),
    (
        "/continuity/executions/{id}/budget-reservations",
        HttpMethod::Get,
        "list_execution_budget_reservations",
    ),
    (
        "/continuity/executions/{id}/budget-reservations",
        HttpMethod::Post,
        "reserve_execution_budget",
    ),
    (
        "/continuity/executions/{id}/budget-reservations/{reservation_id}/reconcile",
        HttpMethod::Post,
        "reconcile_execution_budget",
    ),
    (
        "/continuity/executions/{id}/budget-reservations/{reservation_id}/release",
        HttpMethod::Post,
        "release_execution_budget",
    ),
    (
        "/continuity/attention",
        HttpMethod::Get,
        "list_attention_tasks",
    ),
    (
        "/continuity/attention",
        HttpMethod::Post,
        "create_attention_task",
    ),
    (
        "/continuity/attention/{id}",
        HttpMethod::Get,
        "inspect_attention_task",
    ),
    (
        "/continuity/attention/{id}/assign",
        HttpMethod::Post,
        "assign_attention_task",
    ),
    (
        "/continuity/attention/{id}/decide",
        HttpMethod::Post,
        "decide_attention_task",
    ),
    (
        "/continuity/executions/{id}/checkpoints",
        HttpMethod::Get,
        "list_continuity_checkpoints",
    ),
    (
        "/continuity/executions/{id}/checkpoints/{checkpoint_id}",
        HttpMethod::Get,
        "get_continuity_checkpoint",
    ),
    (
        "/continuity/executions/{id}/what-if",
        HttpMethod::Get,
        "list_what_if_runs",
    ),
    (
        "/continuity/executions/{id}/what-if",
        HttpMethod::Post,
        "run_what_if",
    ),
    (
        "/continuity/executions/{id}/test-fixture",
        HttpMethod::Post,
        "extract_test_fixture",
    ),
    (
        "/continuity/executions/{id}/handoffs",
        HttpMethod::Get,
        "list_handoffs",
    ),
    (
        "/continuity/executions/{id}/migrations",
        HttpMethod::Get,
        "list_live_migrations",
    ),
    (
        "/continuity/executions/{id}/residency-evaluations",
        HttpMethod::Get,
        "list_residency_evaluations",
    ),
    (
        "/continuity/executions/{id}/residency-evaluations/{evaluation_id}",
        HttpMethod::Get,
        "read_residency_evaluation",
    ),
    (
        "/continuity/executions/{id}/residency-evaluations/{evaluation_id}",
        HttpMethod::Put,
        "record_residency_evaluation",
    ),
    (
        "/continuity/migrations/plan",
        HttpMethod::Post,
        "plan_live_migration",
    ),
    (
        "/continuity/migrations/{id}",
        HttpMethod::Get,
        "get_live_migration",
    ),
    (
        "/continuity/migrations/{id}/apply",
        HttpMethod::Post,
        "apply_live_migration",
    ),
    (
        "/continuity/migrations/{id}/rollback",
        HttpMethod::Post,
        "rollback_live_migration",
    ),
    (
        "/continuity/executions/{id}/compensations/preview",
        HttpMethod::Post,
        "preview_compensation",
    ),
    (
        "/continuity/executions/{id}/compensations",
        HttpMethod::Post,
        "create_compensation_run",
    ),
    (
        "/continuity/executions/{id}/compensations/active",
        HttpMethod::Get,
        "get_active_compensation_run",
    ),
    (
        "/continuity/compensations/{id}",
        HttpMethod::Get,
        "get_compensation_run",
    ),
    (
        "/continuity/compensations/{id}/claim",
        HttpMethod::Post,
        "claim_compensation_step",
    ),
    (
        "/continuity/compensations/{id}/steps/{effect_id}/complete",
        HttpMethod::Post,
        "complete_compensation_step",
    ),
    (
        "/continuity/compensations/{id}/steps/{effect_id}/fail",
        HttpMethod::Post,
        "fail_compensation_step",
    ),
    (
        "/continuity/compensations/{id}/steps/{effect_id}/verify",
        HttpMethod::Post,
        "verify_compensation_step",
    ),
    (
        "/continuity/scenarios/generate",
        HttpMethod::Post,
        "generate_scenarios",
    ),
    (
        "/continuity/scenarios/reproduce",
        HttpMethod::Post,
        "reproduce_incident",
    ),
    (
        "/continuity/fault-lab/run",
        HttpMethod::Post,
        "run_fault_lab",
    ),
    (
        "/continuity/providers/choose",
        HttpMethod::Post,
        "choose_provider",
    ),
    (
        "/continuity/optimizations/recommend",
        HttpMethod::Post,
        "recommend_optimizations",
    ),
    (
        "/continuity/optimizations/{id}/accept",
        HttpMethod::Post,
        "accept_optimization",
    ),
    (
        "/continuity/evaluations/gate",
        HttpMethod::Post,
        "evaluate_gate",
    ),
    (
        "/continuity/evaluations/stored-gate",
        HttpMethod::Post,
        "evaluate_stored_gate",
    ),
    (
        "/continuity/residency/evaluate",
        HttpMethod::Post,
        "evaluate_residency",
    ),
    (
        "/continuity/disclosure/minimize",
        HttpMethod::Post,
        "minimize_disclosure",
    ),
    (
        "/continuity/federation/inspect",
        HttpMethod::Post,
        "inspect_federation",
    ),
    (
        "/continuity/federation/acceptances",
        HttpMethod::Post,
        "accept_federation_envelope",
    ),
    (
        "/continuity/federation/acceptances/{id}",
        HttpMethod::Get,
        "read_federation_acceptance",
    ),
    (
        "/continuity/federation/verify",
        HttpMethod::Post,
        "verify_federation",
    ),
    (
        "/continuity/executions/{id}/federation-signatures/{request_id}",
        HttpMethod::Get,
        "read_federation_signature",
    ),
    (
        "/continuity/executions/{id}/federation-signatures/{request_id}",
        HttpMethod::Put,
        "record_federation_signature",
    ),
    (
        "/continuity/federation/sign",
        HttpMethod::Post,
        "sign_federation",
    ),
    (
        "/continuity/delegations/claim",
        HttpMethod::Post,
        "claim_delegation",
    ),
    (
        "/continuity/delegations/{id}",
        HttpMethod::Get,
        "get_delegation",
    ),
];

impl Modify for ContinuityOpenApi {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        for (path, method, operation_id) in CONTINUITY_OPERATIONS {
            // Preserve endpoint-specific request, parameter and response schemas.
            if openapi
                .paths
                .get_path_operation(path, method.clone())
                .is_some()
            {
                continue;
            }
            let responses = ResponsesBuilder::new()
                .response("default", Response::new("Continuity API response"))
                .build();
            let operation = OperationBuilder::new()
                .operation_id(Some(*operation_id))
                .tag("continuity")
                .responses(responses)
                .build();
            openapi
                .paths
                .add_path_operation(path, vec![method.clone()], operation);
        }
    }
}

/// Registers the `embed_token` bearer scheme (`Authorization: Bearer o8e1…`)
/// referenced by the `/embed/*` operations.
pub(crate) struct EmbedSecurity;

impl Modify for EmbedSecurity {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        use utoipa::openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme};
        let components = openapi.components.get_or_insert_with(Default::default);
        components.add_security_scheme(
            "embed_token",
            SecurityScheme::Http(
                HttpBuilder::new()
                    .scheme(HttpAuthScheme::Bearer)
                    .bearer_format("o8e1")
                    .description(Some(
                        "Scoped embed token minted by POST /embed/tokens (tenant API key)",
                    ))
                    .build(),
            ),
        );
    }
}

#[derive(OpenApi)]
#[openapi(
    modifiers(&ContinuityOpenApi, &EmbedSecurity),
    info(
        title = "Orch8.io API",
        description = "Durable task sequencing engine — REST API.\n\n\
            All versioned endpoints are available under the `/api/v1` prefix \
            (canonical) and also at the bare path for backward compatibility. \
            Bare-path responses carry Deprecation, Sunset, and successor-version \
            Link headers. Health and metrics endpoints remain at the root \
            (`/health/*`, `/metrics`).",
        version = "1.0.0",
        license(name = "BUSL-1.1"),
    ),
    servers(
        (url = "/api/v1", description = "Versioned API (canonical)"),
        (url = "/", description = "Unversioned (deprecated, backward-compat)"),
    ),
    paths(
        crate::api_keys::api_key_inventory_page,
        crate::api_keys::get_api_key_metadata,
        crate::api_keys::revoke_tenant_api_key,
        crate::credentials::credential_inventory_page,
        crate::continuity::list_runtimes,
        crate::continuity::inspect_device_capsule_attachment,
        crate::continuity::inspect_federation,
        crate::continuity::federation_acceptance::accept,
        crate::continuity::federation_acceptance::read,
        crate::continuity::federation_signing::read,
        crate::continuity::federation_signing::sign,
        crate::continuity::residency::list,
        crate::continuity::residency::read,
        crate::continuity::residency::record,
        crate::continuity::list_handoffs,
        crate::continuity::list_live_migrations,
        crate::continuity::create_compensation_run,
        crate::continuity::get_active_compensation_run,
        // Health
        crate::health::liveness,
        crate::health::readiness,
        crate::health::info,
        // Sequences
        crate::sequences::create_sequence,
        crate::sequences::draft_contract::run,
        crate::sequences::get_sequence,
        crate::sequences::get_sequence_by_name,
        crate::sequences::deprecate_sequence,
        crate::sequences::list_sequence_versions,
        crate::sequences::list_sequences,
        crate::sequences::list_sequences_array,
        crate::sequences::unpublish_sequence,
        crate::sequences::migrate_instance,
        // Preflight
        crate::preflight::preflight_draft,
        crate::preflight::preflight_stored,
        crate::dataflow::compile_draft,
        crate::dataflow::compile_stored,
        // Instances
        crate::instances::create_instance,
        crate::instances::list_instances,
        crate::instances::create_instances_batch,
        crate::instances::get_instance,
        crate::instances::get_instance_children,
        crate::instances::get_instance_logs,
        crate::instances::update_state,
        crate::instances::update_context,
        crate::instances::patch_context_data,
        crate::instances::send_signal,
        crate::instances::get_outputs,
        crate::instances::list_instance_artifacts,
        crate::instances::get_artifact_bytes,
        crate::instances::get_execution_tree,
        crate::instances::get_timeline,
        crate::instances::retry_instance,
        crate::instances::resume_from_block,
        crate::instances::fork_instance,
        crate::instances::bulk_update_state,
        crate::instances::bulk_reschedule,
        crate::instances::batch_action,
        crate::instances::list_dlq,
        crate::instances::save_checkpoint,
        crate::instances::list_checkpoints,
        crate::instances::get_latest_checkpoint,
        crate::instances::get_checkpoint,
        crate::instances::prune_checkpoints,
        crate::instances::list_audit_log,
        crate::instances::list_instance_events,
        crate::instances::inject_blocks,
        // Diagnosis
        crate::continuity::effect_review::list_review,
        crate::diagnosis::get_diagnosis,
        crate::diagnosis::timeline::get_timeline,
        crate::diagnosis::preview_remediations,
        crate::diagnosis::apply_remediation,
        crate::diagnosis::get_explanation,
        crate::changes::list_changes,
        crate::changes::stream_changes,
        // Template inspector
        crate::inspect::inspect_draft,
        crate::inspect::inspect_instance_block,
        // Template debugger
        crate::inspect::debug_template_endpoint,
        // Events
        crate::events::ingest_event,
        crate::events::ingest_event_batch,
        crate::events::list_events,
        crate::events::get_event,
        crate::events::lookup_event,
        // Workbench
        crate::workbench::get_workbench,
        crate::workbench::compare_runs,
        crate::workbench::fork_preview,
        // DLQ root-cause groups
        crate::dlq_groups::list_groups,
        crate::dlq_groups::list_reproductions,
        crate::dlq_groups::retry_group,
        // Releases
        crate::releases::create_release,
        crate::releases::list_releases,
        crate::releases::get_release,
        crate::releases::list_decisions,
        crate::releases::diff_release,
        crate::releases::diff_sequences,
        crate::releases::validate_release,
        crate::releases::guarded_validate_release,
        crate::releases::replay_fixture::export_replay_fixture,
        crate::releases::start_canary,
        crate::releases::release_executor_readiness,
        crate::releases::transition_with_executor_readiness,
        crate::releases::guarded_rollout,
        crate::releases::evaluate_release,
        crate::releases::guarded_evaluate_release,
        crate::releases::preview_release_gates,
        crate::releases::promote_release,
        crate::releases::pause_release,
        crate::releases::rollback_release,
        crate::releases::set_release_target,
        crate::releases::guarded_release_target,
        crate::sub_tenants::get_limits,
        crate::sub_tenants::put_limits,
        crate::sub_tenants::usage,
        crate::sub_tenants::suspend,
        crate::sub_tenants::resume,
        crate::license::get_license,
        crate::embed::token::issue_token,
        crate::embed::token::revoke_token,
        crate::embed::runs::list_runs,
        crate::embed::runs::get_run,
        crate::embed::runs::start_run,
        crate::embed::runs::list_approvals,
        crate::embed::runs::resolve_approval,
        crate::embed::sequences::list_sequences,
        crate::embed::sequences::get_sequence,
        crate::embed::sequences::put_sequence,
        crate::embed::get_theme,
        crate::embed::put_theme,
        // Cron
        crate::cron::create_cron,
        crate::cron::get_cron,
        crate::cron::list_cron,
        crate::cron::update_cron,
        crate::cron::delete_cron,
        crate::cron::update_reviewed_cron,
        crate::cron::delete_reviewed_cron,
        crate::cron::next_fires,
        // Webhook outbox
        crate::webhook_outbox::list_outbox,
        crate::webhook_outbox::parked_webhook_inventory_page,
        crate::webhook_outbox::get_parked_webhook,
        crate::webhook_outbox::list_parked_webhooks_for_delivery,
        crate::webhook_outbox::discard_still_parked,
        crate::webhook_outbox::redeliver_outbox,
        crate::webhook_outbox::discard_outbox,
        crate::webhook_outbox::redeliver_preview,
        crate::webhook_outbox::list_deliveries,
        crate::webhook_outbox::get_delivery,
        // Queue routing
        crate::queue_routing::create_rule,
        crate::queue_routing::list_rules,
        crate::queue_routing::get_rule,
        crate::queue_routing::delete_rule,
        crate::placement::plan::get_plan,
        crate::placement::plan::recipes,
        crate::placement::get_policies,
        crate::placement::put_policies,
        crate::placement::list_budgets,
        crate::placement::get_budget,
        crate::placement::put_budget,
        crate::placement::delete_budget,
        crate::placement::change_budget,
        // Queue dispatch
        crate::queue_dispatch::set_dispatch,
        crate::queue_dispatch::set_guarded_dispatch,
        crate::queue_dispatch::delete_guarded_dispatch,
        crate::queue_dispatch::list_dispatch,
        crate::queue_dispatch::delete_dispatch,
        // Workers
        crate::workers::identity::read,
        crate::workers::poll_tasks,
        crate::workers::poll_tasks_from_queue,
        crate::workers::complete_task,
        crate::workers::callback::complete,
        crate::workers::reconciliation::reconcile_completion,
        crate::workers::upload_task_artifact,
        crate::workers::definition::read,
        crate::workers::input::read,
        crate::workers::fail_task,
        crate::workers::heartbeat_task,
        crate::workers::release_task,
        crate::browser_sessions::create_browser_session,
        crate::device_sessions::create_device_session,
        crate::workers::list_tasks,
        crate::workers::task_stats,
        crate::workers::list_task_attempts,
        crate::workers::list_workers,
        crate::workers::list_handlers,
        crate::workers::enqueue_command,
        crate::workers::list_commands,
        crate::workers::ack_command,
        crate::workers::set_version_pin,
        crate::workers::list_version_pins,
        crate::workers::delete_version_pin,
        crate::workers::list_version_rollouts,
        crate::workers::stage_version_pin,
        crate::workers::change_version_rollout,
        // Jobs
        crate::jobs::enqueue_job,
        crate::jobs::get_job,
        crate::jobs::list_jobs,
        crate::jobs::cancel_job,
        // Triggers
        crate::triggers::create_trigger,
        crate::triggers::list_triggers,
        crate::triggers::get_trigger,
        crate::continuity::list_attention_tasks,
        crate::continuity::list_execution_budget_reservations,
        crate::continuity::get_execution_effect,
        crate::continuity::get_provenance_entry,
        crate::continuity::review_exact_provenance_boundary,
        crate::continuity::append_exact_provenance_boundary,
        crate::continuity::get_invariant_rule,
        crate::continuity::get_invariant_result,
        crate::continuity::inspect_attention_task,
        crate::triggers::delete_trigger,
        crate::triggers::remove_reviewed_trigger,
        crate::triggers::fire_trigger,
        crate::triggers::retarget_trigger,
        crate::triggers::update_trigger_settings,
        // Webhooks
        crate::webhooks::public_webhook,
        // Interactive approvals (public, token-authenticated)
        crate::approval_actions::confirm_page,
        crate::approval_actions::act,
        crate::approval_actions::slack_interaction,
        // Public progress links
        crate::progress_share::create_share,
        crate::progress_share::list_shares,
        crate::progress_share::revoke_share,
        crate::progress_share::public_progress,
        crate::progress_share::embed_page,
        crate::progress_share::embed_loader,
        // Alert rules
        crate::alerts::create_rule,
        crate::alerts::list_rules,
        crate::alerts::get_rule,
        crate::alerts::update_rule,
        crate::alerts::delete_rule,
        // Signed effect receipts (at-most-once dispatch evidence)
        crate::receipts::export_instance_receipts,
        crate::receipts::export_exact_receipt,
        crate::receipts::export_window_receipts,
        crate::receipts::signing_key,
        // Embedded -> remote migration
        crate::migrations::import,
        crate::migration_chunks::preview,
        crate::migration_chunks::read_receipt,
        crate::migrations::capabilities,
        crate::migrations::import_terminal_history,
        crate::migrations::import_cron_schedule,
        crate::plugins::upload_module,
        crate::plugins::collect_unused_modules,
        // Usage
        crate::usage::get_usage,
        crate::usage::purge_llm_cache,
        // Prompt registry
        crate::prompts::push_prompt,
        crate::prompts::list_prompts,
        crate::prompts::get_prompt,
        crate::prompts::get_prompt_version,
        crate::prompts::resolve_prompt,
        crate::prompts::set_prompt_label,
        crate::prompts::delete_prompt_label,
        // Tenant budgets
        crate::budgets::create_budget,
        crate::budgets::update_budget,
        crate::budgets::delete_budget,
        crate::budgets::list_budgets,
        crate::budgets::list_alerts,
        // Federation transport
        crate::federation::get_identity,
        crate::federation::list_peers,
        crate::federation::create_peer,
        crate::federation::get_peer,
        crate::federation::update_peer,
        crate::federation::delete_peer,
        crate::federation::list_calls,
        crate::federation::get_call,
        crate::federation::inbound,
        // Streaming
        crate::streaming::stream_instance,
        // Cluster
        crate::cluster::list_nodes,
        crate::cluster::drain_node,
        // Sessions
        crate::sessions::create_session,
        crate::sessions::list_sessions,
        crate::sessions::get_session,
        crate::sessions::get_session_by_key,
        crate::sessions::update_session_data,
        crate::sessions::update_session_state,
        crate::sessions::list_session_instances,
        // Circuit breakers
        crate::circuit_breakers::list_all_breakers,
        crate::circuit_breakers::list_breakers_for_tenant,
        crate::circuit_breakers::get_breaker,
        crate::circuit_breakers::reset_breaker,
        crate::circuit_breakers::reset_reviewed_breaker,
        crate::circuit_breakers::get_breaker_by_handler,
        crate::circuit_breakers::reset_reviewed_breaker_by_handler,
        // Pools
        crate::pools::create_pool,
        crate::pools::list_pools,
        crate::pools::get_pool,
        crate::pools::delete_pool,
        crate::pools::list_resources,
        crate::pools::add_resource,
        crate::pools::update_resource,
        crate::pools::delete_resource,
        // Framework-neutral continuity product
        crate::continuity::product_api::protocol_description,
        crate::continuity::product_api::validate_offer,
        crate::continuity::product_api::compile_policy,
        crate::continuity::product_api::validate_gateway,
        crate::continuity::product_api::verify_receipt,
        crate::continuity::product_api::certify,
        crate::continuity::product_api::render_badge,
        crate::continuity::product_api::list_profiles,
        crate::continuity::product_api::create_profile_offer,
        crate::continuity::product_api::validate_commercial_plan,
    ),
    components(schemas(
        orch8_types::delegation_definition::wire::DefinitionWireEnvelope,
        orch8_types::delegation_definition::wire::DefinitionReadScope,
        orch8_types::delegation_definition::wire::DefinitionBundleReference,
        orch8_types::delegation_definition::wire::DefinitionPayloadEncoding,
        crate::continuity::CreateCompensationRequest,
        orch8_types::continuity_advanced::CompensationRunRecord,
        // Findings & preflight
        orch8_types::finding::Finding,
        orch8_types::finding::FindingSeverity,
        orch8_types::finding::Confidence,
        orch8_types::finding::Evidence,
        orch8_types::finding::Remediation,
        orch8_types::finding::ResourceRef,
        orch8_types::preflight::PreflightReport,
        orch8_types::preflight::PreflightCheck,
        orch8_types::preflight::PreflightStatus,
        crate::sequences::draft_contract::DraftContract,
        orch8_types::contract::SuiteReport,
        orch8_types::contract::CaseReport,
        orch8_types::contract::ChildExecutionReport,
        orch8_types::contract::ContractDefinition,
        orch8_engine::dataflow::DataflowSeverity,
        orch8_engine::dataflow::DataflowFinding,
        orch8_engine::dataflow::DataflowSource,
        orch8_engine::dataflow::DataflowReport,
        orch8_engine::dataflow::GeneratedDataflowTypes,
        crate::dataflow::DataflowResponse,
        orch8_types::diagnosis::InstanceDiagnosisReport,
        orch8_types::diagnosis::Diagnosis,
        orch8_types::diagnosis::DiagnosisCategory,
        orch8_types::diagnosis::DiagnosisHealth,
        orch8_types::diagnosis::RemediationAction,
        orch8_types::diagnosis::RemediationPreview,
        crate::diagnosis::timeline::RuntimeTimeline,
        crate::diagnosis::timeline::TimelineEvent,
        crate::continuity::effect_review::EffectReviewQueue,
        crate::continuity::effect_review::EffectReviewItem,
        crate::diagnosis::ApplyRemediationRequest,
        crate::diagnosis::RemediationApplyEvidence,
        orch8_types::explain::InstanceExplanation,
        orch8_types::explain::ExplanationMode,
        orch8_types::explain::LlmNarrative,
        orch8_types::audit::ChangeCursor,
        crate::changes::ChangePage,
        orch8_types::api_key::ApiCapability,
        orch8_types::template_trace::ResolutionTrace,
        orch8_types::template_trace::ResolutionEntry,
        orch8_types::template_trace::ResolutionStatus,
        crate::inspect::InspectTemplateRequest,
        orch8_types::template_trace::DebugTemplateRequest,
        orch8_types::template_trace::DebugTemplateResponse,
        orch8_types::webhook_delivery::WebhookDeliveryAttempt,
        orch8_types::webhook_delivery::WebhookDeliverySummary,
        orch8_types::webhook_delivery::DeliveryErrorClass,
        crate::webhook_outbox::RedeliverPreview,
        orch8_types::dlq::DlqGroup,
        orch8_types::dlq::DlqIncidentReproduction,
        orch8_types::dlq::DlqGroupRetryRequest,
        orch8_types::dlq::DlqGroupRetryResponse,
        orch8_types::dlq::DlqRetryMode,
        orch8_types::failure::ErrorClass,
        orch8_types::failure::FailureEnvelope,
        orch8_types::failure::FailureFingerprint,
        orch8_types::release::WorkflowRelease,
        orch8_types::release::ReleaseState,
        orch8_types::release::ReleaseGate,
        orch8_types::release::GateMetric,
        orch8_types::release::GateEvaluation,
        orch8_types::release::GateVerdict,
        orch8_types::release::InFlightPolicy,
        orch8_types::release::ReleaseDecision,
        orch8_types::release::VariantStats,
        orch8_types::release::SemanticDiff,
        orch8_types::release::DiffEntry,
        orch8_types::release::DiffSeverity,
        crate::releases::CreateReleaseRequest,
        crate::releases::DiffRequest,
        crate::releases::replay_fixture::ReplayFixtureRequest,
        crate::releases::replay_fixture::ReplayFixture,
        orch8_types::release::ReleaseTarget,
        orch8_types::sub_tenant::SubTenantLimits,
        orch8_types::sub_tenant::SubTenantUsage,
        orch8_types::sub_tenant::SequenceEmbed,
        orch8_types::sub_tenant::EmbedTheme,
        crate::sub_tenants::SubTenantLimitsResponse,
        crate::sub_tenants::SubTenantUsageResponse,
        crate::license::LicenseInfo,
        crate::license::LicenseStatus,
        crate::embed::EmbedScope,
        crate::embed::ThemeResponse,
        crate::embed::token::IssueTokenRequest,
        crate::embed::token::IssueTokenResponse,
        crate::embed::runs::EmbedRunSummary,
        crate::embed::runs::EmbedRunList,
        crate::embed::runs::EmbedStep,
        crate::embed::runs::EmbedRunDetail,
        crate::embed::runs::StartRunRequest,
        crate::embed::runs::EmbedApproval,
        crate::embed::runs::EmbedApprovalList,
        crate::embed::runs::ResolveApprovalRequest,
        crate::embed::sequences::EmbedSequenceSummary,
        crate::embed::sequences::EmbedSequenceList,
        crate::embed::sequences::EmbedHandler,
        orch8_types::event_correlation::EventEnvelope,
        orch8_types::event_correlation::EventStatus,
        orch8_types::event_correlation::EventWait,
        orch8_types::event_correlation::JoinMode,
        orch8_types::event_correlation::WaitStatus,
        orch8_types::event_correlation::IngestOutcome,
        crate::events::IngestEventRequest,
        crate::events::EventIdentityLookup,
        crate::events::EventIdentityObservation,
        crate::workbench::ExecutionWorkbenchView,
        crate::workbench::WorkbenchEvent,
        crate::workbench::BlockOutputSummary,
        crate::workbench::RunComparison,
        crate::workbench::ForkPreview,
        crate::receipts::SigningKeyResponse,
        // IDs
        orch8_types::ids::InstanceId,
        orch8_types::ids::SequenceId,
        orch8_types::ids::ExecutionNodeId,
        orch8_types::ids::BlockId,
        orch8_types::ids::TenantId,
        orch8_types::ids::Namespace,
        orch8_types::ids::ResourceKey,
        // Instance
        orch8_types::instance::InstanceState,
        orch8_types::instance::Priority,
        orch8_types::instance::Budget,
        orch8_types::instance::TaskInstance,
        // Context
        orch8_types::context::ExecutionContext,
        orch8_types::context::RuntimeContext,
        orch8_types::context::AuditEntry,
        // Execution tree
        orch8_types::execution::NodeState,
        orch8_types::execution::BlockType,
        orch8_types::execution::ExecutionNode,
        // Sequence
        orch8_types::sequence::SequenceDefinition,
        orch8_types::sequence::SlaPolicy,
        orch8_types::sequence::BlockDefinition,
        orch8_types::sequence::StepDef,
        orch8_types::sequence::SubSequenceDef,
        orch8_types::sequence::ChildResultMode,
        orch8_types::sequence::DelaySpec,
        orch8_types::sequence::SendWindow,
        orch8_types::sequence::ContextAccess,
        orch8_types::sequence::HumanInputDef,
        orch8_types::sequence::RetryPolicy,
        // RetryPolicy and NamedRetryRule refer to each other. Their
        // no_recursion fields leave component registration to ApiDoc.
        orch8_types::sequence::NamedRetryRule,
        orch8_types::sequence::ParallelDef,
        orch8_types::sequence::RaceDef,
        orch8_types::sequence::RaceSemantics,
        orch8_types::sequence::TryCatchDef,
        orch8_types::sequence::LoopDef,
        orch8_types::sequence::ForEachDef,
        orch8_types::sequence::RouterDef,
        orch8_types::sequence::Route,
        orch8_types::sequence::ABSplitDef,
        orch8_types::sequence::ABVariant,
        orch8_types::sequence::CancellationScopeDef,
        orch8_types::sequence::SagaDef,
        orch8_types::sequence::SagaStep,
        orch8_types::sequence::EscalationDef,
        // Signal
        orch8_types::signal::Signal,
        orch8_types::signal::SignalType,
        // Output
        orch8_types::output::BlockOutput,
        // Cron
        orch8_types::cron::CronSchedule,
        orch8_types::cron::OverlapPolicy,
        orch8_types::webhook_outbox::WebhookOutboxEntry,
        crate::webhook_outbox::ParkedWebhookInventoryPage,
        orch8_types::webhook_outbox::ParkedWebhookSummary,
        crate::webhook_outbox::ParkedWebhookLookup,
        crate::webhook_outbox::ParkedWebhooksForDelivery,
        crate::webhook_outbox::RedeliverResponse,
        orch8_types::queue_routing::QueueRoutingRule,
        crate::queue_routing::CreateRoutingRuleRequest,
        orch8_types::placement::Placement,
        orch8_types::placement::Affinity,
        orch8_types::placement::PriorityLane,
        orch8_types::placement::PlacementPolicies,
        orch8_types::placement::PlacementPolicy,
        orch8_types::placement::PolicyMatch,
        orch8_types::placement::PolicyRequirement,
        orch8_types::placement::PolicyPreference,
        orch8_types::placement::PlacementPreference,
        orch8_types::placement::RateBudget,
        orch8_types::placement::RateBudgetChange,
        orch8_types::placement::RateBudgetSettings,
        crate::placement::plan::PlacementPlan,
        crate::placement::plan::StepPlan,
        crate::placement::plan::WorkerExclusion,
        crate::placement::plan::RouteInventory,
        crate::placement::plan::InventoryCompleteness,
        crate::placement::plan::PlacementRecipe,
        crate::placement::RateBudgetList,
        crate::placement::RateBudgetLookup,
        crate::placement::RateBudgetRequest,
        orch8_types::queue_dispatch::QueueDispatchConfig,
        orch8_types::queue_dispatch::DispatchMode,
        crate::queue_dispatch::SetDispatchRequest,
        // Worker
        orch8_types::worker::WorkerTask,
        orch8_types::worker::WorkerTaskState,
        crate::workers::ClaimedWorkerTask,
        crate::workers::ReleaseRequest,
        crate::browser_sessions::CreateBrowserSessionRequest,
        crate::browser_sessions::CreateBrowserSessionResponse,
        crate::device_sessions::CreateDeviceSessionRequest,
        crate::device_sessions::CreateDeviceSessionResponse,
        orch8_types::continuity::RuntimeKind,
        orch8_types::continuity::RuntimeCapabilities,
        // Audit
        orch8_types::audit::AuditLogEntry,
        // Session
        orch8_types::session::Session,
        orch8_types::session::SessionState,
        orch8_types::session::SessionSummary,
        crate::sessions::SessionInventoryPage,
        crate::sessions::SessionRunsPage,
        crate::sessions::SessionRunsResponse,
        orch8_types::session::SessionExecutionSummary,
        // Circuit breaker
        orch8_types::circuit_breaker::CircuitBreakerState,
        orch8_types::circuit_breaker::BreakerState,
        // Interceptor
        orch8_types::interceptor::InterceptorDef,
        orch8_types::interceptor::InterceptorAction,
        // Pools
        orch8_types::pool::ResourcePool,
        orch8_types::pool::PoolResource,
        orch8_types::pool::RotationStrategy,
        // Cluster
        orch8_types::cluster::ClusterNode,
        orch8_types::cluster::NodeStatus,
        orch8_types::checkpoint::Checkpoint,
        // Timeline / fork (time-travel operations)
        crate::instances::TimelineResponse,
        crate::instances::TimelineInstance,
        crate::instances::TimelineEntry,
        crate::instances::TimelineStateTransition,
        crate::instances::ForkRequest,
        crate::instances::BatchAction,
        crate::instances::BatchActionRequest,
        crate::instances::BatchActionResponse,
        crate::instances::BulkFilter,
        crate::instances::ResumeFromRequest,
        crate::instances::InjectedSignal,
        crate::instances::ForkResponse,
        crate::instances::SaveCheckpointRequest,
        crate::instances::PruneCheckpointsRequest,
        crate::instances::InjectBlocksRequest,
        crate::sessions::CreateSessionRequest,
        crate::sessions::UpdateSessionDataRequest,
        crate::sessions::UpdateSessionStateRequest,
        crate::sequences::MigrateInstanceRequest,
        crate::workers::QueuePollRequest,
        crate::workers::WorkerInfo,
        crate::workers::HandlerCatalog,
        orch8_types::worker::WorkerRegistration,
        orch8_types::worker::WorkerCommand,
        orch8_types::worker::WorkerCommandKind,
        orch8_types::worker::WorkerVersionPin,
        orch8_types::step_log::StepLog,
        orch8_types::step_log::StepLogEntry,
        crate::workers::EnqueueCommandRequest,
        crate::workers::SetVersionPinRequest,
        crate::workers::StageVersionPinRequest,
        crate::workers::ChangeVersionRolloutRequest,
        orch8_types::worker::WorkerVersionRollout,
        orch8_types::worker::WorkerVersionRolloutAction,
        crate::pools::CreatePoolRequest,
        crate::pools::AddResourceRequest,
        crate::pools::UpdateResourceRequest,
        // Prompt registry / budgets
        orch8_types::ai::PromptMessage,
        orch8_types::ai::PromptTemplate,
        orch8_types::ai::PromptLabel,
        orch8_types::ai::PromptCanary,
        orch8_types::ai::PromptResolution,
        orch8_types::ai::TenantBudget,
        orch8_types::ai::BudgetPeriod,
        orch8_types::ai::BudgetState,
        orch8_types::ai::BudgetStatus,
        orch8_types::ai::BudgetAlert,
        crate::prompts::PushPromptRequest,
        crate::prompts::PushPromptResponse,
        crate::prompts::PromptSummary,
        crate::prompts::PromptDetail,
        crate::prompts::SetLabelRequest,
        crate::budgets::BudgetRequest,
        // Federation transport
        crate::federation::PeerRequest,
        orch8_types::federation::FederationIdentity,
        orch8_types::federation::FederationPeerRecord,
        orch8_types::federation::PeerRelationship,
        orch8_types::federation::PeerOutboundPolicy,
        orch8_types::federation::PeerInboundPolicy,
        crate::federation::FederationCallPage,
        orch8_types::federation::FederationCallLocator,
        orch8_types::federation::FederationCall,
        orch8_types::federation::FederationCallState,
        orch8_types::federation::SignedFederationMessage,
        orch8_types::continuity_advanced::FederationEnvelope,
        // Credentials
        crate::api_keys::ApiKeyInventoryPage,
        crate::api_keys::ApiKeyLookup,
        orch8_types::api_key::ApiKeyMetadata,
        crate::credentials::CredentialInventoryPage,
        orch8_types::credential::CredentialInventoryEntry,
        crate::credentials::CredentialResponse,
        orch8_types::credential::CredentialKind,
        crate::credentials::CreateCredentialRequest,
        crate::credentials::UpdateCredentialRequest,
        // Jobs
        orch8_types::job::EnqueueJobRequest,
        orch8_types::job::JobRetry,
        orch8_types::job::JobStatus,
        orch8_types::job::Job,
        orch8_types::job::JobPage,
        crate::jobs::JobInventoryPage,
        // Triggers
        orch8_types::trigger::TriggerDef,
        orch8_types::trigger::TriggerInventoryEntry,
        crate::triggers::TriggerInventoryPage,
        orch8_types::trigger::TriggerType,
        orch8_types::trigger::TriggerPollState,
        crate::triggers::CreateTriggerRequest,
        // Worker stats
        orch8_types::worker_filter::WorkerTaskStats,
        crate::continuity::product_api::ProtocolDescription,
        crate::continuity::product_api::ValidationResponse,
        crate::continuity::product_api::CompilePolicyRequest,
        crate::continuity::product_api::CertificationRequest,
        crate::continuity::product_api::ProfileOfferRequest,
        orch8_types::continuity_product::ProtocolVersion,
        orch8_types::continuity_product::PortableWorkOffer,
        orch8_types::continuity_product::CompiledPlacementPolicy,
        orch8_types::continuity_product::GatewayManifest,
        orch8_types::continuity_product::GatewayAdapter,
        orch8_types::continuity_product::ExecutionReceipt,
        orch8_types::continuity_product::ExecutionLocationReceipt,
        orch8_types::continuity_product::ConformanceCheck,
        orch8_types::continuity_product::ConformanceCheckResult,
        orch8_types::continuity_product::ContinuityScore,
        orch8_types::continuity_product::ConformanceCertificate,
        orch8_types::continuity_product::TrustBoundaryProfile,
        orch8_types::continuity_product::ProfileContract,
        orch8_types::continuity_product::RelayDeployment,
        orch8_types::continuity_product::CommercialContinuityPlan,
        // Alerts, approvals, public progress
        orch8_types::alert::AlertRule,
        orch8_types::alert::AlertCondition,
        orch8_types::alert::AlertDestination,
        orch8_types::alert::AlertRuleState,
        orch8_types::progress_share::ProgressShare,
        crate::alerts::AlertRuleRequest,
        crate::alerts::AlertRuleView,
        crate::progress_share::CreateShareRequest,
        crate::progress_share::CreateShareResponse,
        crate::progress_share::PublicProgress,
        crate::progress_share::PublicStep,
    )),
    tags(
        (name = "health", description = "Health check endpoints"),
        (name = "sequences", description = "Sequence definition management"),
        (name = "instances", description = "Task instance lifecycle"),
        (name = "cron", description = "Cron schedule management"),
        (name = "workers", description = "External worker task polling"),
        (name = "sessions", description = "Cross-instance session management"),
        (name = "circuit_breakers", description = "Circuit breaker inspection and reset"),
        (name = "pools", description = "Resource pool management"),
        (name = "prompts", description = "Versioned, tenant-scoped prompt registry with labels and canaries"),
        (name = "budgets", description = "Tenant LLM spend budgets: hard caps and threshold alerts"),
        (name = "placement", description = "Placement policies (residency, labels, affinity, lanes) and global rate budgets"),
        (name = "federation", description = "Opt-in federation transport: trust registry, outbound calls, and the signature-authenticated inbound endpoint"),
        (name = "usage", description = "LLM usage, estimated cost, cache savings and budget status"),
        (name = "receipts", description = "Signed effect-receipt bundles: at-most-once dispatch evidence (not an exactly-once claim)"),
        (name = "migrations", description = "Import sequences and in-flight instances from another engine (orch8 migrate --to)"),
        (name = "cluster", description = "Multi-node cluster management"),
        (name = "credentials", description = "Shared secrets referenced by step params via credentials://<id>"),
        (name = "jobs", description = "Background jobs: enqueue a handler invocation without authoring a sequence"),
        (name = "triggers", description = "Trigger definitions that convert inbound events into instance creations"),
        (name = "webhooks", description = "Public, unauthenticated webhook ingestion (HMAC-protected via trigger secret)"),
        (name = "approvals", description = "Human-in-the-loop approvals, including public Slack/Teams/email approval actions"),
        (name = "alerts", description = "Built-in alert rules (DLQ growth, circuit breakers, budget breaches, empty worker pools)"),
        (name = "public", description = "Unauthenticated, token-addressed public progress links"),
        (name = "sub-tenants", description = "End customers inside a tenant: X-Orch8-Sub-Tenant scoping, per-sub-tenant caps and metering"),
        (name = "embed", description = "Embedded surface: scoped o8e1 embed tokens, sub-tenant run/approval/sequence views, theme"),
        (name = "license", description = "Offline-verified license status (soft enforcement only)"),
        (name = "continuity-product", description = "Framework-neutral handoff protocol, profiles, receipts, conformance, and commercial deployment validation"),
    )
)]
pub struct ApiDoc;

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn compensation_recovery_openapi_has_callable_scopes_and_replay_schemas() {
        let document = serde_json::to_value(ApiDoc::openapi()).unwrap();
        let create = &document["paths"]["/continuity/executions/{id}/compensations"]["post"];
        assert_eq!(create["requestBody"]["required"], true);
        assert_eq!(
            create["requestBody"]["content"]["application/json"]["schema"]["$ref"],
            "#/components/schemas/CreateCompensationRequest"
        );
        let request = &document["components"]["schemas"]["CreateCompensationRequest"];
        assert_eq!(request["required"], serde_json::json!(["tenant_id"]));
        assert_eq!(request["additionalProperties"], false);
        assert!(
            request["properties"]["request_id"]
                .to_string()
                .contains("uuid")
        );
        for status in ["200", "201"] {
            assert_eq!(
                create["responses"][status]["content"]["application/json"]["schema"]["$ref"],
                "#/components/schemas/CompensationRunRecord"
            );
        }
        assert!(create["responses"].get("409").is_some());
        assert!(create["responses"].get("422").is_some());
        let active = &document["paths"]["/continuity/executions/{id}/compensations/active"]["get"];
        let parameters = active["parameters"].as_array().unwrap();
        for (name, location) in [("id", "path"), ("tenant_id", "query")] {
            assert!(
                parameters
                    .iter()
                    .any(|p| p["name"] == name && p["in"] == location && p["required"] == true)
            );
        }
        assert!(active["responses"].get("404").is_some());
        assert_eq!(
            active["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
            "#/components/schemas/CompensationRunRecord"
        );
        assert!(
            document["components"]["schemas"]["CompensationRunRecord"]["properties"]
                .get("id")
                .is_some()
        );
    }

    #[test]
    fn continuity_router_paths_are_all_registered_in_openapi() {
        let source = include_str!("continuity.rs");
        let mut router_paths = BTreeSet::new();
        for route in source.split(".route(").skip(1) {
            let Some(start) = route.find('"') else {
                continue;
            };
            let tail = &route[start + 1..];
            let end = tail.find('"').expect("route path has a closing quote");
            router_paths.insert(&tail[..end]);
        }

        let documented_paths: BTreeSet<_> = CONTINUITY_OPERATIONS
            .iter()
            .map(|(path, _, _)| *path)
            .collect();
        assert_eq!(router_paths, documented_paths);

        let operation_ids: BTreeSet<_> = CONTINUITY_OPERATIONS
            .iter()
            .map(|(_, _, operation_id)| *operation_id)
            .collect();
        assert_eq!(operation_ids.len(), CONTINUITY_OPERATIONS.len());

        let document = ApiDoc::openapi();
        for (path, method, operation_id) in CONTINUITY_OPERATIONS {
            let operation = document
                .paths
                .get_path_operation(path, method.clone())
                .unwrap_or_else(|| panic!("missing continuity operation {operation_id} at {path}"));
            assert_eq!(operation.operation_id.as_deref(), Some(*operation_id));
        }
    }
}
