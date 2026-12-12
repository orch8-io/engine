-- Fused pure-local admission/completion: each function is one implicit server
-- transaction. No transaction or row/advisory lock survives handler invocation.
CREATE FUNCTION lock_flat_placement_writer() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE first_tenant TEXT; second_tenant TEXT;
BEGIN
    first_tenant := CASE WHEN TG_OP='DELETE' THEN OLD.tenant_id ELSE NEW.tenant_id END;
    IF TG_OP='UPDATE' AND OLD.tenant_id IS DISTINCT FROM NEW.tenant_id THEN
        first_tenant := LEAST(OLD.tenant_id,NEW.tenant_id);
        second_tenant := GREATEST(OLD.tenant_id,NEW.tenant_id);
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('orch8-flat-placement:'||first_tenant,0));
    IF second_tenant IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock(hashtextextended('orch8-flat-placement:'||second_tenant,0));
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER flat_placement_writer BEFORE INSERT OR UPDATE OR DELETE ON placement_policies
    FOR EACH ROW EXECUTE FUNCTION lock_flat_placement_writer();

CREATE FUNCTION flat_instance_lock(target UUID, tenant TEXT) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    -- Exact portable_effects::instance_lock_key tuple encoding, including commas.
    PERFORM pg_advisory_xact_lock(hashtextextended(
        '["orch8-continuity-instance",'||to_json(tenant)::text||','||to_json(target::text)::text||']',0));
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('orch8-flat-placement:'||tenant,0));
END $$;

CREATE FUNCTION flat_instance_eligible(target UUID, tenant TEXT) RETURNS boolean
LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    -- Separate SPI reads after advisory acquisition see enrollment/policy commits
    -- that completed while waiting; no stale outer-statement snapshot is trusted.
    RETURN NOT EXISTS(SELECT 1 FROM physical_instance_retirements WHERE instance_id=target)
       AND NOT EXISTS(SELECT 1 FROM delegation_proxy_instances WHERE instance_id=target)
       AND NOT EXISTS(SELECT 1 FROM capsule_source_cuts WHERE source_instance_id=target AND state IN ('captured','sealed'))
       AND NOT EXISTS(SELECT 1 FROM continuity_executions WHERE tenant_id=tenant AND record->>'current_instance_id'=target::text)
       AND NOT EXISTS(SELECT 1 FROM continuity_locations WHERE tenant_id=tenant AND instance_id=target)
       AND NOT EXISTS(SELECT 1 FROM capsule_effect_imports WHERE tenant_id=tenant AND instance_id=target)
       AND NOT EXISTS(SELECT 1 FROM placement_policies WHERE tenant_id=tenant AND COALESCE(policies->'items','null'::jsonb)<>'[]'::jsonb);
END $$;

CREATE FUNCTION append_flat_event(target UUID, tenant TEXT, operation UUID, event_kind TEXT, payload JSONB, snapshot_version BIGINT)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE event_sequence BIGINT;
BEGIN
    INSERT INTO instance_tx_heads(instance_id,version,sequence) VALUES(target,snapshot_version,1)
        ON CONFLICT(instance_id) DO UPDATE SET version=EXCLUDED.version,sequence=instance_tx_heads.sequence+1
        RETURNING sequence INTO event_sequence;
    INSERT INTO instance_events(tenant_id,instance_id,sequence,operation_id,record)
    VALUES(tenant,target,event_sequence,operation,jsonb_build_object('tenant_id',tenant,'instance_id',target,
        'sequence',event_sequence,'schema_version',1,'operation_id',operation,'kind',event_kind,
        'created_at',clock_timestamp(),'payload',payload));
END $$;

CREATE FUNCTION orch8_prepare_flat_step(p JSONB) RETURNS JSONB LANGUAGE plpgsql VOLATILE AS $$
DECLARE target UUID := (p->>'instance_id')::uuid; tenant TEXT := p->>'tenant_id';
DECLARE operation UUID := (p->>'operation_id')::uuid; sentinel UUID := (p->'sentinel'->>'id')::uuid;
DECLARE snapshot task_instances%ROWTYPE; prior block_outputs%ROWTYPE;
DECLARE receipt instance_tx_receipts%ROWTYPE; next_context JSONB; version BIGINT; has_receipt BOOLEAN;
BEGIN
    IF current_setting('orch8.writer_protocol',TRUE) IS DISTINCT FROM '1'
       OR NOT EXISTS(SELECT 1 FROM engine_release_activation WHERE singleton AND active) THEN
        RAISE EXCEPTION 'fused flat steps require active current writers';
    END IF;
    PERFORM flat_instance_lock(target,tenant);
    SELECT * INTO snapshot FROM task_instances WHERE id=target AND tenant_id=tenant FOR UPDATE;
    IF NOT FOUND THEN RETURN jsonb_build_object('status','lost'); END IF;
    SELECT * INTO receipt FROM instance_tx_receipts WHERE tenant_id=tenant AND instance_id=target AND operation_id=operation;
    has_receipt := FOUND;
    IF has_receipt AND (receipt.fingerprint<>p->>'fingerprint' OR receipt.result->>'phase'<>'flat_prepare'
        OR receipt.result->>'sentinel_id'<>sentinel::text) THEN RAISE EXCEPTION 'flat prepare operation conflict'; END IF;
    IF snapshot.state<>'running' OR snapshot.claimed_at IS DISTINCT FROM (p->>'claim_token')::timestamptz
       OR snapshot.context->'runtime'->>'run_id' IS DISTINCT FROM p->>'run_id' THEN
        RETURN jsonb_build_object('status','lost');
    END IF;
    IF NOT flat_instance_eligible(target,tenant) OR snapshot.metadata IS DISTINCT FROM p->'metadata'
       OR snapshot.metadata ? '_debug_breakpoints' THEN RETURN jsonb_build_object('status','unsupported'); END IF;
    IF has_receipt THEN
        IF NOT EXISTS(SELECT 1 FROM block_outputs WHERE id=sentinel AND instance_id=target
            AND block_id=p->'sentinel'->>'block_id' AND attempt=0 AND output_ref='__in_progress__') THEN
            RETURN jsonb_build_object('status','lost');
        END IF;
        RETURN jsonb_build_object('status','ready','context',snapshot.context);
    END IF;
    SELECT * INTO prior FROM block_outputs WHERE instance_id=target AND block_id=p->'sentinel'->>'block_id'
        ORDER BY created_at DESC,id DESC LIMIT 1;
    IF FOUND AND prior.output_ref IS NULL THEN RETURN jsonb_build_object('status','completed'); END IF;
    IF FOUND AND (prior.output_ref<>'__in_progress__' OR prior.attempt<>0) THEN
        RETURN jsonb_build_object('status','unsupported');
    END IF;
    INSERT INTO instance_tx_active(instance_id) VALUES(target);
    next_context := snapshot.context;
    IF next_context->'runtime'->>'current_step' IS DISTINCT FROM p->'sentinel'->>'block_id'
       OR next_context->'runtime'->>'current_step_started_at' IS NULL THEN
        next_context := jsonb_set(next_context,'{runtime,current_step}',p->'sentinel'->'block_id');
        next_context := jsonb_set(next_context,'{runtime,current_step_started_at}',p->'now');
    END IF;
    UPDATE task_instances SET context=next_context,updated_at=clock_timestamp() WHERE id=target RETURNING mutation_version INTO version;
    INSERT INTO block_outputs(id,instance_id,block_id,output,output_ref,output_size,attempt,created_at)
    VALUES(sentinel,target,p->'sentinel'->>'block_id',p->'sentinel'->'output','__in_progress__',0,0,
        (p->'sentinel'->>'created_at')::timestamptz);
    PERFORM append_flat_event(target,tenant,operation,'context_changed',p->'event',version);
    PERFORM append_flat_event(target,tenant,operation,'output_saved',p->'sentinel_event',version);
    INSERT INTO instance_tx_receipts(tenant_id,instance_id,operation_id,fingerprint,result)
        VALUES(tenant,target,operation,p->>'fingerprint',jsonb_build_object('phase','flat_prepare','sentinel_id',sentinel,'claim_token',p->'claim_token','run_id',p->'run_id','block_id',p->'sentinel'->'block_id'));
    DELETE FROM instance_tx_active WHERE instance_id=target;
    RETURN jsonb_build_object('status','ready','context',next_context);
END $$;

CREATE FUNCTION orch8_finish_flat_step(p JSONB) RETURNS JSONB LANGUAGE plpgsql VOLATILE AS $$
DECLARE target UUID := (p->>'instance_id')::uuid; tenant TEXT := p->>'tenant_id';
DECLARE operation UUID := (p->>'operation_id')::uuid; sentinel UUID := (p->>'sentinel_id')::uuid;
DECLARE snapshot task_instances%ROWTYPE; receipt instance_tx_receipts%ROWTYPE;
DECLARE total BIGINT; version BIGINT; should_yield BOOLEAN; result JSONB;
BEGIN
    IF current_setting('orch8.writer_protocol',TRUE) IS DISTINCT FROM '1'
       OR NOT EXISTS(SELECT 1 FROM engine_release_activation WHERE singleton AND active) THEN
        RAISE EXCEPTION 'fused flat steps require active current writers';
    END IF;
    PERFORM flat_instance_lock(target,tenant);
    SELECT * INTO snapshot FROM task_instances WHERE id=target AND tenant_id=tenant FOR UPDATE;
    IF NOT FOUND THEN RETURN jsonb_build_object('status','lost'); END IF;
    SELECT * INTO receipt FROM instance_tx_receipts WHERE tenant_id=tenant AND instance_id=target AND operation_id=operation;
    IF FOUND THEN
        IF receipt.fingerprint<>p->>'fingerprint' OR receipt.result->>'phase'<>'flat_finish' THEN RAISE EXCEPTION 'flat finish operation conflict'; END IF;
        RETURN (receipt.result-'phase')||jsonb_build_object('replayed',true);
    END IF;
    IF snapshot.state<>'running' OR snapshot.claimed_at IS DISTINCT FROM (p->>'claim_token')::timestamptz
       OR snapshot.context->'runtime'->>'run_id' IS DISTINCT FROM p->>'run_id'
       OR NOT flat_instance_eligible(target,tenant) THEN RETURN jsonb_build_object('status','lost'); END IF;
    SELECT * INTO receipt FROM instance_tx_receipts WHERE tenant_id=tenant AND instance_id=target
        AND operation_id=(p->>'prepare_operation_id')::uuid;
    IF NOT FOUND OR receipt.result->>'phase'<>'flat_prepare' OR receipt.result->>'sentinel_id'<>sentinel::text
       OR (receipt.result->>'claim_token')::timestamptz IS DISTINCT FROM snapshot.claimed_at
       OR receipt.result->>'run_id' IS DISTINCT FROM p->>'run_id'
       OR receipt.result->>'block_id' IS DISTINCT FROM p->'output'->>'block_id'
       OR NOT EXISTS(SELECT 1 FROM block_outputs WHERE id=sentinel AND instance_id=target
            AND block_id=p->'output'->>'block_id' AND attempt=0 AND output_ref='__in_progress__')
       OR snapshot.context->'runtime'->>'current_step' IS DISTINCT FROM p->'output'->>'block_id'
       OR (p->'output'->>'instance_id')::uuid<>target OR (p->'output'->>'id')::uuid<>operation THEN
        RETURN jsonb_build_object('status','lost');
    END IF;
    total := COALESCE((snapshot.context->'runtime'->>'total_steps_executed')::bigint,0)+1;
    IF total>4294967295 THEN RAISE EXCEPTION 'flat step counter exhausted'; END IF;
    should_yield := (COALESCE((p->>'max_steps')::bigint,0)=0 OR total<=(p->>'max_steps')::bigint)
        AND EXISTS(SELECT 1 FROM task_instances candidate WHERE state='scheduled'
        AND (next_fire_at IS NULL OR next_fire_at<=(p->>'now')::timestamptz) AND priority>snapshot.priority
        AND NOT EXISTS(SELECT 1 FROM delegation_proxy_instances relay WHERE relay.instance_id=candidate.id)
        AND NOT EXISTS(SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=candidate.id)
        AND NOT EXISTS(SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=candidate.id AND cut.state IN ('captured','sealed')));
    INSERT INTO instance_tx_active(instance_id) VALUES(target);
    INSERT INTO block_outputs(id,instance_id,block_id,output,output_ref,output_size,attempt,created_at,output_encoding)
    VALUES(operation,target,p->'output'->>'block_id',p->'output'->'output',NULL,
        (p->'output'->>'output_size')::integer,0,(p->'output'->>'created_at')::timestamptz,p->>'output_encoding');
    DELETE FROM block_outputs WHERE id=sentinel AND instance_id=target AND output_ref='__in_progress__';
    UPDATE task_instances SET context=jsonb_set(context,'{runtime,total_steps_executed}',to_jsonb(total)),
        state=CASE WHEN should_yield THEN 'scheduled' ELSE state END,
        next_fire_at=CASE WHEN should_yield THEN (p->>'now')::timestamptz ELSE next_fire_at END,
        updated_at=clock_timestamp() WHERE id=target RETURNING mutation_version INTO version;
    PERFORM append_flat_event(target,tenant,operation,'output_saved',p->'output_event',version);
    PERFORM append_flat_event(target,tenant,operation,'context_changed',p->'context_event',version);
    PERFORM append_flat_event(target,tenant,operation,'output_removed',p->'sentinel_removed_event',version);
    IF should_yield THEN PERFORM append_flat_event(target,tenant,operation,'state_changed',p->'yield_event',version); END IF;
    result := jsonb_build_object('total_steps',total,'yielded',should_yield,'replayed',false);
    INSERT INTO instance_tx_receipts(tenant_id,instance_id,operation_id,fingerprint,result)
        VALUES(tenant,target,operation,p->>'fingerprint',result||jsonb_build_object('phase','flat_finish'));
    DELETE FROM instance_tx_active WHERE instance_id=target;
    RETURN result;
END $$;
