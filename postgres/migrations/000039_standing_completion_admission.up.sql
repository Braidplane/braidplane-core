-- Capture the exact upstream identity for delegated admission. The native
-- authority resolver and the delegated artifact gate remain fail-closed.
CREATE FUNCTION public.capture_standing_completion_authority(
    org_id bigint, env_id bigint, captured_trigger_id bigint, captured_revision bigint,
    upstream_slug text, downstream_slug text
) RETURNS jsonb LANGUAGE sql STABLE SET search_path = pg_catalog, public AS $$
    SELECT jsonb_build_object('valid', true, 'principal_id', origin.principal_id, 'scoped', jsonb_build_object(
        'upstream', authorization_facts(o.slug, actor.user_slug, actor.key_slug, 'pipelines', upstream_slug, p.slug, '', ''),
        'trigger', authorization_facts(o.slug, actor.user_slug, actor.key_slug, 'pipeline_triggers', trigger.slug, p.slug, e.slug, ''),
        'downstream', authorization_facts(o.slug, actor.user_slug, actor.key_slug, 'deployed_pipelines', downstream_slug, p.slug, e.slug, ''),
        'downstream_read', authorization_facts(o.slug, actor.user_slug, actor.key_slug, 'pipelines', downstream_slug, p.slug, '', '')
    ))
    FROM pipeline_trigger_delegations origin
    JOIN pipeline_triggers trigger ON (trigger.id, trigger.revision) = (origin.pipeline_trigger_id, origin.trigger_revision)
    JOIN project_environments pe ON (pe.id, pe.project_id) = (trigger.project_environment_id, trigger.project_id)
    JOIN projects p ON (p.id, p.organization_id) = (pe.project_id, pe.organization_id)
    JOIN organizations o ON o.id = pe.organization_id
    JOIN environments e ON (e.id, e.organization_id) = (pe.environment_id, pe.organization_id)
    LEFT JOIN active_mcp_oauth_user_grants u
        ON (u.grant_id, u.issuer, u.audience) = (origin.user_grant_id, origin.issuer, origin.audience)
        AND u.organization_slug = o.slug AND origin.principal_id = 'member:' || u.member_id::text
        AND origin.operation_scope_key = ANY(u.operation_scope_keys)
    LEFT JOIN active_mcp_oauth_machine_clients m
        ON (m.issuer, m.audience, m.client_id) = (origin.issuer, origin.audience, origin.machine_client_id)
        AND m.organization_slug = o.slug AND origin.principal_id = 'api_key:' || m.api_key_id::text
        AND origin.operation_scope_key = ANY(m.operation_scope_keys)
    CROSS JOIN LATERAL (SELECT COALESCE(u.user_slug, '') AS user_slug, COALESCE(m.api_key_slug, '') AS key_slug) actor
    WHERE pe.organization_id = org_id AND pe.id = env_id
        AND (trigger.id, trigger.revision) = (captured_trigger_id, captured_revision)
        AND trigger.trigger_type = 'completion' AND origin.operation = 'updatePipelineTrigger'
        AND (u.grant_id IS NOT NULL OR m.client_id IS NOT NULL);
$$;

CREATE OR REPLACE FUNCTION public.snapshot_pipeline_completion_targets() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE source_run pipeline_runs%ROWTYPE;
        target_trigger pipeline_triggers%ROWTYPE;
        target_version pipeline_versions%ROWTYPE;
        deployment pipeline_deployments%ROWTYPE;
        resolution pipeline_deployment_resolutions%ROWTYPE;
        protected_target BOOLEAN;
        refusal TEXT;
        depth_value INTEGER;
        authority_value JSONB;
        trigger_configuration_value jsonb;
        standing_origin boolean;
        upstream_id bigint;
        ancestors TEXT[];
        artifact_id uuid;
        binding jsonb;
        requires_artifact boolean;
BEGIN
    SELECT run.* INTO source_run FROM pipeline_runs run
    WHERE run.project_environment_id = NEW.project_environment_id
        AND run.run_slug = NEW.final_attempt_run_slug AND run.status = NEW.status;
    IF NOT FOUND THEN RETURN NEW; END IF;
    -- Run inserts already hold foreign-key key-share locks on this row.
    SELECT e.protected INTO protected_target FROM project_environments pe
    JOIN environments e ON e.id = pe.environment_id AND e.deleted_at IS NULL
    WHERE pe.id = NEW.project_environment_id AND pe.deleted_at IS NULL
    FOR NO KEY UPDATE OF pe;
    IF NOT FOUND THEN RETURN NEW; END IF;
    SELECT parent.ancestor_pipeline_slugs || source_run.pipeline_slug::text INTO ancestors
    FROM pipeline_completion_snapshots parent
    WHERE parent.organization_id = NEW.organization_id AND parent.project_environment_id = NEW.project_environment_id
        AND parent.child_run_slug = NEW.root_run_slug;
    IF ancestors IS NULL THEN ancestors := ARRAY[source_run.pipeline_slug::text]; END IF;
    depth_value := cardinality(ancestors);
    FOR target_trigger IN SELECT pt.* FROM pipeline_triggers pt
        WHERE pt.project_environment_id = NEW.project_environment_id AND pt.trigger_type = 'completion'
            AND pt.completion_config->>'upstream_pipeline_slug' = source_run.pipeline_slug
            AND pt.completion_config->>'condition' = CASE NEW.status WHEN 'succeeded' THEN 'success' ELSE 'final_failure' END
        ORDER BY pt.id
    LOOP
        refusal := NULL;
        deployment := NULL;
        target_version := NULL;
        resolution := NULL;
        authority_value := NULL;
        artifact_id := NULL;
        trigger_configuration_value := to_jsonb(target_trigger);
        standing_origin := public.pipeline_completion_has_standing_origin(NEW.organization_id,
            NEW.project_environment_id, target_trigger.id, target_trigger.revision);
        binding := target_trigger.completion_config->'artifact_handoff';
        IF NOT target_trigger.enabled THEN refusal := 'trigger_disabled';
        ELSIF NOT (target_trigger.completion_config->>'execution_grant_enabled')::boolean THEN refusal := 'grant_revoked';
        ELSIF protected_target THEN refusal := 'protected_environment';
        ELSIF depth_value > 8 THEN refusal := 'causal_depth_exceeded';
        ELSIF target_trigger.pipeline_slug = ANY(ancestors) THEN refusal := 'ancestor_pipeline_repeated';
        ELSE
            SELECT pd.* INTO deployment FROM pipeline_deployments pd
            WHERE pd.project_environment_id = NEW.project_environment_id AND pd.pipeline_slug = target_trigger.pipeline_slug;
            IF NOT FOUND THEN refusal := 'deployment_missing';
            ELSE
                SELECT pv.* INTO target_version FROM pipeline_versions pv
                WHERE pv.project_id = target_trigger.project_id AND pv.pipeline_slug = target_trigger.pipeline_slug
                    AND pv.id = CASE target_trigger.version_policy WHEN 'pinned' THEN target_trigger.pinned_pipeline_version_id ELSE deployment.current_version_id END;
                IF NOT FOUND THEN refusal := 'selected_version_missing';
                ELSE
                    -- A pinned version requires its own persisted materialization;
                    -- it cannot borrow a different version's current resolution.
                    SELECT dr.* INTO resolution FROM pipeline_deployment_resolutions dr
                    JOIN pipeline_compiled_plans cp ON cp.project_id = dr.project_id
                        AND cp.pipeline_slug = dr.pipeline_slug AND cp.digest = dr.compiled_digest
                    WHERE dr.project_environment_id = NEW.project_environment_id AND dr.pipeline_slug = target_trigger.pipeline_slug
                        AND cp.authored_spec_hash = target_version.spec_hash
                        AND (target_trigger.version_policy = 'pinned' OR dr.digest = deployment.current_resolution_digest)
                    ORDER BY dr.created_at DESC, dr.id DESC LIMIT 1;
                    IF NOT FOUND THEN refusal := 'execution_context_missing'; END IF;
                END IF;
            END IF;
        END IF;
        IF refusal IS NULL THEN
            IF standing_origin THEN
                SELECT spec.id INTO upstream_id FROM pipeline_specs spec
                WHERE spec.project_id = source_run.project_id AND spec.slug = source_run.pipeline_slug
                    AND spec.deleted_at IS NULL;
                IF NOT FOUND THEN refusal := 'pipeline_missing';
                ELSE
                    trigger_configuration_value := trigger_configuration_value ||
                        jsonb_build_object('standing_upstream_pipeline_id', upstream_id);
                    authority_value := public.capture_standing_completion_authority(NEW.organization_id,
                        NEW.project_environment_id, target_trigger.id, target_trigger.revision,
                        source_run.pipeline_slug, target_trigger.pipeline_slug);
                    IF authority_value IS NULL THEN refusal := 'authority_revoked'; END IF;
                END IF;
            ELSE
                authority_value := pipeline_completion_scoped_authority(NEW.organization_id,
                    NEW.project_environment_id, trigger_configuration_value, false);
                IF NOT COALESCE((authority_value->>'valid')::boolean, false) THEN refusal := 'authority_revoked'; END IF;
            END IF;
        END IF;
        IF refusal IS NULL THEN
            SELECT EXISTS (
                SELECT 1 FROM jsonb_array_elements(CASE WHEN jsonb_typeof(target_version.spec_jsonb->'steps') = 'array'
                    THEN target_version.spec_jsonb->'steps' ELSE '[]'::jsonb END) AS step
                WHERE step->'query'->'artifact_input' = 'true'::jsonb
            ) INTO requires_artifact;

            -- A legacy edit can discard the binding. The selected spec still
            -- prevents an ordinary trigger from releasing an artifact consumer.
            IF requires_artifact OR binding IS NOT NULL THEN
                IF standing_origin THEN
                    refusal := 'authority_revoked';
                ELSIF NOT public.pipeline_artifact_handoffs_active() THEN
                    refusal := 'artifact_disabled';
                ELSIF NOT requires_artifact OR jsonb_typeof(binding) IS DISTINCT FROM 'object'
                      OR target_trigger.version_policy <> 'pinned' OR NEW.status <> 'succeeded'
                      OR NOT EXISTS (
                          SELECT 1 FROM jsonb_array_elements(target_version.spec_jsonb->'steps') AS step
                          WHERE step->'query'->'artifact_input' = 'true'::jsonb
                            AND step->>'slug' = binding->>'downstream_query_step_slug'
                      ) THEN
                    refusal := 'artifact_binding_refused';
                ELSE
                    SELECT receipt.id INTO artifact_id
                    FROM pipeline_artifact_deliveries receipt
                    JOIN pipeline_sink_effects effect ON
                        (effect.project_environment_id, effect.run_slug, effect.sink_step_slug, effect.idempotency_key) =
                        (receipt.project_environment_id, receipt.producer_attempt_slug, receipt.sink_step_slug, receipt.effect_key)
                    WHERE receipt.organization_id = NEW.organization_id
                        AND receipt.project_environment_id = NEW.project_environment_id
                        AND receipt.producer_attempt_slug = source_run.run_slug
                        AND receipt.sink_step_slug = binding->>'upstream_sink_step_slug'
                        AND receipt.producer_version_id = source_run.pipeline_version_id
                        AND receipt.deployment_id = source_run.deployment_id
                        AND receipt.deployment_resolution_digest = source_run.deployment_resolution_digest
                        AND receipt.confirmed_at IS NOT NULL AND effect.state = 'succeeded';
                    IF NOT FOUND THEN refusal := 'artifact_not_delivered'; END IF;
                END IF;
            END IF;
        END IF;
        INSERT INTO pipeline_completion_snapshots (
            organization_id, project_environment_id, closure_id, trigger_id, trigger_revision, trigger_slug,
            root_run_slug, final_attempt_run_slug, downstream_pipeline_slug,
            selected_version_id, selected_version_hash, selected_deployment_revision, selected_deployment_id, ancestor_pipeline_slugs,
            selected_resolution_digest, selected_materialization, trigger_configuration, closure_authority,
            causal_depth, state, decision_reason, completed_at, artifact_delivery_id
        ) VALUES (
            NEW.organization_id, NEW.project_environment_id, NEW.id, target_trigger.id, target_trigger.revision, target_trigger.slug,
            NEW.root_run_slug, NEW.final_attempt_run_slug, target_trigger.pipeline_slug,
            target_version.id, target_version.spec_hash, deployment.revision, deployment.id, ancestors,
            resolution.digest, resolution.materialization, trigger_configuration_value, authority_value,
            depth_value, CASE WHEN refusal IS NULL THEN 'pending' ELSE 'refused' END, refusal,
            CASE WHEN refusal IS NULL THEN NULL ELSE CURRENT_TIMESTAMP END, artifact_id
        ) ON CONFLICT (organization_id, closure_id, trigger_id, trigger_revision) DO NOTHING;
    END LOOP;
    RETURN NEW;
END;
$$;

-- The worker and connector dispatcher use the same immutable ownership evidence.
CREATE VIEW public.standing_completion_job_bindings WITH (security_invoker = true) AS
SELECT job.id AS job_id, run.id AS run_id, snapshot.id AS snapshot_id, job.args AS execution_args
FROM river_job job
JOIN pipeline_runs run ON run.worker_job_id = job.id
JOIN project_environments pe ON (pe.id, pe.project_id) = (run.project_environment_id, run.project_id)
JOIN projects p ON (p.id, p.organization_id) = (pe.project_id, pe.organization_id)
JOIN organizations o ON o.id = pe.organization_id
JOIN environments e ON (e.id, e.organization_id) = (pe.environment_id, pe.organization_id)
JOIN pipeline_completion_snapshots snapshot ON (snapshot.organization_id, snapshot.project_environment_id, snapshot.child_run_slug) =
    (o.id, pe.id, run.source_root_run_slug)
WHERE job.kind = 'pipeline_run_execution'
    AND job.queue = 'pipeline_run_completion_standing_v1' AND job.max_attempts = 1
    AND job.args @> jsonb_build_object('standing_completion', true, 'completion_snapshot_id', snapshot.id)
    AND COALESCE(job.args->'delegated', 'false'::jsonb) = 'false'::jsonb
    AND (o.slug, p.slug, e.slug, run.pipeline_slug, run.run_slug) =
        (job.args->>'organization_slug', job.args->>'project_slug', job.args->>'environment_slug',
            job.args->>'pipeline_slug', job.args->>'run_slug')
    AND run.source_type = 'completion' AND run.status IN ('queued', 'running')
    AND snapshot.state = 'accepted' AND snapshot.artifact_delivery_id IS NULL
    AND snapshot.trigger_configuration->'standing_delegated' = 'true'::jsonb
    AND (run.pipeline_slug, run.pipeline_version_id, run.pipeline_version_spec_hash,
        run.deployment_id, run.deployment_revision, run.deployment_resolution_digest) =
        (snapshot.downstream_pipeline_slug, snapshot.selected_version_id, snapshot.selected_version_hash,
            snapshot.selected_deployment_id, snapshot.selected_deployment_revision, snapshot.selected_resolution_digest)
    AND (
        (run.source_attempt_number = 1 AND run.run_slug = snapshot.child_run_slug AND snapshot.execution_args = job.args)
        OR (run.source_attempt_number > 1 AND EXISTS (
            SELECT 1 FROM pipeline_trigger_retry_attempts retry
            WHERE (retry.project_environment_id, retry.root_run_slug, retry.run_slug, retry.attempt_number, retry.retry_of_run_slug) =
                (run.project_environment_id, run.source_root_run_slug, run.run_slug, run.source_attempt_number, run.source_retry_of_run_slug)
                AND retry.source_type = 'completion' AND retry.completion_execution_args = job.args
        ))
    );
REVOKE ALL ON public.standing_completion_job_bindings FROM PUBLIC;

CREATE VIEW public.owned_standing_completion_attempts WITH (security_invoker = true) AS
SELECT binding.* FROM public.standing_completion_job_bindings binding
JOIN public.river_job job ON job.id = binding.job_id
WHERE job.state = 'running' AND NOT (job.metadata ? 'cancel_attempted_at');
REVOKE ALL ON public.owned_standing_completion_attempts FROM PUBLIC;

-- Keep explicit cancellation evidence until reconciliation makes the run terminal.
CREATE FUNCTION public.preserve_cancelled_standing_completion_job() RETURNS trigger
    LANGUAGE plpgsql SET search_path = pg_catalog, public
    AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.standing_completion_job_bindings WHERE job_id = OLD.id) THEN
        RETURN NULL;
    END IF;
    RETURN OLD;
END;
$$;

CREATE TRIGGER preserve_cancelled_standing_completion_job
    BEFORE DELETE ON public.river_job FOR EACH ROW
    WHEN (OLD.queue = 'pipeline_run_completion_standing_v1' AND OLD.state = 'cancelled' AND OLD.metadata ? 'cancel_attempted_at')
    EXECUTE FUNCTION public.preserve_cancelled_standing_completion_job();
