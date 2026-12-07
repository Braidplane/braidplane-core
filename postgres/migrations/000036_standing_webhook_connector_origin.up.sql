-- A standing webhook provider request is owned by its exact active delivery attempt and worker.
CREATE OR REPLACE VIEW public.live_pipeline_connector_origins AS
SELECT attempt.run_id, attempt.job_id, attempt.pipeline_target_id,
    q.organization_id, q.project_id, q.environment_id, q.principal_id, q.operation_scope_key,
    u.user_slug::text, m.api_key_slug::text AS key_slug,
    COALESCE(u.organization_slug, m.organization_slug)::text AS organization_slug,
    CASE WHEN attempt.delivery_slug IS NOT NULL THEN 'delivery' END::text AS related_kind,
    q.target_id AS related_target_id, 'webhook_deliveries'::text AS related_locator,
    attempt.delivery_slug AS related_slug, attempt.trigger_slug AS related_parent,
    'pipeline_triggers:update'::text AS related_permission
FROM public.delegated_pipeline_connector_attempts attempt
JOIN public.queued_delegated_authorizations q ON q.job_id = attempt.job_id
JOIN public.mcp_oauth_credentials access ON (access.grant_id, access.credential_hash) = (q.grant_id, q.credential_hash)
LEFT JOIN public.active_mcp_oauth_user_grants u ON (u.grant_id, u.issuer, u.audience) = (q.grant_id, q.issuer, q.audience)
    AND q.principal_id = 'member:' || u.member_id::text AND q.operation_scope_key = ANY(u.operation_scope_keys)
LEFT JOIN public.active_mcp_oauth_machine_grants m ON (m.grant_id, m.issuer, m.audience) = (q.grant_id, q.issuer, q.audience)
    AND q.principal_id = 'api_key:' || m.api_key_id::text AND q.operation_scope_key = ANY(m.operation_scope_keys)
WHERE access.kind = 'access' AND access.expires_at > clock_timestamp()
    AND num_nonnulls(u.user_slug, m.api_key_slug) = 1
UNION ALL
SELECT owner.run_id, owner.job_id, 'pipelines:' || owner.pipeline_id::text,
    owner.organization_id::text, owner.project_id::text, owner.environment_id::text,
    d.principal_id, d.operation_scope_key, u.user_slug::text, m.api_key_slug::text, owner.organization_slug::text,
    CASE d.operation WHEN 'createPipelineTrigger' THEN 'standing_create' ELSE 'standing_update' END,
    CASE d.operation WHEN 'createPipelineTrigger' THEN 'project_environments:' || owner.project_environment_id::text
        ELSE 'pipeline_triggers:' || owner.trigger_id::text END,
    CASE d.operation WHEN 'createPipelineTrigger' THEN 'project_environments' ELSE 'pipeline_triggers' END,
    CASE d.operation WHEN 'createPipelineTrigger' THEN '' ELSE owner.trigger_slug::text END,
    '',
    CASE d.operation WHEN 'createPipelineTrigger' THEN 'pipeline_triggers:create' ELSE 'pipeline_triggers:update' END
FROM public.standing_schedule_run_owners owner
JOIN public.pipeline_runs run ON run.id = owner.run_id
JOIN public.pipeline_trigger_delegations d ON (d.pipeline_trigger_id, d.trigger_revision) = (owner.trigger_id, owner.trigger_revision)
LEFT JOIN public.active_mcp_oauth_user_grants u ON (u.grant_id, u.issuer, u.audience) = (d.user_grant_id, d.issuer, d.audience)
    AND u.organization_slug = owner.organization_slug AND d.principal_id = 'member:' || u.member_id::text
    AND d.operation_scope_key = ANY(u.operation_scope_keys)
LEFT JOIN public.active_mcp_oauth_machine_clients m ON (m.issuer, m.audience, m.client_id) = (d.issuer, d.audience, d.machine_client_id)
    AND m.organization_slug = owner.organization_slug AND d.principal_id = 'api_key:' || m.api_key_id::text
    AND d.operation_scope_key = ANY(m.operation_scope_keys)
WHERE owner.run_status = 'running' AND owner.fire_status = 'running' AND owner.current_revision
    AND run.deployment_id IS NOT NULL AND run.deployment_resolution_digest IS NOT NULL
    AND run.pipeline_version_spec_hash IS NOT NULL
    AND (owner.pinned_version_hash IS NULL OR (
        run.pipeline_version_spec_hash = owner.pinned_version_hash
        AND (run.deployment_id, run.deployment_revision, run.deployment_resolution_digest) =
            (d.pinned_deployment_id, d.pinned_deployment_revision, d.pinned_resolution_digest)
    ))
    AND num_nonnulls(u.user_slug, m.api_key_slug) = 1
UNION ALL
SELECT run.id, job.id, 'pipelines:' || trigger.pipeline_id::text,
    org.id::text, project.id::text, env.id::text,
    origin.principal_id, origin.operation_scope_key, user_grant.user_slug::text, machine.api_key_slug::text, org.slug::text,
    CASE origin.operation WHEN 'createPipelineTrigger' THEN 'standing_create' ELSE 'standing_update' END,
    CASE origin.operation WHEN 'createPipelineTrigger' THEN 'project_environments:' || pe.id::text
        ELSE 'pipeline_triggers:' || trigger.id::text END,
    CASE origin.operation WHEN 'createPipelineTrigger' THEN 'project_environments' ELSE 'pipeline_triggers' END,
    CASE origin.operation WHEN 'createPipelineTrigger' THEN '' ELSE trigger.slug::text END,
    '',
    CASE origin.operation WHEN 'createPipelineTrigger' THEN 'pipeline_triggers:create' ELSE 'pipeline_triggers:update' END
FROM public.pipeline_webhook_deliveries delivery
JOIN public.pipeline_triggers trigger ON (trigger.id, trigger.project_environment_id, trigger.project_id) =
    (delivery.pipeline_trigger_id, delivery.project_environment_id, delivery.project_id)
JOIN public.pipeline_trigger_delegations origin ON (origin.pipeline_trigger_id, origin.trigger_revision) =
    (trigger.id, delivery.trigger_revision)
JOIN public.pipeline_runs run ON (run.source_webhook_delivery_id, run.project_environment_id, run.project_id, run.pipeline_slug) =
    (delivery.id, delivery.project_environment_id, delivery.project_id, delivery.pipeline_slug)
JOIN public.river_job job ON job.id = run.worker_job_id
JOIN public.project_environments pe ON (pe.id, pe.project_id, pe.organization_id) =
    (delivery.project_environment_id, delivery.project_id, delivery.organization_id)
JOIN public.projects project ON (project.id, project.organization_id) = (pe.project_id, pe.organization_id)
JOIN public.organizations org ON org.id = pe.organization_id
JOIN public.environments env ON (env.id, env.organization_id) = (pe.environment_id, org.id)
JOIN public.pipeline_versions version ON (version.id, version.project_id, version.pipeline_slug, version.spec_hash) =
    (run.pipeline_version_id, project.id, run.pipeline_slug, run.pipeline_version_spec_hash)
JOIN public.pipeline_deployment_resolutions resolution ON (resolution.project_environment_id, resolution.project_id, resolution.pipeline_slug, resolution.digest) =
    (pe.id, project.id, run.pipeline_slug, run.deployment_resolution_digest)
JOIN public.pipeline_compiled_plans compiled ON (compiled.project_id, compiled.pipeline_slug, compiled.digest, compiled.authored_spec_hash) =
    (project.id, run.pipeline_slug, resolution.compiled_digest, run.pipeline_version_spec_hash)
LEFT JOIN public.active_mcp_oauth_user_grants user_grant ON (user_grant.grant_id, user_grant.issuer, user_grant.audience) =
    (origin.user_grant_id, origin.issuer, origin.audience)
    AND user_grant.organization_slug = org.slug AND origin.principal_id = 'member:' || user_grant.member_id::text
    AND origin.operation_scope_key = ANY(user_grant.operation_scope_keys)
LEFT JOIN public.active_mcp_oauth_machine_clients machine ON (machine.issuer, machine.audience, machine.client_id) =
    (origin.issuer, origin.audience, origin.machine_client_id)
    AND machine.organization_slug = org.slug AND origin.principal_id = 'api_key:' || machine.api_key_id::text
    AND origin.operation_scope_key = ANY(machine.operation_scope_keys)
WHERE pe.deleted_at IS NULL AND env.deleted_at IS NULL AND NOT env.protected
    AND trigger.trigger_type = 'webhook' AND trigger.enabled AND trigger.disabled_at IS NULL
    AND (trigger.receiver_id, trigger.revision, trigger.pipeline_slug) =
        (delivery.receiver_id, delivery.trigger_revision, delivery.pipeline_slug)
    AND delivery.status = 'running' AND delivery.delegated_replay_job_id IS NULL
    AND delivery.encrypted_envelope IS NOT NULL AND delivery.envelope_expires_at > clock_timestamp()
    AND run.status = 'running' AND run.source_type = 'webhook'
    AND run.source_environment_slug = env.slug
    AND (run.source_root_run_slug, run.source_attempt_number) = (delivery.run_slug, delivery.attempt_number)
    AND run.run_slug = CASE WHEN delivery.attempt_number = 1 THEN delivery.run_slug
        ELSE delivery.run_slug || '-retry-' || delivery.attempt_number::text END
    AND run.deployment_id > 0 AND run.deployment_revision > 0
    AND (delivery.pinned_version_hash IS NULL OR (
        run.pipeline_version_spec_hash = delivery.pinned_version_hash
        AND (run.deployment_id, run.deployment_revision, run.deployment_resolution_digest) =
            (origin.pinned_deployment_id, origin.pinned_deployment_revision, origin.pinned_resolution_digest)
    ))
    AND ((delivery.attempt_number = 1 AND run.source_retry_of_run_slug IS NULL) OR (
        delivery.attempt_number > 1 AND delivery.pipeline_version_spec_hash = run.pipeline_version_spec_hash
        AND delivery.retry_enabled AND delivery.attempt_number <= delivery.retry_max_attempts
        AND (delivery.retry_max_elapsed_seconds IS NULL OR
            delivery.received_at + make_interval(secs => delivery.retry_max_elapsed_seconds) > clock_timestamp())
        AND EXISTS (
            SELECT 1 FROM public.pipeline_runs previous
            WHERE previous.source_webhook_delivery_id = delivery.id AND previous.source_type = 'webhook'
                AND previous.source_attempt_number = delivery.attempt_number - 1 AND previous.status = 'failed'
                AND (previous.project_id, previous.project_environment_id, previous.pipeline_slug,
                    previous.source_root_run_slug, previous.run_slug) =
                    (project.id, pe.id, run.pipeline_slug, delivery.run_slug, run.source_retry_of_run_slug)
                AND (previous.pipeline_version_id, previous.pipeline_version_spec_hash,
                    previous.deployment_id, previous.deployment_revision, previous.deployment_resolution_digest) =
                    (run.pipeline_version_id, run.pipeline_version_spec_hash,
                    run.deployment_id, run.deployment_revision, run.deployment_resolution_digest)
                AND COALESCE(previous.timeline #> '{failure,outcome_uncertain}', 'false'::jsonb) = 'false'::jsonb
                AND COALESCE(previous.timeline #> '{failure,automatic_retry_prohibited}', 'false'::jsonb) = 'false'::jsonb
        )
    ))
    AND job.kind = 'pipeline_webhook_delivery' AND job.queue = 'pipeline_webhook_standing' AND job.state = 'running'
    AND job.args @> jsonb_build_object('receiver_id', delivery.receiver_id, 'delivery_id', delivery.delivery_id,
        'run_attempt', delivery.attempt_number, 'standing', true)
    AND COALESCE(job.args->'delegated', 'false'::jsonb) = 'false'::jsonb
    AND COALESCE(job.args->'finalize_only', 'false'::jsonb) = 'false'::jsonb
    AND COALESCE(job.args->'cleanup', 'false'::jsonb) = 'false'::jsonb
    AND num_nonnulls(user_grant.user_slug, machine.api_key_slug) = 1
    AND ((run.source_actor_type = 'user' AND run.source_actor_slug = user_grant.user_slug)
        OR (run.source_actor_type = 'api_key' AND run.source_actor_slug = machine.api_key_slug));
