-- Retain the immutable resolution selected when a pinned schedule is enabled.
-- The delegation marker must survive removal of the deployment or OAuth origin.
ALTER TABLE pipeline_trigger_delegations
    ADD COLUMN pinned_deployment_id bigint,
    ADD COLUMN pinned_deployment_revision bigint,
    ADD COLUMN pinned_resolution_digest text,
    ADD CONSTRAINT standing_schedule_pin_complete CHECK (
        num_nonnulls(pinned_deployment_id, pinned_deployment_revision, pinned_resolution_digest) = 0
        OR (num_nonnulls(pinned_deployment_id, pinned_deployment_revision, pinned_resolution_digest) = 3
            AND pinned_deployment_id > 0 AND pinned_deployment_revision > 0
            AND pinned_resolution_digest ~ '^sha256:[0-9a-f]{64}$')
    );

-- Provider claims must use the exact capture even if another resolution has the same version.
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
    AND num_nonnulls(u.user_slug, m.api_key_slug) = 1;
