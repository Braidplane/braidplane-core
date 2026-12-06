-- Share exact retry ownership and the retained capture between worker and connector authorization.
CREATE VIEW public.standing_schedule_retry_owners AS
SELECT run.id AS run_id, run.run_slug, run.pipeline_slug, run.status AS run_status,
    job.id AS job_id, attempt.attempt_slug, attempt.status AS attempt_status, attempt.trigger_revision,
    trigger.id AS trigger_id, trigger.slug AS trigger_slug, trigger.pipeline_id, pe.id AS project_environment_id,
    o.id AS organization_id, p.id AS project_id, e.id AS environment_id,
    o.slug AS organization_slug, p.slug AS project_slug, e.slug AS environment_slug,
    (trigger.enabled AND trigger.revision = attempt.trigger_revision AND trigger.pipeline_slug = attempt.pipeline_slug) AS current_revision,
    root_run.deployment_id, root_run.deployment_revision, root_run.deployment_resolution_digest,
    root_run.pipeline_version_id, root_run.pipeline_version_spec_hash
FROM public.pipeline_trigger_retry_attempts attempt
JOIN public.pipeline_runs run ON (run.project_environment_id, run.run_slug) =
    (attempt.project_environment_id, attempt.run_slug) AND run.pipeline_slug = attempt.pipeline_slug
JOIN public.river_job job ON job.id = run.worker_job_id
JOIN public.project_environments pe ON (pe.id, pe.project_id) = (run.project_environment_id, run.project_id)
JOIN public.projects p ON (p.id, p.organization_id) = (pe.project_id, pe.organization_id)
JOIN public.organizations o ON o.id = pe.organization_id
JOIN public.environments e ON (e.id, e.organization_id) = (pe.environment_id, pe.organization_id)
JOIN public.pipeline_triggers trigger ON (trigger.id, trigger.project_environment_id) =
    (attempt.pipeline_trigger_id, attempt.project_environment_id)
JOIN public.pipeline_trigger_delegations standing ON (standing.pipeline_trigger_id, standing.trigger_revision) =
    (trigger.id, attempt.trigger_revision)
LEFT JOIN public.pipeline_schedule_fires fire ON (fire.pipeline_trigger_id, fire.project_environment_id) =
    (trigger.id, attempt.project_environment_id)
    AND fire.fire_slug = attempt.root_run_slug AND fire.run_slug = attempt.root_run_slug
    AND fire.pipeline_slug = attempt.pipeline_slug AND fire.trigger_revision = attempt.trigger_revision
    AND fire.status = 'failed'
    AND (fire.version_policy, fire.pinned_version_hash) IS NOT DISTINCT FROM (attempt.version_policy, attempt.pinned_version_hash)
    AND (fire.scheduled_fire_at, fire.actual_fire_at) =
        (attempt.source_schedule_scheduled_fire_at, attempt.source_schedule_actual_fire_at)
LEFT JOIN public.pipeline_runs root_run ON (root_run.project_environment_id, root_run.project_id) = (pe.id, p.id)
    AND root_run.run_slug = fire.run_slug AND root_run.pipeline_slug = fire.pipeline_slug
    AND root_run.status = 'failed' AND root_run.source_type = 'schedule' AND root_run.source_attempt_number = 1
    AND root_run.source_root_run_slug = root_run.run_slug AND root_run.source_retry_of_run_slug IS NULL
    AND root_run.source_environment_slug = e.slug
    AND (root_run.source_schedule_trigger_slug, root_run.source_schedule_trigger_revision) = (trigger.slug, fire.trigger_revision)
    AND (root_run.source_schedule_scheduled_fire_at, root_run.source_schedule_actual_fire_at) = (fire.scheduled_fire_at, fire.actual_fire_at)
    AND root_run.pipeline_version_spec_hash = attempt.pipeline_version_spec_hash
    AND root_run.deployment_id > 0 AND root_run.deployment_revision > 0
    AND root_run.deployment_resolution_digest ~ '^sha256:[0-9a-f]{64}$'
    AND COALESCE(root_run.timeline #> '{failure,outcome_uncertain}', 'false'::jsonb) = 'false'::jsonb
    AND (fire.pinned_version_hash IS NULL OR (
        fire.pinned_version_hash = root_run.pipeline_version_spec_hash
        AND (root_run.deployment_id, root_run.deployment_revision, root_run.deployment_resolution_digest) =
            (standing.pinned_deployment_id, standing.pinned_deployment_revision, standing.pinned_resolution_digest)
    ))
    AND (run.pipeline_version_spec_hash IS NULL OR run.pipeline_version_spec_hash = root_run.pipeline_version_spec_hash)
    AND (num_nonnulls(run.deployment_id, run.deployment_revision, run.deployment_resolution_digest) = 0 OR
        (run.deployment_id, run.deployment_revision, run.deployment_resolution_digest) =
        (root_run.deployment_id, root_run.deployment_revision, root_run.deployment_resolution_digest))
    AND EXISTS (
        SELECT 1 FROM public.pipeline_runs previous
        WHERE (previous.project_environment_id, previous.project_id) = (pe.id, p.id)
            AND previous.run_slug = attempt.retry_of_run_slug AND previous.pipeline_slug = attempt.pipeline_slug
            AND previous.status = 'failed' AND previous.source_type = 'schedule'
            AND previous.source_attempt_number = attempt.attempt_number - 1
            AND previous.source_root_run_slug = root_run.run_slug AND previous.source_environment_slug = e.slug
            AND (previous.source_schedule_trigger_slug, previous.source_schedule_trigger_revision) =
                (trigger.slug, fire.trigger_revision)
            AND (previous.source_schedule_scheduled_fire_at, previous.source_schedule_actual_fire_at) =
                (fire.scheduled_fire_at, fire.actual_fire_at)
            AND (previous.pipeline_version_id, previous.pipeline_version_spec_hash) =
                (root_run.pipeline_version_id, root_run.pipeline_version_spec_hash)
            AND (previous.deployment_id, previous.deployment_revision, previous.deployment_resolution_digest) =
                (root_run.deployment_id, root_run.deployment_revision, root_run.deployment_resolution_digest)
            AND COALESCE(previous.timeline #> '{failure,outcome_uncertain}', 'false'::jsonb) = 'false'::jsonb
    )
WHERE pe.deleted_at IS NULL AND e.deleted_at IS NULL AND trigger.trigger_type = 'schedule'
    AND attempt.status IN ('queued', 'running') AND attempt.source_type = 'schedule' AND attempt.attempt_number > 1
    AND run.status IN ('queued', 'running') AND run.source_type = 'schedule' AND run.source_environment_slug = e.slug
    AND (run.source_attempt_number, run.source_root_run_slug, run.source_retry_of_run_slug) =
        (attempt.attempt_number, attempt.root_run_slug, attempt.retry_of_run_slug)
    AND run.source_schedule_trigger_slug = trigger.slug AND run.source_schedule_trigger_revision = attempt.trigger_revision
    AND run.source_schedule_scheduled_fire_at = attempt.source_schedule_scheduled_fire_at
    AND run.source_schedule_actual_fire_at = attempt.source_schedule_actual_fire_at
    AND job.kind = 'pipeline_trigger_retry_execution' AND job.queue = 'pipeline_retry' AND job.state = 'running'
    AND job.args @> jsonb_build_object('organization_slug', o.slug, 'project_slug', p.slug,
        'environment_slug', e.slug, 'retry_attempt_slug', attempt.attempt_slug)
    AND COALESCE(job.args->'finalize_only', 'false'::jsonb) = 'false'::jsonb;
REVOKE ALL ON public.standing_schedule_retry_owners FROM PUBLIC;

-- Credential claims require the exact capture to be materialized on the running attempt.
CREATE OR REPLACE VIEW public.live_pipeline_connector_origins AS
WITH standing_owners AS (
    SELECT owner.run_id, owner.job_id, owner.pipeline_id, owner.trigger_id, owner.trigger_revision,
        owner.project_environment_id, owner.organization_id, owner.project_id, owner.environment_id,
        owner.trigger_slug, owner.organization_slug
    FROM public.standing_schedule_run_owners owner
    JOIN public.pipeline_runs run ON run.id = owner.run_id
    JOIN public.pipeline_trigger_delegations d
        ON (d.pipeline_trigger_id, d.trigger_revision) = (owner.trigger_id, owner.trigger_revision)
    WHERE owner.run_status = 'running' AND owner.fire_status = 'running' AND owner.current_revision
        AND run.deployment_id IS NOT NULL AND run.deployment_resolution_digest IS NOT NULL
        AND run.pipeline_version_spec_hash IS NOT NULL
        AND (owner.pinned_version_hash IS NULL OR (
            run.pipeline_version_spec_hash = owner.pinned_version_hash
            AND (run.deployment_id, run.deployment_revision, run.deployment_resolution_digest) =
                (d.pinned_deployment_id, d.pinned_deployment_revision, d.pinned_resolution_digest)
        ))
    UNION ALL
    SELECT owner.run_id, owner.job_id, owner.pipeline_id, owner.trigger_id, owner.trigger_revision,
        owner.project_environment_id, owner.organization_id, owner.project_id, owner.environment_id,
        owner.trigger_slug, owner.organization_slug
    FROM public.standing_schedule_retry_owners owner
    JOIN public.pipeline_runs run ON run.id = owner.run_id
    WHERE owner.run_status = 'running' AND owner.attempt_status = 'running' AND owner.current_revision
        AND (run.pipeline_version_id, run.pipeline_version_spec_hash) =
            (owner.pipeline_version_id, owner.pipeline_version_spec_hash)
        AND (run.deployment_id, run.deployment_revision, run.deployment_resolution_digest) =
            (owner.deployment_id, owner.deployment_revision, owner.deployment_resolution_digest)
)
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
FROM standing_owners owner
JOIN public.pipeline_trigger_delegations d ON (d.pipeline_trigger_id, d.trigger_revision) = (owner.trigger_id, owner.trigger_revision)
LEFT JOIN public.active_mcp_oauth_user_grants u ON (u.grant_id, u.issuer, u.audience) = (d.user_grant_id, d.issuer, d.audience)
    AND u.organization_slug = owner.organization_slug AND d.principal_id = 'member:' || u.member_id::text
    AND d.operation_scope_key = ANY(u.operation_scope_keys)
LEFT JOIN public.active_mcp_oauth_machine_clients m ON (m.issuer, m.audience, m.client_id) = (d.issuer, d.audience, d.machine_client_id)
    AND m.organization_slug = owner.organization_slug AND d.principal_id = 'api_key:' || m.api_key_id::text
    AND d.operation_scope_key = ANY(m.operation_scope_keys)
WHERE num_nonnulls(u.user_slug, m.api_key_slug) = 1;
