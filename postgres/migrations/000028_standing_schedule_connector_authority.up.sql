-- Keep ownership available during refusal even when the originating grant has gone.
CREATE VIEW public.standing_schedule_run_owners AS
SELECT run.id AS run_id, run.run_slug, run.pipeline_slug, run.status AS run_status,
    job.id AS job_id, fire.status AS fire_status, fire.trigger_revision, trigger.slug AS trigger_slug,
    trigger.id AS trigger_id, trigger.pipeline_id, run.project_environment_id,
    o.id AS organization_id, p.id AS project_id, e.id AS environment_id,
    o.slug AS organization_slug, p.slug AS project_slug, e.slug AS environment_slug,
    (trigger.enabled AND trigger.revision = fire.trigger_revision AND trigger.pipeline_slug = fire.pipeline_slug) AS current_revision,
    fire.pinned_version_hash
FROM public.pipeline_runs run
JOIN public.river_job job ON job.id = run.worker_job_id
JOIN public.project_environments pe ON (pe.id, pe.project_id) = (run.project_environment_id, run.project_id)
JOIN public.projects p ON (p.id, p.organization_id) = (pe.project_id, pe.organization_id)
JOIN public.organizations o ON o.id = pe.organization_id
JOIN public.environments e ON (e.id, e.organization_id) = (pe.environment_id, pe.organization_id)
JOIN public.pipeline_schedule_fires fire ON (fire.project_environment_id, fire.fire_slug) =
    (run.project_environment_id, run.run_slug) AND fire.pipeline_slug = run.pipeline_slug
JOIN public.pipeline_triggers trigger ON (trigger.id, trigger.project_environment_id) =
    (fire.pipeline_trigger_id, fire.project_environment_id)
JOIN public.pipeline_trigger_delegations standing ON (standing.pipeline_trigger_id, standing.trigger_revision) =
    (trigger.id, fire.trigger_revision)
WHERE pe.deleted_at IS NULL AND e.deleted_at IS NULL AND trigger.trigger_type = 'schedule'
    AND fire.status IN ('claimed', 'running') AND run.status IN ('queued', 'running')
    AND run.source_type = 'schedule' AND run.source_attempt_number = 1 AND run.source_root_run_slug = run.run_slug
    AND run.source_environment_slug = e.slug
    AND run.source_schedule_trigger_slug = trigger.slug AND run.source_schedule_trigger_revision = fire.trigger_revision
    AND run.source_schedule_scheduled_fire_at = fire.scheduled_fire_at
    AND run.source_schedule_actual_fire_at = fire.actual_fire_at
    AND job.kind = 'pipeline_schedule_fire_execution' AND job.queue = 'pipeline_schedule' AND job.state = 'running'
    AND job.args @> jsonb_build_object('organization_slug', o.slug, 'project_slug', p.slug,
        'environment_slug', e.slug, 'trigger_slug', trigger.slug, 'trigger_revision', fire.trigger_revision)
    AND COALESCE(job.args->'finalize_only', 'false'::jsonb) = 'false'::jsonb
    AND CASE WHEN pg_input_is_valid(job.args->>'scheduled_fire_at', 'timestamp with time zone')
        THEN (job.args->>'scheduled_fire_at')::timestamptz = fire.scheduled_fire_at ELSE false END;

-- A standing occurrence uses its durable origin. Queued runs and webhook replays
-- continue to use the exact access credential captured when they were admitted.
CREATE VIEW public.live_pipeline_connector_origins AS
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
    AND (owner.pinned_version_hash IS NULL OR run.pipeline_version_spec_hash = owner.pinned_version_hash)
    AND num_nonnulls(u.user_slug, m.api_key_slug) = 1;

CREATE OR REPLACE FUNCTION public.claimed_pipeline_connector_authorization(
    request_id uuid, claim_token uuid, job_id bigint, source_slug text, source_type text,
    config_digest text, credential_slug text, credential_revision timestamptz, read_only boolean,
    user_scope text, machine_scope text
) RETURNS jsonb
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH targets AS (
    SELECT origin.*, org.slug AS org_slug, project.slug AS project_slug, env.slug AS env_slug, run.pipeline_slug
    FROM public.execution_requests req
    JOIN public.execution_pipeline_connector_targets t ON t.request_id = req.id AND t.source_id = req.data_source_id
    JOIN public.live_pipeline_connector_origins origin ON (origin.job_id, origin.run_id) = (t.job_id, t.run_id)
    JOIN public.pipeline_runs run ON run.id = t.run_id
    JOIN public.projects project ON project.id = run.project_id AND project.organization_id = req.organization_id
    JOIN public.organizations org ON org.id = project.organization_id
    JOIN public.project_environments pe ON pe.id = run.project_environment_id
        AND (pe.organization_id, pe.project_id) = (org.id, project.id) AND pe.deleted_at IS NULL
    JOIN public.environments env ON (env.organization_id, env.id) = (org.id, pe.environment_id) AND env.deleted_at IS NULL
    JOIN public.pipeline_deployments deployment ON (deployment.project_id, deployment.project_environment_id, deployment.pipeline_slug) =
        (run.project_id, run.project_environment_id, run.pipeline_slug)
        AND (deployment.id = run.deployment_id OR (run.deployment_id IS NULL AND origin.related_kind = 'delivery'))
    JOIN public.data_sources source ON (source.id, source.organization_id) = (t.source_id, org.id)
    JOIN public.credentials credential ON (credential.id, credential.organization_id) = (source.credential_id, org.id)
    LEFT JOIN public.credential_oauth_grants oauth ON oauth.credential_id = credential.id
    WHERE req.id = $1 AND req.claim_token = $2 AND t.job_id = $3
        AND ((req.kind IN ('delegated_pipeline_connector','delegated_pipeline_s3_preparation') AND source.type NOT IN ('github', 'gitlab', 'bigquery'))
            OR (req.kind = 'delegated_pipeline_github_read' AND source.type = 'github'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND t.github_token_expires_at > clock_timestamp()
                AND EXISTS (SELECT 1 FROM public.github_app_installations i JOIN public.github_app_repositories r ON
                    (r.organization_id, r.installation_id) = (i.organization_id, i.id)
                    WHERE i.organization_id = source.organization_id AND i.deleted_at IS NULL AND i.suspended_at IS NULL
                        AND i.installation_id = t.github_installation_id AND i.account_id = t.github_account_id
                        AND r.removed_at IS NULL AND r.repository_id::text = source.config #>> '{repository,id}'
                        AND r.full_name = source.config #>> '{repository,full_name}'
                        AND 'https://github.com/' || r.full_name = source.config #>> '{repository,web_url}'))
            OR (req.kind = 'delegated_pipeline_gitlab_read' AND source.type = 'gitlab'
                AND credential.kind = 'oauth2_grant' AND oauth.provider = 'gitlab'
                AND oauth.access_token_expires_at > clock_timestamp()
                AND oauth.account->>'ID' ~ '^[1-9][0-9]*$' AND oauth.account->>'ID' = t.gitlab_account_id
                AND oauth.scopes && ARRAY['read_api','api']::text[]
                AND oauth.scopes && ARRAY['read_repository','write_repository']::text[])
            OR (req.kind = 'delegated_pipeline_bigquery' AND source.type = 'bigquery'
                AND source.config->>'project_id' ~ '^[a-z0-9][a-z0-9-]*$'
                AND COALESCE(source.config->>'allow_private_hosts', 'false') = 'false'
                AND COALESCE(NULLIF(source.config->>'base_url',''), 'https://bigquery.googleapis.com') = 'https://bigquery.googleapis.com'
                AND COALESCE(NULLIF(source.config->>'token_url',''), 'https://oauth2.googleapis.com/token') = 'https://oauth2.googleapis.com/token'
                AND ((credential.kind = 'static_secret' AND credential.credential_type = 'bigquery' AND t.bigquery_account_id IS NULL)
                    OR (credential.kind = 'oauth2_grant' AND oauth.provider = 'bigquery'
                        AND btrim(oauth.account->>'ID') <> '' AND oauth.account->>'ID' = t.bigquery_account_id
                        AND oauth.scopes @> ARRAY['openid','https://www.googleapis.com/auth/bigquery']::text[]
                        AND oauth.scopes && ARRAY['email','https://www.googleapis.com/auth/userinfo.email']::text[]))))
        AND req.state = 'running' AND req.cancel_requested_at IS NULL
        AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND run.status = 'running'
        AND (origin.organization_id, origin.project_id, origin.environment_id) = (org.id::text, project.id::text, env.id::text)
        AND origin.organization_slug = org.slug
        AND CASE WHEN origin.related_kind IN ('standing_create', 'standing_update')
            THEN $10 = 'standing' AND $11 = 'standing'
            ELSE origin.operation_scope_key = CASE WHEN origin.user_slug IS NOT NULL THEN $10 ELSE $11 END
        END
        AND source.slug = $4 AND source.type = $5 AND source.is_active AND source.deleted_at IS NULL
        AND source.connection_test_revision = t.connection_revision
        AND source.read_only = t.read_only AND t.read_only = $9
        AND t.config_digest = $6 AND encode(sha256(convert_to(source.config::text, 'UTF8')), 'hex') = t.config_digest
        AND (credential.id, credential.updated_at) = (t.credential_id, t.credential_revision)
        AND credential.slug = $7 AND credential.updated_at = $8 AND credential.status = 'active' AND credential.revoked_at IS NULL
        AND (credential.kind = 'static_secret' OR (credential.kind = 'oauth2_grant' AND oauth.access_token_expires_at > clock_timestamp()))
        AND (source.organization_gitlab_connection_id IS NULL OR EXISTS (
            SELECT 1 FROM public.organization_gitlab_connections connection
            WHERE (connection.organization_id, connection.id, connection.credential_id) =
                (org.id, source.organization_gitlab_connection_id, credential.id)
        ))
        AND (
            (run.deployment_resolution_digest IS NOT NULL AND EXISTS (
                SELECT 1 FROM public.pipeline_deployment_resolutions plan
                CROSS JOIN LATERAL jsonb_array_elements(convert_from(plan.materialization, 'UTF8')::jsonb->'targets') target
                WHERE (plan.project_id, plan.project_environment_id, plan.pipeline_slug, plan.digest) =
                    (run.project_id, run.project_environment_id, run.pipeline_slug, run.deployment_resolution_digest)
                    AND target->>'data_source' = source.slug
            ))
            OR (run.deployment_resolution_digest IS NULL AND EXISTS (
                SELECT 1 FROM public.data_source_bindings binding JOIN public.pipeline_specs pipeline
                    ON pipeline.id = binding.pipeline_spec_id AND pipeline.project_id = binding.project_id
                WHERE (binding.organization_id, binding.project_id, binding.project_environment_id, binding.data_source_id) =
                    (org.id, run.project_id, run.project_environment_id, source.id)
                    AND pipeline.slug = run.pipeline_slug AND pipeline.deleted_at IS NULL
            ))
        )
), resolved AS MATERIALIZED (
    SELECT t.*, requested.kind, requested.id AS expected_target, requested.family, requested.permission,
        public.authorization_facts(t.org_slug::text, COALESCE(t.user_slug, ''), COALESCE(t.key_slug, ''),
        requested.locator, requested.slug, t.project_slug::text, t.env_slug::text, '', requested.parent) AS facts
    FROM targets t
    CROSS JOIN LATERAL (VALUES
        ('pipeline', t.pipeline_target_id, 'deployed_pipelines', t.pipeline_slug::text, '', 'pipelines:*', 'pipelines:execute'),
        (t.related_kind, t.related_target_id, t.related_locator, t.related_slug, t.related_parent, 'pipeline_triggers:*', t.related_permission)
    ) requested(kind, id, locator, slug, parent, family, permission)
    WHERE requested.kind IS NOT NULL
)
SELECT jsonb_object_agg(kind, jsonb_set(facts - 'owner_slug' - 'api_key_role_slug', '{bindings}', COALESCE((
    SELECT jsonb_agg(jsonb_build_object('scope', b->'scope', 'scope_id', b->'scope_id', 'permissions', jsonb_build_array(p)))
    FROM jsonb_array_elements(facts->'bindings') b
    CROSS JOIN LATERAL jsonb_array_elements_text(b->'permissions') p
    WHERE p IN ('*:*', family, permission)
        AND (b->>'scope_id' = CASE b->>'scope' WHEN 'organization' THEN facts->>'organization_id'
            WHEN 'environment' THEN facts->>'environment_id'
            WHEN 'project' THEN facts->>'project_id' WHEN 'resource' THEN facts->>'target_id' END
            OR (b->>'scope' = 'resource' AND (facts->'ancestor_ids') ? (b->>'scope_id')))
), '[]'::jsonb))) || COALESCE(jsonb_object_agg('standing_scope', operation_scope_key)
    FILTER (WHERE kind IN ('standing_create', 'standing_update')), '{}'::jsonb) FROM resolved
WHERE facts->>'target_id' = expected_target AND facts->>'principal_id' = principal_id
    AND facts->>'organization_id' = organization_id AND facts->>'project_id' = project_id AND facts->>'environment_id' = environment_id;
$$;
REVOKE ALL ON FUNCTION public.claimed_pipeline_connector_authorization(uuid, uuid, bigint, text, text, text, text, timestamptz, boolean, text, text) FROM PUBLIC;
