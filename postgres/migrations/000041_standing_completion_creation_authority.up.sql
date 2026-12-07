-- Completion revisions activated at creation retain their environment create and update authority.
CREATE OR REPLACE FUNCTION public.capture_standing_completion_authority(
    org_id bigint, env_id bigint, captured_trigger_id bigint, captured_revision bigint,
    upstream_slug text, downstream_slug text
) RETURNS jsonb LANGUAGE sql STABLE SET search_path = pg_catalog, public AS $$
    SELECT jsonb_build_object('valid', true, 'principal_id', origin.principal_id, 'scoped', jsonb_build_object(
        'upstream', authorization_facts(o.slug, actor.user_slug, actor.key_slug, 'pipelines', upstream_slug, p.slug, '', ''),
        'trigger', authorization_facts(o.slug, actor.user_slug, actor.key_slug,
            CASE origin.operation WHEN 'createPipelineTrigger' THEN 'project_environments' ELSE 'pipeline_triggers' END,
            CASE origin.operation WHEN 'createPipelineTrigger' THEN '' ELSE trigger.slug END, p.slug, e.slug, ''),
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
        AND trigger.trigger_type = 'completion' AND origin.operation IN ('createPipelineTrigger', 'updatePipelineTrigger')
        AND (u.grant_id IS NOT NULL OR m.client_id IS NOT NULL);
$$;

-- Preserve the exact completion worker and provider-claim checks for both standing operations.
CREATE OR REPLACE FUNCTION public.pipeline_connector_origins_for_run(requested_job_id bigint, requested_run_id bigint)
RETURNS SETOF public.live_pipeline_connector_origins
LANGUAGE plpgsql ROWS 1 SET search_path = pg_catalog, public AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.river_job job WHERE job.id = requested_job_id
        AND job.queue = 'pipeline_run_completion_standing_v1') THEN
        RETURN QUERY
        SELECT attempt.run_id, attempt.job_id, 'pipelines:' || trigger.pipeline_id::text,
            org.id::text, project.id::text, env.id::text,
            origin.principal_id, origin.operation_scope_key, user_grant.user_slug::text, machine.api_key_slug::text, org.slug::text,
            'standing_completion'::text,
            CASE origin.operation WHEN 'createPipelineTrigger' THEN 'project_environments:' || pe.id::text
                ELSE 'pipeline_triggers:' || trigger.id::text END,
            CASE origin.operation WHEN 'createPipelineTrigger' THEN 'project_environments' ELSE 'pipeline_triggers' END,
            CASE origin.operation WHEN 'createPipelineTrigger' THEN '' ELSE trigger.slug::text END, ''::text,
            CASE origin.operation WHEN 'createPipelineTrigger' THEN 'pipeline_triggers:create' ELSE 'pipeline_triggers:update' END
        FROM public.owned_standing_completion_attempts attempt
        JOIN public.pipeline_runs run ON run.id = attempt.run_id
        JOIN public.pipeline_completion_snapshots snapshot ON snapshot.id = attempt.snapshot_id
        JOIN public.pipeline_triggers trigger ON (trigger.id, trigger.revision, trigger.project_environment_id) =
            (snapshot.trigger_id, snapshot.trigger_revision, snapshot.project_environment_id)
        JOIN public.pipeline_trigger_delegations origin ON (origin.pipeline_trigger_id, origin.trigger_revision) =
            (trigger.id, trigger.revision)
        JOIN public.project_environments pe ON (pe.id, pe.project_id, pe.organization_id) =
            (run.project_environment_id, run.project_id, snapshot.organization_id)
        JOIN public.projects project ON (project.id, project.organization_id) = (pe.project_id, pe.organization_id)
        JOIN public.organizations org ON org.id = pe.organization_id
        JOIN public.environments env ON (env.id, env.organization_id) = (pe.environment_id, org.id)
        LEFT JOIN public.active_mcp_oauth_user_grants user_grant ON (user_grant.grant_id, user_grant.issuer, user_grant.audience) =
            (origin.user_grant_id, origin.issuer, origin.audience)
            AND user_grant.organization_slug = org.slug AND origin.principal_id = 'member:' || user_grant.member_id::text
            AND origin.operation_scope_key = ANY(user_grant.operation_scope_keys)
        LEFT JOIN public.active_mcp_oauth_machine_clients machine ON (machine.issuer, machine.audience, machine.client_id) =
            (origin.issuer, origin.audience, origin.machine_client_id)
            AND machine.organization_slug = org.slug AND origin.principal_id = 'api_key:' || machine.api_key_id::text
            AND origin.operation_scope_key = ANY(machine.operation_scope_keys)
        WHERE attempt.job_id = requested_job_id AND (requested_run_id IS NULL OR attempt.run_id = requested_run_id)
            AND run.status = 'running' AND run.source_environment_slug = env.slug
            AND pe.deleted_at IS NULL AND env.deleted_at IS NULL AND NOT env.protected
            AND trigger.trigger_type = 'completion' AND trigger.enabled AND trigger.disabled_at IS NULL
            AND trigger.completion_config->'execution_grant_enabled' = 'true'::jsonb
            AND trigger.pipeline_id::text = snapshot.trigger_configuration->>'pipeline_id'
            AND (trigger.pipeline_slug, trigger.slug) = (snapshot.downstream_pipeline_slug, snapshot.trigger_slug)
            AND origin.operation IN ('createPipelineTrigger', 'updatePipelineTrigger')
            AND origin.principal_id = snapshot.closure_authority->>'principal_id'
            AND snapshot.closure_authority #>> '{scoped,trigger,target_id}' =
                CASE origin.operation WHEN 'createPipelineTrigger' THEN 'project_environments:' || pe.id::text
                    ELSE 'pipeline_triggers:' || trigger.id::text END
            AND num_nonnulls(user_grant.user_slug, machine.api_key_slug) = 1
            AND ((run.source_actor_type = 'user' AND run.source_actor_slug = user_grant.user_slug)
                OR (run.source_actor_type = 'api_key' AND run.source_actor_slug = machine.api_key_slug));
        RETURN;
    END IF;

    IF EXISTS (SELECT 1 FROM public.river_job job WHERE job.id = requested_job_id
        AND job.kind = 'pipeline_trigger_retry_execution') THEN
        RETURN QUERY
        SELECT owner.run_id, owner.job_id, 'pipelines:' || owner.pipeline_id::text,
            owner.organization_id::text, owner.project_id::text, owner.environment_id::text,
            d.principal_id, d.operation_scope_key, u.user_slug::text, m.api_key_slug::text, owner.organization_slug::text,
            CASE d.operation WHEN 'createPipelineTrigger' THEN 'standing_create' ELSE 'standing_update' END,
            CASE d.operation WHEN 'createPipelineTrigger' THEN 'project_environments:' || owner.project_environment_id::text
                ELSE 'pipeline_triggers:' || owner.trigger_id::text END,
            CASE d.operation WHEN 'createPipelineTrigger' THEN 'project_environments' ELSE 'pipeline_triggers' END,
            CASE d.operation WHEN 'createPipelineTrigger' THEN '' ELSE owner.trigger_slug::text END,
            ''::text,
            CASE d.operation WHEN 'createPipelineTrigger' THEN 'pipeline_triggers:create' ELSE 'pipeline_triggers:update' END
        FROM public.standing_schedule_retry_owners owner
        JOIN public.pipeline_runs run ON run.id = owner.run_id
        JOIN public.pipeline_trigger_delegations d ON (d.pipeline_trigger_id, d.trigger_revision) = (owner.trigger_id, owner.trigger_revision)
        LEFT JOIN public.active_mcp_oauth_user_grants u ON (u.grant_id, u.issuer, u.audience) = (d.user_grant_id, d.issuer, d.audience)
            AND u.organization_slug = owner.organization_slug AND d.principal_id = 'member:' || u.member_id::text
            AND d.operation_scope_key = ANY(u.operation_scope_keys)
        LEFT JOIN public.active_mcp_oauth_machine_clients m ON (m.issuer, m.audience, m.client_id) = (d.issuer, d.audience, d.machine_client_id)
            AND m.organization_slug = owner.organization_slug AND d.principal_id = 'api_key:' || m.api_key_id::text
            AND d.operation_scope_key = ANY(m.operation_scope_keys)
        WHERE owner.job_id = requested_job_id AND (requested_run_id IS NULL OR owner.run_id = requested_run_id)
            AND owner.run_status = 'running' AND owner.attempt_status = 'running' AND owner.current_revision
            AND (run.pipeline_version_id, run.pipeline_version_spec_hash) =
                (owner.pipeline_version_id, owner.pipeline_version_spec_hash)
            AND (run.deployment_id, run.deployment_revision, run.deployment_resolution_digest) =
                (owner.deployment_id, owner.deployment_revision, owner.deployment_resolution_digest)
            AND num_nonnulls(u.user_slug, m.api_key_slug) = 1;
        RETURN;
    END IF;

    RETURN QUERY SELECT origin.* FROM public.live_pipeline_connector_origins origin
    WHERE origin.job_id = requested_job_id AND (requested_run_id IS NULL OR origin.run_id = requested_run_id);
END;
$$;
REVOKE ALL ON FUNCTION public.pipeline_connector_origins_for_run(bigint, bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.claimed_pipeline_connector_authorization(
    request_id uuid, claim_token uuid, job_id bigint, source_slug text, source_type text,
    config_digest text, credential_slug text, credential_revision timestamptz, read_only boolean,
    user_scope text, machine_scope text
) RETURNS jsonb
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH targets AS (
    SELECT origin.*, org.slug AS org_slug, project.slug AS project_slug, env.slug AS env_slug, run.pipeline_slug,
        snapshot.trigger_configuration #>> '{completion_config,upstream_pipeline_slug}' AS upstream_slug,
        'pipelines:' || (snapshot.trigger_configuration->>'standing_upstream_pipeline_id') AS upstream_target_id
    FROM public.execution_requests req
    JOIN public.execution_pipeline_connector_targets t ON t.request_id = req.id AND t.source_id = req.data_source_id
    CROSS JOIN LATERAL public.pipeline_connector_origins_for_run(t.job_id, t.run_id) origin
    JOIN public.pipeline_runs run ON run.id = t.run_id
    LEFT JOIN public.pipeline_completion_snapshots snapshot ON origin.related_kind = 'standing_completion'
        AND (snapshot.organization_id, snapshot.project_environment_id, snapshot.child_run_slug) =
            (req.organization_id, run.project_environment_id, run.source_root_run_slug)
        AND snapshot.state = 'accepted'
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
        AND CASE WHEN origin.related_kind = 'standing_completion' THEN EXISTS (
            SELECT 1 FROM public.river_job job WHERE job.id = t.job_id
                AND (job.attempt, job.attempted_at) = (t.completion_attempt, t.completion_attempted_at)
        ) ELSE t.completion_attempt IS NULL END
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
        AND CASE WHEN origin.related_kind IN ('standing_create', 'standing_update', 'standing_completion')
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
        requested.locator, requested.slug, t.project_slug::text,
        CASE WHEN requested.locator = 'pipelines' THEN '' ELSE t.env_slug::text END, '', requested.parent) AS facts
    FROM targets t
    CROSS JOIN LATERAL (VALUES
        ('pipeline', t.pipeline_target_id, 'deployed_pipelines', t.pipeline_slug::text, '', 'pipelines:*', 'pipelines:execute'),
        (t.related_kind, t.related_target_id, t.related_locator, t.related_slug, t.related_parent, 'pipeline_triggers:*', t.related_permission),
        (CASE WHEN t.related_kind = 'standing_completion' THEN 'standing_completion_upstream' END,
            t.upstream_target_id, 'pipelines', t.upstream_slug, '', 'pipelines:*', 'pipelines:read'),
        (CASE WHEN t.related_kind = 'standing_completion' THEN 'standing_completion_downstream' END,
            t.pipeline_target_id, 'pipelines', t.pipeline_slug::text, '', 'pipelines:*', 'pipelines:read')
    ) requested(kind, id, locator, slug, parent, family, permission)
    WHERE requested.kind IS NOT NULL
)
SELECT jsonb_object_agg(kind, jsonb_set(facts - 'owner_slug' - 'api_key_role_slug', '{bindings}', COALESCE((
    SELECT jsonb_agg(jsonb_build_object('scope', b->'scope', 'scope_id', b->'scope_id', 'permissions', jsonb_build_array(p)))
    FROM jsonb_array_elements(facts->'bindings') b
    CROSS JOIN LATERAL jsonb_array_elements_text(b->'permissions') p
    WHERE (p IN ('*:*', family, permission)
        OR (kind = 'standing_completion' AND permission = 'pipeline_triggers:create' AND p = 'pipeline_triggers:update'))
        AND (b->>'scope_id' = CASE b->>'scope' WHEN 'organization' THEN facts->>'organization_id'
            WHEN 'environment' THEN facts->>'environment_id'
            WHEN 'project' THEN facts->>'project_id' WHEN 'resource' THEN facts->>'target_id' END
            OR (b->>'scope' = 'resource' AND (facts->'ancestor_ids') ? (b->>'scope_id')))
), '[]'::jsonb))) || COALESCE(jsonb_object_agg('standing_scope', operation_scope_key)
    FILTER (WHERE kind IN ('standing_create', 'standing_update', 'standing_completion')), '{}'::jsonb) FROM resolved
WHERE facts->>'target_id' = expected_target AND facts->>'principal_id' = principal_id
    AND facts->>'organization_id' = organization_id AND facts->>'project_id' = project_id
    AND facts->>'environment_id' = CASE WHEN kind IN ('standing_completion_upstream', 'standing_completion_downstream')
        THEN '' ELSE environment_id END;
$$;
REVOKE ALL ON FUNCTION public.claimed_pipeline_connector_authorization(uuid, uuid, bigint, text, text, text, text, timestamptz, boolean, text, text) FROM PUBLIC;
