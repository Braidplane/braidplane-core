CREATE TABLE public.queued_webhook_replay_provider_authorities (
    job_id bigint PRIMARY KEY REFERENCES public.queued_delegated_authorizations(job_id) ON DELETE CASCADE,
    pipeline_id bigint NOT NULL,
    delivery_digest bytea NOT NULL
);

-- Status, worker, attempt and finalization can advance. The encrypted input and receiver policy stay fixed.
CREATE FUNCTION public.webhook_replay_provider_digest(d public.pipeline_webhook_deliveries, trigger_slug text)
RETURNS bytea LANGUAGE sql STABLE SET search_path = pg_catalog, public AS $$
SELECT sha256(convert_to(jsonb_build_array(
    d.id, d.organization_id, d.project_id, d.project_environment_id, d.pipeline_trigger_id, trigger_slug,
    d.receiver_id, d.delivery_id, d.run_slug, d.pipeline_slug, d.trigger_revision, d.key_version,
    d.payload_digest, d.payload_size_bytes, sha256(d.encrypted_envelope), extract(epoch FROM d.envelope_expires_at),
    extract(epoch FROM d.received_at), d.delegated_replay_actor, d.version_policy, d.pinned_version_hash, d.runtime_input_keys,
    d.retry_enabled, d.retry_max_attempts, d.retry_backoff_strategy, d.retry_initial_delay_seconds, d.retry_max_delay_seconds,
    d.retry_jitter, d.retryable_failure_kinds, d.retry_max_elapsed_seconds
)::text, 'UTF8'));
$$;
REVOKE ALL ON FUNCTION public.webhook_replay_provider_digest(public.pipeline_webhook_deliveries, text) FROM PUBLIC;

CREATE VIEW public.delegated_pipeline_connector_attempts AS
SELECT run.id AS run_id, q.job_id, q.target_id AS pipeline_target_id,
    NULL::text AS delivery_slug, NULL::text AS trigger_slug
FROM public.queued_delegated_authorizations q
JOIN public.river_job j ON j.id = q.job_id
JOIN public.pipeline_runs run ON run.worker_job_id = j.id
WHERE j.kind = 'pipeline_run_execution' AND j.queue = 'pipeline_run_delegated_v2' AND j.state = 'running'
    AND j.args->>'delegated' = 'true' AND run.source_type = j.args #>> '{source,type}'
    AND q.request_digest = encode(sha256(convert_to(j.args::text, 'UTF8')), 'hex')
    AND run.run_slug = j.args->>'run_slug' AND run.pipeline_slug = j.args->>'pipeline_slug'
    AND run.pipeline_version_spec_hash = j.args->>'pipeline_version_hash'
    AND run.deployment_resolution_digest IS NOT DISTINCT FROM j.args->>'deployment_resolution_digest'
UNION ALL
SELECT run.id, q.job_id, 'pipelines:' || replay.pipeline_id::text, delivery.delivery_id::text, trigger.slug::text
FROM public.queued_webhook_replay_provider_authorities replay
JOIN public.queued_delegated_authorizations q ON q.job_id = replay.job_id
JOIN public.pipeline_webhook_deliveries delivery ON delivery.id = q.webhook_delivery_id AND delivery.delegated_replay_job_id = q.job_id
JOIN public.pipeline_triggers trigger ON (trigger.id, trigger.project_id, trigger.project_environment_id) =
    (delivery.pipeline_trigger_id, delivery.project_id, delivery.project_environment_id)
JOIN public.pipeline_runs run ON (run.source_webhook_delivery_id, run.project_id, run.project_environment_id, run.pipeline_slug, run.source_attempt_number) =
    (delivery.id, delivery.project_id, delivery.project_environment_id, delivery.pipeline_slug, delivery.attempt_number)
JOIN public.river_job j ON j.id = run.worker_job_id
WHERE j.kind = 'pipeline_webhook_delivery' AND j.queue = 'pipeline_webhook_replay_delegated_v2' AND j.state = 'running'
    AND j.args->>'delegated' = 'true' AND NOT (j.args ?| ARRAY['finalize_only', 'cleanup'])
    AND j.args->>'receiver_id' = delivery.receiver_id AND j.args->>'delivery_id' = delivery.delivery_id
    AND j.args->>'run_attempt' = delivery.attempt_number::text AND run.source_type = 'webhook'
    AND run.run_slug = delivery.run_slug || '-retry-' || delivery.attempt_number::text
    AND delivery.status = 'running' AND delivery.encrypted_envelope IS NOT NULL AND delivery.envelope_expires_at > clock_timestamp()
    AND (delivery.retry_max_elapsed_seconds IS NULL OR
        delivery.received_at + make_interval(secs => delivery.retry_max_elapsed_seconds) > clock_timestamp())
    AND run.pipeline_version_spec_hash IS NOT NULL
    AND (COALESCE(delivery.pipeline_version_spec_hash, delivery.pinned_version_hash) IS NULL OR
        run.pipeline_version_spec_hash = COALESCE(delivery.pipeline_version_spec_hash, delivery.pinned_version_hash))
    AND q.target_id = 'webhook_deliveries:' || delivery.id::text
    AND replay.delivery_digest = public.webhook_replay_provider_digest(delivery, trigger.slug::text);

CREATE TABLE public.execution_pipeline_connector_targets (
    request_id uuid PRIMARY KEY REFERENCES public.execution_requests(id) ON DELETE CASCADE,
    job_id bigint NOT NULL,
    run_id bigint NOT NULL REFERENCES public.pipeline_runs(id) ON DELETE CASCADE,
    source_id bigint NOT NULL REFERENCES public.data_sources(id) ON DELETE CASCADE,
    config_digest text NOT NULL,
    connection_revision bigint NOT NULL,
    credential_id bigint NOT NULL,
    credential_revision timestamptz NOT NULL,
    read_only boolean NOT NULL,
    github_installation_id bigint,
    github_account_id bigint,
    github_token_expires_at timestamptz,
    gitlab_account_id text,
    bigquery_account_id text
);

CREATE FUNCTION public.claimed_pipeline_connector_authorization(
    request_id uuid, claim_token uuid, job_id bigint, source_slug text, source_type text,
    config_digest text, credential_slug text, credential_revision timestamptz, read_only boolean,
    user_scope text, machine_scope text
) RETURNS jsonb
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH targets AS (
    SELECT q.*, org.slug AS org_slug, project.slug AS project_slug, env.slug AS env_slug, run.pipeline_slug,
        attempt.pipeline_target_id, attempt.delivery_slug, attempt.trigger_slug
    FROM public.execution_requests req
    JOIN public.execution_pipeline_connector_targets t ON t.request_id = req.id AND t.source_id = req.data_source_id
    JOIN public.queued_delegated_authorizations q ON q.job_id = t.job_id
    JOIN public.delegated_pipeline_connector_attempts attempt ON (attempt.job_id, attempt.run_id) = (q.job_id, t.run_id)
    JOIN public.pipeline_runs run ON run.id = t.run_id
    JOIN public.projects project ON project.id = run.project_id AND project.organization_id = req.organization_id
    JOIN public.organizations org ON org.id = project.organization_id
    JOIN public.project_environments pe ON pe.id = run.project_environment_id
        AND (pe.organization_id, pe.project_id) = (org.id, project.id) AND pe.deleted_at IS NULL
    JOIN public.environments env ON (env.organization_id, env.id) = (org.id, pe.environment_id) AND env.deleted_at IS NULL
    JOIN public.pipeline_deployments deployment ON (deployment.project_id, deployment.project_environment_id, deployment.pipeline_slug) =
        (run.project_id, run.project_environment_id, run.pipeline_slug)
        AND (deployment.id = run.deployment_id OR (run.deployment_id IS NULL AND attempt.delivery_slug IS NOT NULL))
    JOIN public.data_sources source ON (source.id, source.organization_id) = (t.source_id, org.id)
    JOIN public.credentials credential ON (credential.id, credential.organization_id) = (source.credential_id, org.id)
    LEFT JOIN public.credential_oauth_grants oauth ON oauth.credential_id = credential.id
    JOIN public.mcp_oauth_credentials access ON (access.grant_id, access.credential_hash) = (q.grant_id, q.credential_hash)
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
        AND (q.organization_id, q.project_id, q.environment_id) = (org.id::text, project.id::text, env.id::text)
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
        AND access.kind = 'access' AND access.expires_at > clock_timestamp()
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
), principals AS (
    SELECT t.*, g.user_slug AS user_slug, ''::text AS key_slug
    FROM targets t JOIN public.active_mcp_oauth_user_grants g ON (g.grant_id, g.issuer, g.audience) =
        (t.grant_id, t.issuer, t.audience)
    WHERE g.organization_slug = t.org_slug AND t.principal_id = 'member:' || g.member_id::text
        AND t.operation_scope_key = $10 AND $10 = ANY(g.operation_scope_keys)
    UNION ALL
    SELECT t.*, ''::text AS user_slug, g.api_key_slug AS key_slug
    FROM targets t JOIN public.active_mcp_oauth_machine_grants g ON (g.grant_id, g.issuer, g.audience) =
        (t.grant_id, t.issuer, t.audience)
    WHERE g.organization_slug = t.org_slug AND t.principal_id = 'api_key:' || g.api_key_id::text
        AND t.operation_scope_key = $11 AND $11 = ANY(g.operation_scope_keys)
), resolved AS MATERIALIZED (
    SELECT t.*, requested.kind, requested.id AS expected_target, requested.family, requested.permission,
        public.authorization_facts(t.org_slug::text, t.user_slug::text, t.key_slug::text,
        requested.locator, requested.slug, t.project_slug::text, t.env_slug::text, '', requested.parent) AS facts
    FROM principals t
    CROSS JOIN LATERAL (VALUES
        ('pipeline', t.pipeline_target_id, 'deployed_pipelines', t.pipeline_slug::text, '', 'pipelines:*', 'pipelines:execute'),
        ('delivery', t.target_id, 'webhook_deliveries', t.delivery_slug, t.trigger_slug, 'pipeline_triggers:*', 'pipeline_triggers:update')
    ) requested(kind, id, locator, slug, parent, family, permission)
    WHERE requested.slug IS NOT NULL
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
), '[]'::jsonb))) FROM resolved
WHERE facts->>'target_id' = expected_target AND facts->>'principal_id' = principal_id
    AND facts->>'organization_id' = organization_id AND facts->>'project_id' = project_id AND facts->>'environment_id' = environment_id;
$$;
REVOKE ALL ON FUNCTION public.claimed_pipeline_connector_authorization(uuid, uuid, bigint, text, text, text, text, timestamptz, boolean, text, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.retained_file_claim(p_request_id UUID, p_claim_token UUID, p_org_slug TEXT)
RETURNS INTEGER LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public AS $$
DECLARE tenant_id INTEGER;
BEGIN
    SELECT request.organization_id INTO tenant_id
    FROM public.execution_requests request
    JOIN public.organizations organization ON organization.id = request.organization_id
    WHERE request.id = p_request_id AND request.claim_token = p_claim_token
        AND organization.slug = p_org_slug AND (request.kind IN ('query', 'prepare_s3_write') OR (
            request.kind IN ('delegated_pipeline_connector', 'delegated_pipeline_github_read', 'delegated_pipeline_gitlab_read', 'delegated_pipeline_bigquery', 'delegated_pipeline_s3_preparation')
            AND EXISTS (SELECT 1 FROM public.execution_pipeline_connector_targets target WHERE target.request_id = request.id)
        ))
    FOR UPDATE OF request;
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF NOT EXISTS (
        SELECT 1 FROM public.execution_requests request
        WHERE request.id = p_request_id AND request.state = 'running'
            AND request.cancel_requested_at IS NULL
            AND request.deadline_at > clock_timestamp()
            AND request.lease_expires_at > clock_timestamp()
            AND request.expires_at > clock_timestamp()
    ) THEN RETURN NULL; END IF;
    RETURN tenant_id;
END;
$$;

CREATE OR REPLACE FUNCTION public.begin_retained_file(p_request_id UUID, p_claim_token UUID, p_org_slug TEXT, byte_limit BIGINT, retain_until TIMESTAMPTZ)
RETURNS BOOLEAN LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public AS $$
DECLARE tenant_id INTEGER;
BEGIN
    tenant_id := public.retained_file_claim(p_request_id, p_claim_token, p_org_slug);
    IF tenant_id IS NULL OR byte_limit IS NULL OR byte_limit <= 0 OR retain_until IS NULL OR retain_until <= clock_timestamp() THEN RETURN FALSE; END IF;
    INSERT INTO public.retained_file_streams(request_id, organization_id, max_bytes, expires_at)
    SELECT request.id, tenant_id, byte_limit, LEAST(retain_until, request.expires_at)
    FROM public.execution_requests request WHERE request.id = p_request_id AND request.kind IN ('query', 'delegated_pipeline_connector', 'delegated_pipeline_github_read', 'delegated_pipeline_gitlab_read', 'delegated_pipeline_bigquery')
    ON CONFLICT DO NOTHING;
    RETURN FOUND;
END;
$$;
