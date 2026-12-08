-- A producer's receipt binds publication to the already admitted manual job.
-- The isolated executor sees current authorization facts for only that receipt.
CREATE FUNCTION public.ftp_artifact_producer_authority(
    request_id uuid, claim uuid, requested_job_id bigint, user_scope text, machine_scope text
) RETURNS jsonb
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH candidate AS MATERIALIZED (
    SELECT r.id AS run_id, r.run_slug, r.pipeline_slug, r.worker_job_id, r.project_id, r.project_environment_id,
        d.organization_id, d.deployment_resolution_digest, d.sink_step_slug, d.source_config_digest,
        ds.id AS source_id, ds.slug AS source_slug, q.id AS query_id, q.slug AS query_slug,
        j.args, j.attempt, j.metadata, j.queue, j.kind, j.state AS job_state,
        org.slug AS organization_slug, project.slug AS project_slug, env.slug AS environment_slug,
        stored.operation_scope_key, stored.grant_id, stored.issuer, stored.audience,
        (stored.job_id IS NOT NULL OR j.queue IN ('pipeline_run_delegated', 'pipeline_run_delegated_v2')
            OR j.args->>'delegated' = 'true') IS TRUE AS delegated
    FROM public.execution_requests req
    JOIN public.pipeline_artifact_deliveries d ON (d.publish_request_id, d.organization_id, d.data_source_id) =
        (req.id, req.organization_id, req.data_source_id)
    JOIN public.pipeline_runs r ON (r.project_environment_id, r.project_id, r.run_slug) =
        (d.project_environment_id, d.project_id, d.producer_attempt_slug)
        AND (r.pipeline_version_id, r.deployment_id, r.deployment_resolution_digest) =
            (d.producer_version_id, d.deployment_id, d.deployment_resolution_digest)
    JOIN public.project_environments pe ON (pe.id, pe.project_id, pe.organization_id) =
        (d.project_environment_id, d.project_id, d.organization_id) AND pe.deleted_at IS NULL
    JOIN public.organizations org ON org.id = pe.organization_id
    JOIN public.projects project ON (project.id, project.organization_id) = (pe.project_id, org.id)
    JOIN public.environments env ON (env.id, env.organization_id) = (pe.environment_id, org.id) AND env.deleted_at IS NULL AND NOT env.protected
    JOIN public.data_sources ds ON (ds.id, ds.organization_id) = (d.data_source_id, org.id)
        AND ds.type = 'ftp' AND ds.is_active AND ds.deleted_at IS NULL AND NOT ds.read_only
    JOIN public.queries q ON (q.id, q.data_source_id, q.updated_at) = (d.write_query_id, ds.id, d.write_query_updated_at)
        AND q.deleted_at IS NULL
    LEFT JOIN public.river_job j ON j.id = r.worker_job_id
    LEFT JOIN public.queued_delegated_authorizations stored ON stored.job_id = r.worker_job_id
    WHERE req.id = $1 AND req.claim_token = $2 AND req.kind = 'ftp_artifact_publish' AND req.state = 'running'
        AND req.cancel_requested_at IS NULL AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND r.status = 'running' AND d.storage_kind = 'ftp' AND d.artifact_format = 'csv'
), scoped AS (
    SELECT storage.directory, origin.principal_id, origin.pipeline_target_id, c.source_id, c.query_id,
        public.authorization_facts(c.organization_slug, COALESCE(origin.user_slug, ''), COALESCE(origin.key_slug, ''),
            'deployed_pipelines', c.pipeline_slug, c.project_slug, c.environment_slug, '', '') AS pipeline,
        public.authorization_facts(c.organization_slug, COALESCE(origin.user_slug, ''), COALESCE(origin.key_slug, ''),
            'datasources', c.source_slug, '', '', '', '') AS source,
        public.authorization_facts(c.organization_slug, COALESCE(origin.user_slug, ''), COALESCE(origin.key_slug, ''),
            'queries', c.query_slug, '', '', c.source_slug) AS query
    FROM candidate c
    CROSS JOIN LATERAL public.pipeline_connector_origins_for_run(c.worker_job_id, c.run_id) origin
    LEFT JOIN public.active_mcp_oauth_user_grants u ON (u.grant_id, u.issuer, u.audience) = (c.grant_id, c.issuer, c.audience)
        AND origin.user_slug = u.user_slug AND ('member:' || u.member_id::text) = origin.principal_id
        AND $4 = ANY(u.operation_scope_keys)
    LEFT JOIN public.active_mcp_oauth_machine_grants m ON (m.grant_id, m.issuer, m.audience) = (c.grant_id, c.issuer, c.audience)
        AND origin.key_slug = m.api_key_slug AND ('api_key:' || m.api_key_id::text) = origin.principal_id
        AND $5 = ANY(m.operation_scope_keys)
    JOIN public.pipeline_deployment_resolutions plan ON (plan.project_id, plan.project_environment_id, plan.pipeline_slug, plan.digest) =
        (c.project_id, c.project_environment_id, c.pipeline_slug, c.deployment_resolution_digest)
    CROSS JOIN LATERAL jsonb_array_elements(convert_from(plan.materialization, 'UTF8')::jsonb->'targets') target
    CROSS JOIN LATERAL public.qualified_ftp_artifact_storage(c.organization_slug, c.project_slug, c.environment_slug,
        c.source_slug, target->>'binding_revision') storage
    WHERE c.delegated AND c.worker_job_id = $3 AND c.queue = 'pipeline_run_delegated_v2'
        AND c.kind = 'pipeline_run_execution' AND c.job_state = 'running' AND c.attempt = 1
        AND NOT (c.metadata ? 'cancel_attempted_at') AND origin.related_kind IS NULL
        AND c.args #>> '{ftp_artifact_producer,scope}' = CASE WHEN u.grant_id IS NOT NULL THEN $4 ELSE $5 END
        AND num_nonnulls(u.grant_id, m.grant_id) = 1
        AND c.args->'ftp_artifact_producer' @> jsonb_build_object('data_source', c.source_slug, 'write_query', c.query_slug,
            'write_query_id', c.query_id, 'binding_revision', target->>'binding_revision')
        AND target->>'step' = c.sink_step_slug AND target->>'role' = 'sink' AND target->>'data_source' = c.source_slug
        AND target->>'config_digest' = c.source_config_digest AND storage.config_digest = c.source_config_digest
        AND public.artifact_endpoint_binding_current(c.project_environment_id, c.pipeline_slug, target, c.source_id)
)
SELECT CASE WHEN $3 = 0 AND EXISTS (SELECT 1 FROM candidate WHERE NOT delegated)
    THEN jsonb_build_object('native', true)
    ELSE (SELECT jsonb_build_object('directory', directory, 'pipeline', pipeline, 'source', source, 'query', query)
        FROM scoped WHERE pipeline->>'target_id' = pipeline_target_id
            AND source->>'target_id' = 'datasources:' || source_id::text AND query->>'target_id' = 'queries:' || query_id::text
            AND pipeline->>'principal_id' = principal_id AND source->>'principal_id' = principal_id AND query->>'principal_id' = principal_id)
    END;
$$;
REVOKE ALL ON FUNCTION public.ftp_artifact_producer_authority(uuid, uuid, bigint, text, text) FROM PUBLIC;
