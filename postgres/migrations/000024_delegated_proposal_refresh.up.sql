CREATE VIEW public.pipeline_proposal_refresh_bindings AS
SELECT p.id AS project_id, o.id AS organization_id, ds.id AS source_id,
    o.slug AS organization_slug, p.slug AS project_slug, ds.slug AS source_slug,
    ds.type AS provider, c.slug AS credential_slug, c.updated_at AS credential_updated_at,
    oauth.access_token_expires_at AS credential_access_expires_at,
    encode(sha256(convert_to(ds.config::text, 'UTF8')), 'hex') AS config_digest,
    encode(sha256(convert_to(jsonb_build_array(
        ds.id, ds.type, ds.config, c.id, p.pipeline_backend_repo,
        p.pipeline_backend_tracked_branch, p.pipeline_backend_pipeline_dir,
        installation.installation_id, installation.account_id, repository.full_name
    )::text, 'UTF8')), 'hex') AS repository_binding,
    coalesce(ds.config #>> '{repository,id}', '') AS repository_id,
    coalesce(installation.installation_id, 0)::bigint AS github_installation_id,
    coalesce(installation.account_id, 0)::bigint AS github_account_id,
    coalesce(repository.full_name, '') AS github_repository_name
FROM public.projects p
JOIN public.organizations o ON o.id = p.organization_id
JOIN public.data_sources ds ON (ds.organization_id, ds.id) = (o.id, p.pipeline_backend_data_source_id)
JOIN public.credentials c ON (c.organization_id, c.id) = (o.id, ds.credential_id)
LEFT JOIN public.credential_oauth_grants oauth ON oauth.credential_id = c.id
LEFT JOIN public.github_app_installations installation ON ds.type = 'github'
    AND coalesce(ds.config #>> '{repository,id}', '') <> ''
    AND installation.organization_id = o.id AND installation.suspended_at IS NULL AND installation.deleted_at IS NULL
LEFT JOIN public.github_app_repositories repository ON (repository.organization_id, repository.installation_id) = (o.id, installation.id)
    AND repository.repository_id::text = ds.config #>> '{repository,id}' AND repository.removed_at IS NULL
WHERE ds.deleted_at IS NULL AND ds.is_active AND ds.type IN ('github', 'gitlab')
    AND c.status = 'active' AND c.revoked_at IS NULL
    AND (c.kind = 'static_secret' OR (ds.type = 'gitlab' AND c.kind = 'oauth2_grant' AND oauth.provider = 'gitlab'))
    AND (ds.type <> 'github' OR coalesce(ds.config #>> '{repository,id}', '') = '' OR repository.id IS NOT NULL);

CREATE TABLE public.execution_proposal_refresh_targets (
    request_id uuid PRIMARY KEY REFERENCES public.execution_requests(id) ON DELETE CASCADE,
    job_id bigint NOT NULL REFERENCES public.queued_delegated_authorizations(job_id) ON DELETE CASCADE,
    credential_updated_at timestamptz NOT NULL
);

-- Resolve the exact queued proposal from the active executor claim at each call.
CREATE FUNCTION public.claimed_proposal_refresh_authorization(request_id uuid, claim_token uuid, operation_scope text)
RETURNS jsonb LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH resolved AS MATERIALIZED (
    SELECT q.principal_id, q.organization_id, q.project_id, q.target_id,
        public.authorization_facts(binding.organization_slug::text, principal.user_slug::text, '',
            'pipelines', spec.slug::text, binding.project_slug::text, '', '') AS facts
    FROM public.execution_requests req
    JOIN public.execution_proposal_refresh_targets target ON target.request_id = req.id
    JOIN public.queued_delegated_authorizations q ON q.job_id = target.job_id
    JOIN public.river_job job ON job.id = target.job_id
    JOIN public.pipeline_proposal_refresh_bindings binding ON binding.organization_id = req.organization_id
        AND binding.project_slug = job.args->>'project_slug' AND binding.source_slug = job.args->>'data_source_slug'
    JOIN public.pipeline_specs spec ON spec.project_id = binding.project_id AND spec.slug = job.args->>'pipeline_slug'
    JOIN public.active_mcp_oauth_user_grants principal ON (principal.grant_id, principal.issuer, principal.audience) = (q.grant_id, q.issuer, q.audience)
        AND principal.user_id = req.initiating_user_id AND principal.organization_slug = binding.organization_slug
    JOIN public.pipeline_drafts draft ON (draft.organization_id, draft.project_id, draft.pipeline_slug, draft.member_id) =
        (binding.organization_id, binding.project_id, spec.slug, principal.member_id)
    JOIN public.mcp_oauth_credentials access ON (access.grant_id, access.credential_hash) = (q.grant_id, q.credential_hash)
    WHERE req.id = $1 AND req.claim_token = $2 AND req.kind = 'git_delegated_proposal_refresh'
        AND req.state = 'running' AND req.cancel_requested_at IS NULL
        AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND job.kind = 'pipeline_git_refresh_proposal' AND job.queue = 'pipeline_git_refresh_delegated_v2'
        AND q.request_digest = encode(sha256(convert_to(job.args::text, 'UTF8')), 'hex')
        AND q.operation_scope_key = $3 AND $3 = ANY(principal.operation_scope_keys)
        AND access.kind = 'access' AND access.expires_at > clock_timestamp()
        AND q.organization_id = binding.organization_id::text AND q.project_id = binding.project_id::text
        AND q.principal_id = 'member:' || principal.member_id::text AND q.target_id = 'pipelines:' || spec.id::text
        AND binding.organization_slug = job.args->>'organization_slug' AND principal.user_slug = job.args->>'member_slug'
        AND binding.repository_binding = job.args->>'repository_binding'
        AND binding.credential_slug = split_part(job.args->>'credential_version', '/', 1)
        AND binding.credential_updated_at = target.credential_updated_at
        AND (binding.credential_access_expires_at IS NULL OR binding.credential_access_expires_at > clock_timestamp())
        AND spec.deleted_at IS NULL AND draft.refresh_attempt_id = job.args->>'refresh_attempt_id'
        AND draft.proposal_id = job.args->>'proposal_id' AND draft.proposal_provider = binding.provider
        AND coalesce(draft.branch_name, '') = coalesce(job.args->>'branch_name', '')
        AND coalesce(nullif(draft.provider_repository_id, ''), binding.repository_id) = coalesce(job.args->>'provider_repository_id', '')
)
SELECT jsonb_set(facts - 'owner_slug', '{bindings}', coalesce((
    SELECT jsonb_agg(jsonb_build_object('scope', b->'scope', 'scope_id', b->'scope_id', 'permissions', jsonb_build_array(permission)))
    FROM jsonb_array_elements(facts->'bindings') b
    CROSS JOIN LATERAL jsonb_array_elements_text(b->'permissions') permission
    WHERE permission IN ('*:*', 'pipelines:*', 'pipelines:update')
        AND b->>'scope_id' = CASE b->>'scope' WHEN 'organization' THEN facts->>'organization_id'
            WHEN 'project' THEN facts->>'project_id' WHEN 'resource' THEN facts->>'target_id' END
), '[]'::jsonb)) FROM resolved
WHERE facts->>'principal_id' = principal_id AND facts->>'organization_id' = organization_id
    AND facts->>'project_id' = project_id AND facts->>'target_id' = target_id;
$$;
REVOKE ALL ON FUNCTION public.claimed_proposal_refresh_authorization(uuid, uuid, text) FROM PUBLIC;
