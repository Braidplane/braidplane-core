ALTER TABLE public.execution_odcs_source_targets ADD COLUMN expected_project_updated_at timestamptz
    CHECK (expected_project_updated_at IS NULL OR operation = 'setProjectPipelineBackend');

CREATE OR REPLACE FUNCTION public.claimed_project_git_source_authorization(
    request_id uuid, claim_token uuid, user_scope text, machine_scope text, pipeline_directory text, project_permission text
) RETURNS jsonb
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH targets AS (
    SELECT t.*, p.slug AS project_slug, source.slug AS source_slug, org.slug AS org_slug, org.id AS org_id
    FROM public.execution_requests req
    JOIN public.execution_odcs_source_targets t ON t.request_id = req.id
    JOIN public.organizations org ON org.id = req.organization_id
    JOIN public.projects p ON p.id = t.project_id AND p.organization_id = org.id
    JOIN public.data_sources source ON source.id = t.source_id AND source.organization_id = org.id
    JOIN public.credentials credential ON credential.id = source.credential_id AND credential.organization_id = org.id
    LEFT JOIN public.credential_oauth_grants oauth ON oauth.credential_id = credential.id
    JOIN public.mcp_oauth_credentials access ON (access.grant_id, access.credential_hash) = (t.grant_id, t.credential_hash)
    WHERE req.id = $1 AND req.claim_token = $2 AND req.kind = 'delegated_odcs_source_snapshot'
        AND req.state = 'running' AND req.cancel_requested_at IS NULL
        AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND t.pipeline_directory = $5
        AND (
            (t.operation = 'setProjectPipelineBackend' AND $6 = 'projects:update' AND $5 <> ''
                AND ((t.expected_project_updated_at IS NULL AND p.pipeline_backend_data_source_id IS NULL)
                    OR p.updated_at = t.expected_project_updated_at)
                AND NOT source.read_only
                AND (source.type = 'git' OR (source.type = 'github'
                    AND COALESCE(btrim(source.config #>> '{repository,id}'), '') <> '')
                    OR (source.type = 'gitlab'
                    AND COALESCE(btrim(source.config #>> '{repository,id}'), '') <> ''
                    AND 'write_repository' = ANY(oauth.scopes))))
            OR (p.pipeline_backend_data_source_id = source.id AND p.pipeline_backend_repo = t.repository
                AND p.pipeline_backend_tracked_branch = t.branch
                AND (($5 = '' AND $6 = 'projects:create' AND t.operation IN ('', 'importODCSArtifacts'))
                    OR ($5 <> '' AND $6 = 'pipelines:update' AND t.operation IN ('', 'reconcilePipelines') AND p.pipeline_backend_pipeline_dir = $5)))
        )
        AND source.deleted_at IS NULL AND source.is_active
        AND source.connection_test_revision = t.connection_revision
        AND sha256(convert_to(source.config::text, 'UTF8')) = t.config_digest
        AND credential.id = t.credential_id AND credential.updated_at = t.credential_updated_at
        AND credential.status = 'active' AND credential.revoked_at IS NULL
        AND access.kind = 'access' AND access.expires_at > clock_timestamp()
        AND (
            (source.type IN ('git', 'github', 'gitlab')
                AND (source.type = 'git' OR COALESCE(btrim(source.config #>> '{repository,id}'), '') = '')
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git')
            OR (source.type = 'github' AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND t.github_token_expires_at > clock_timestamp()
                AND EXISTS (SELECT 1 FROM public.github_app_installations i JOIN public.github_app_repositories r ON
                    (r.organization_id, r.installation_id) = (i.organization_id, i.id)
                    WHERE i.organization_id = org.id AND i.deleted_at IS NULL AND i.suspended_at IS NULL
                        AND i.installation_id = t.github_installation_id AND i.account_id = t.github_account_id
                        AND r.removed_at IS NULL AND r.repository_id::text = source.config #>> '{repository,id}'
                        AND r.full_name = source.config #>> '{repository,full_name}'
                        AND 'https://github.com/' || r.full_name = source.config #>> '{repository,web_url}'))
            OR (source.type = 'gitlab' AND credential.kind = 'oauth2_grant' AND oauth.provider = 'gitlab'
                AND oauth.access_token_expires_at > clock_timestamp()
                AND oauth.account->>'ID' ~ '^[1-9][0-9]*$' AND oauth.account->>'ID' = t.gitlab_account_id
                AND oauth.scopes && ARRAY['read_api','api']::text[]
                AND oauth.scopes && ARRAY['read_repository','write_repository']::text[]
                AND (source.organization_gitlab_connection_id IS NULL OR EXISTS (
                    SELECT 1 FROM public.organization_gitlab_connections connection
                    WHERE connection.id = source.organization_gitlab_connection_id
                        AND connection.organization_id = org.id AND connection.credential_id = credential.id)))
        )
), principals AS (
    SELECT t.*, g.user_slug AS user_slug, ''::text AS key_slug
    FROM targets t JOIN public.active_mcp_oauth_user_grants g ON (g.grant_id, g.issuer, g.audience) =
        (t.grant_id, t.issuer, t.audience)
    WHERE g.organization_slug = t.org_slug AND t.principal_id = 'member:' || g.member_id::text
        AND t.operation_scope_key = $3 AND $3 = ANY(g.operation_scope_keys)
    UNION ALL
    SELECT t.*, ''::text AS user_slug, g.api_key_slug AS key_slug
    FROM targets t JOIN public.active_mcp_oauth_machine_grants g ON (g.grant_id, g.issuer, g.audience) =
        (t.grant_id, t.issuer, t.audience)
    WHERE g.organization_slug = t.org_slug AND t.principal_id = 'api_key:' || g.api_key_id::text
        AND t.operation_scope_key = $4 AND $4 = ANY(g.operation_scope_keys)
), resolved AS MATERIALIZED (
    SELECT t.*, scoped.*
    FROM principals t CROSS JOIN LATERAL (VALUES
        ('project', 'projects:' || t.project_id::text, split_part($6, ':', 1) || ':*', $6,
            public.authorization_facts(t.org_slug::text, t.user_slug::text, t.key_slug::text,
                'projects', t.project_slug::text, '', '', '')),
        ('source', 'datasources:' || t.source_id::text, 'datasources:*', 'datasources:read',
            public.authorization_facts(t.org_slug::text, t.user_slug::text, t.key_slug::text,
                'datasources', t.source_slug::text, '', '', ''))
    ) scoped(kind, target, resource_wildcard, permission, facts)
)
SELECT jsonb_object_agg(kind, jsonb_set(facts - 'owner_slug' - 'api_key_role_slug', '{bindings}', COALESCE((
    SELECT jsonb_agg(jsonb_build_object('scope', b->'scope', 'scope_id', b->'scope_id', 'permissions', jsonb_build_array(p)))
    FROM jsonb_array_elements(facts->'bindings') b
    CROSS JOIN LATERAL jsonb_array_elements_text(b->'permissions') p
    WHERE (p IN ('*:*', resolved.resource_wildcard, resolved.permission)
        OR (kind = 'project' AND expected_project_updated_at IS NOT NULL AND p IN ('pipelines:*', 'pipelines:update')))
        AND (b->>'scope_id' = facts->>'organization_id' OR b->>'scope_id' = facts->>'target_id'
            OR (facts->'ancestor_ids') ? (b->>'scope_id'))
), '[]'::jsonb))) ||
    jsonb_build_object('replacement', bool_or(expected_project_updated_at IS NOT NULL))
FROM resolved
WHERE facts->>'target_id' = target AND facts->>'principal_id' = principal_id
    AND facts->>'organization_id' = org_id::text
HAVING count(*) = 2;
$$;
REVOKE ALL ON FUNCTION public.claimed_project_git_source_authorization(uuid, uuid, text, text, text, text) FROM PUBLIC;
