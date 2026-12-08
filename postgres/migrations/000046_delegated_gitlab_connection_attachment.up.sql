ALTER TABLE public.execution_git_branch_targets
    DROP CONSTRAINT execution_git_branch_targets_operation_check,
    ADD CONSTRAINT execution_git_branch_targets_operation_check
    CHECK (operation IN ('listDataSourceBranches', 'selectDataSourceProviderRepository', 'attachDataSourceOrganizationGitLabConnection'));

CREATE OR REPLACE FUNCTION public.claimed_git_branch_authorization(
    request_id uuid, claim_token uuid, user_scope text, machine_scope text, operation text
) RETURNS jsonb
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH targets AS (
    SELECT t.*, source.slug AS source_slug, org.slug AS org_slug, org.id AS org_id
    FROM public.execution_requests req
    JOIN public.execution_git_branch_targets t ON t.request_id = req.id
    JOIN public.organizations org ON org.id = req.organization_id
    JOIN public.data_sources source ON source.id = t.source_id AND source.organization_id = org.id
    JOIN public.credentials credential ON credential.id = source.credential_id AND credential.organization_id = org.id
    LEFT JOIN public.credential_oauth_grants oauth ON oauth.credential_id = credential.id
    JOIN public.mcp_oauth_credentials access ON (access.grant_id, access.credential_hash) = (t.grant_id, t.credential_hash)
    WHERE req.id = $1 AND req.claim_token = $2 AND req.kind = 'delegated_git_branch_list'
        AND req.state = 'running' AND req.cancel_requested_at IS NULL
        AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND source.deleted_at IS NULL AND t.operation = $5
        AND ((t.operation = 'listDataSourceBranches' AND source.is_active)
            OR (t.operation = 'selectDataSourceProviderRepository' AND source.type IN ('github', 'gitlab')
                AND COALESCE(btrim(source.config #>> '{repository,id}'), '') <> '')
            OR (t.operation = 'attachDataSourceOrganizationGitLabConnection' AND source.type = 'gitlab'
                AND source.organization_gitlab_connection_id IS NOT NULL
                AND COALESCE(btrim(source.config #>> '{repository,id}'), '') <> ''))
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
    SELECT t.*, public.authorization_facts(t.org_slug::text, t.user_slug::text, t.key_slug::text,
        'datasources', t.source_slug::text, '', '', '') AS facts
    FROM principals t
)
SELECT jsonb_set(facts - 'owner_slug' - 'api_key_role_slug', '{bindings}', COALESCE((
    SELECT jsonb_agg(jsonb_build_object('scope', b->'scope', 'scope_id', b->'scope_id', 'permissions', jsonb_build_array(p)))
    FROM jsonb_array_elements(facts->'bindings') b
    CROSS JOIN LATERAL jsonb_array_elements_text(b->'permissions') p
    WHERE (p IN ('*:*', 'datasources:*', 'datasources:read')
        OR (resolved.operation IN ('selectDataSourceProviderRepository', 'attachDataSourceOrganizationGitLabConnection') AND p = 'datasources:update'))
        AND (b->>'scope_id' = facts->>'organization_id' OR b->>'scope_id' = facts->>'target_id'
            OR (facts->'ancestor_ids') ? (b->>'scope_id'))
), '[]'::jsonb)) FROM resolved
WHERE facts->>'target_id' = 'datasources:' || source_id::text AND facts->>'principal_id' = principal_id
    AND facts->>'organization_id' = org_id::text;
$$;
REVOKE ALL ON FUNCTION public.claimed_git_branch_authorization(uuid, uuid, text, text, text) FROM PUBLIC;
