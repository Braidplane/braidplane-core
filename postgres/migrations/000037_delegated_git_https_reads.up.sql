-- Bind delegated Git HTTPS schema sampling and saved reads to their exact executor kinds.
CREATE OR REPLACE FUNCTION public.claimed_schema_authorization(
    request_id uuid, claim_token uuid, user_scope text, machine_scope text
) RETURNS jsonb
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH targets AS (
    SELECT q.*, source.slug AS source_slug, org.slug AS org_slug
    FROM public.execution_requests req
    JOIN public.execution_schema_targets target ON target.request_id = req.id
    JOIN public.queued_delegated_authorizations q ON q.job_id = target.job_id
    JOIN public.river_job job ON job.id = q.job_id
    JOIN public.organizations org ON org.id = req.organization_id
    JOIN public.data_sources source ON source.id = req.scope_data_source_id AND source.organization_id = org.id
    JOIN public.credentials credential ON credential.id = source.credential_id AND credential.organization_id = org.id
    LEFT JOIN public.credential_oauth_grants oauth ON oauth.credential_id = credential.id
    JOIN public.mcp_oauth_credentials access ON (access.grant_id, access.credential_hash) = (q.grant_id, q.credential_hash)
    WHERE req.id = $1 AND req.claim_token = $2
        AND ((req.kind = 'delegated_schema_introspection' AND source.type IN ('http', 'postgres')
                AND job.queue = 'data_source_schema_import_delegated_v2')
            OR (req.kind = 'delegated_mysql_schema_introspection' AND source.type = 'mysql'
                AND job.queue = 'data_source_schema_import_mysql_delegated_v1' AND job.args #>> '{provider,mysql}' = 'true')
            OR (req.kind = 'delegated_hubspot_schema_introspection' AND source.type = 'hubspot'
                AND job.queue = 'data_source_schema_import_hubspot_delegated_v1' AND job.args #>> '{provider,hubspot}' = 'true')
            OR (req.kind = 'delegated_s3_schema_introspection' AND source.type = 's3'
                AND credential.kind = 'static_secret' AND credential.credential_type = 's3'
                AND job.queue = 'data_source_schema_import_s3_delegated_v1' AND job.args #>> '{provider,s3}' = 'true')
            OR (req.kind = 'delegated_ftp_schema_introspection' AND source.type = 'ftp'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'ftp'
                AND job.queue = 'data_source_schema_import_ftp_delegated_v1' AND job.args #>> '{provider,ftp}' = 'true')
            OR (req.kind = 'delegated_git_schema_introspection' AND source.type = 'git'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND btrim(source.config->>'repo_url') ILIKE 'https://%' AND btrim(source.config->>'default_branch') <> ''
                AND job.queue = 'data_source_schema_import_git_delegated_v1' AND job.args #>> '{provider,git}' = 'true'))
        AND req.state = 'running' AND req.cancel_requested_at IS NULL
        AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND job.kind = 'data_source_schema_import'
        AND q.request_digest = encode(sha256(convert_to(job.args::text, 'UTF8')), 'hex')
        AND q.organization_id = org.id::text AND q.target_id = 'datasources:' || source.id::text
        AND job.args->>'organization_slug' = org.slug AND job.args->>'data_source_slug' = source.slug
        AND source.deleted_at IS NULL
        AND source.schema_import_status = 'importing' AND source.schema_import_attempt_id = job.args->>'attempt_id'
        AND source.connection_test_revision = (job.args #>> '{provider,connection_revision}')::bigint + CASE
            WHEN credential.kind = 'oauth2_grant' AND credential.updated_at <> (split_part(job.args #>> '{provider,credential_version}', '/', 2))::timestamptz
            THEN 1 ELSE 0 END
        AND encode(sha256(convert_to(source.config::text, 'UTF8')), 'hex') = job.args #>> '{provider,config_digest}'
        AND credential.slug = split_part(job.args #>> '{provider,credential_version}', '/', 1)
        AND credential.updated_at = target.credential_updated_at AND credential.status = 'active' AND credential.revoked_at IS NULL
        AND (credential.kind = 'static_secret' OR (credential.kind = 'oauth2_grant' AND oauth.provider = source.type
            AND oauth.access_token_expires_at > clock_timestamp()
            AND (source.type = 'http' OR (source.type = 'hubspot' AND oauth.account->>'ID' ~ '^[1-9][0-9]*$'))))
        AND access.kind = 'access' AND access.expires_at > clock_timestamp()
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
    WHERE p IN ('*:*', 'datasources:*', 'datasources:update')
        AND b->>'scope_id' = CASE b->>'scope' WHEN 'organization' THEN facts->>'organization_id'
            WHEN 'resource' THEN facts->>'target_id' END
), '[]'::jsonb)) FROM resolved
WHERE facts->>'target_id' = target_id AND facts->>'principal_id' = principal_id
    AND facts->>'organization_id' = organization_id;
$$;
REVOKE ALL ON FUNCTION public.claimed_schema_authorization(uuid, uuid, text, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.claimed_saved_query_authorization(
    request_id uuid, claim_token uuid, user_scope text, machine_scope text
) RETURNS jsonb
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH targets AS (
    SELECT t.*, query.slug AS query_slug, source.slug AS source_slug, org.slug AS org_slug, org.id AS org_id
    FROM public.execution_requests req
    JOIN public.execution_saved_query_targets t ON t.request_id = req.id
    JOIN public.organizations org ON org.id = req.organization_id
    JOIN public.data_sources source ON source.id = req.data_source_id AND source.organization_id = org.id
    JOIN public.queries query ON query.id = t.query_id AND query.data_source_id = source.id
    JOIN public.credentials credential ON credential.id = source.credential_id AND credential.organization_id = org.id
    LEFT JOIN public.credential_oauth_grants oauth ON oauth.credential_id = credential.id
    JOIN public.mcp_oauth_credentials access ON (access.grant_id, access.credential_hash) = (t.grant_id, t.credential_hash)
    WHERE req.id = $1 AND req.claim_token = $2
        AND ((req.kind = 'delegated_saved_query' AND source.type = 'http')
            OR (req.kind = 'delegated_mysql_saved_query' AND source.type = 'mysql')
            OR (req.kind = 'delegated_postgres_saved_query' AND source.type = 'postgres')
            OR (req.kind = 'delegated_hubspot_saved_query' AND source.type = 'hubspot')
            OR (req.kind = 'delegated_s3_saved_query' AND source.type = 's3'
                AND credential.kind = 'static_secret' AND credential.credential_type = 's3')
            OR (req.kind = 'delegated_ftp_saved_query' AND source.type = 'ftp'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'ftp')
            OR (req.kind = 'delegated_git_saved_query' AND source.type = 'git'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND btrim(source.config->>'repo_url') ILIKE 'https://%' AND btrim(source.config->>'default_branch') <> '')
            OR (req.kind = 'delegated_stripe_saved_query' AND source.type = 'stripe' AND source.read_only))
        AND req.state = 'running' AND req.cancel_requested_at IS NULL
        AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND source.deleted_at IS NULL AND source.is_active
        AND source.connection_test_revision = t.connection_revision
        AND sha256(convert_to(source.config::text, 'UTF8')) = t.config_digest
        AND query.deleted_at IS NULL AND query.updated_at = t.query_updated_at
        AND sha256(convert_to(query.data::text, 'UTF8')) = t.query_digest
        AND credential.id = t.credential_id AND credential.updated_at = t.credential_updated_at AND credential.status = 'active' AND credential.revoked_at IS NULL
        AND (credential.kind = 'static_secret' OR (credential.kind = 'oauth2_grant'
            AND oauth.access_token_expires_at > clock_timestamp()
            AND ((oauth.provider = source.type
                    AND (source.type = 'http' OR (source.type = 'hubspot' AND oauth.account->>'ID' ~ '^[1-9][0-9]*$')))
                OR (source.type = 'stripe' AND source.config->>'mode' IN ('test', 'live')
                    AND oauth.provider = 'stripe_' || (source.config->>'mode') AND oauth.account->>'ID' ~ '^acct_[A-Za-z0-9_]+$'))))
        AND access.kind = 'access' AND access.expires_at > clock_timestamp()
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
        'queries', t.query_slug::text, '', '', t.source_slug::text) AS facts
    FROM principals t
)
SELECT jsonb_set(facts - 'owner_slug' - 'api_key_role_slug', '{bindings}', COALESCE((
    SELECT jsonb_agg(jsonb_build_object('scope', b->'scope', 'scope_id', b->'scope_id', 'permissions', jsonb_build_array(p)))
    FROM jsonb_array_elements(facts->'bindings') b
    CROSS JOIN LATERAL jsonb_array_elements_text(b->'permissions') p
    WHERE p IN ('*:*', 'queries:*', 'queries:execute')
        AND (b->>'scope_id' = facts->>'organization_id' OR b->>'scope_id' = facts->>'target_id'
            OR (facts->'ancestor_ids') ? (b->>'scope_id'))
), '[]'::jsonb)) FROM resolved
WHERE facts->>'target_id' = 'queries:' || query_id::text AND facts->>'principal_id' = principal_id
    AND facts->>'organization_id' = org_id::text;
$$;
REVOKE ALL ON FUNCTION public.claimed_saved_query_authorization(uuid, uuid, text, text) FROM PUBLIC;
