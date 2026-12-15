-- Only new consent can establish a binding. Historical grants and installs
-- remain available for review but carry no execution authority.
CREATE TABLE google_grant_memberships (
    install_id bigint PRIMARY KEY REFERENCES credential_oauth_installs(id) ON DELETE CASCADE,
    member_id integer NOT NULL REFERENCES organization_members(id) ON DELETE CASCADE,
    credential_id bigint UNIQUE REFERENCES credentials(id) ON DELETE CASCADE,
    subject text,
    CHECK ((credential_id IS NULL AND subject IS NULL) OR
           (credential_id IS NOT NULL AND subject IS NOT NULL AND btrim(subject) <> ''))
);
CREATE INDEX google_grant_memberships_member ON google_grant_memberships(member_id);

-- Execution roles recheck already dispatched work through SECURITY DEFINER
-- functions. Expose only the metadata needed to make those decisions.
CREATE VIEW public.authorized_oauth_grant_metadata AS
SELECT g.credential_id, g.provider, g.account, g.scopes, g.access_token_expires_at
FROM public.credential_oauth_grants g
WHERE g.provider NOT IN ('google_workspace', 'bigquery') OR EXISTS (
    SELECT 1 FROM public.google_grant_memberships b
    JOIN public.organization_members m ON m.id = b.member_id
    JOIN public.credentials c ON c.organization_id = m.organization_id AND c.id = b.credential_id
    WHERE b.credential_id = g.credential_id AND b.subject = g.account->>'ID'
);

-- Preserve the existing role, scope, revision and expiry checks from
-- migrations 22, 34 and 41. Only the OAuth metadata join changes.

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
    LEFT JOIN public.authorized_oauth_grant_metadata oauth ON oauth.credential_id = credential.id
    JOIN public.mcp_oauth_credentials access ON (access.grant_id, access.credential_hash) = (q.grant_id, q.credential_hash)
    WHERE req.id = $1 AND req.claim_token = $2
        AND ((req.kind = 'delegated_schema_introspection' AND source.type IN ('http', 'postgres'))
            OR (req.kind = 'delegated_mysql_schema_introspection' AND source.type = 'mysql'
                AND job.args #>> '{provider,mysql}' = 'true')
            OR (req.kind = 'delegated_hubspot_schema_introspection' AND source.type = 'hubspot'
                AND job.args #>> '{provider,hubspot}' = 'true')
            OR (req.kind = 'delegated_s3_schema_introspection' AND source.type = 's3'
                AND credential.kind = 'static_secret' AND credential.credential_type = 's3'
                AND job.args #>> '{provider,s3}' = 'true')
            OR (req.kind = 'delegated_ftp_schema_introspection' AND source.type = 'ftp'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'ftp'
                AND job.args #>> '{provider,ftp}' = 'true')
            OR (req.kind = 'delegated_mongodb_schema_introspection' AND source.type = 'mongodb' AND source.is_active
                AND credential.kind = 'static_secret' AND credential.credential_type = 'mongodb'
                AND job.args #>> '{provider,mongodb}' = 'true')
            OR (req.kind = 'delegated_snowflake_schema_introspection' AND source.type = 'snowflake' AND source.is_active
                AND credential.kind = 'static_secret' AND credential.credential_type = 'snowflake'
                AND job.args #>> '{provider,snowflake}' = 'true')
            OR (req.kind = 'delegated_git_schema_introspection' AND source.type = 'git'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND btrim(source.config->>'repo_url') ILIKE 'https://%' AND btrim(source.config->>'default_branch') <> ''
                AND job.args #>> '{provider,git}' = 'true')
            OR (req.kind = 'delegated_git_ssh_schema_introspection' AND source.type = 'git'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND (btrim(source.config->>'repo_url') ILIKE 'ssh://%' OR btrim(source.config->>'repo_url') ~ '^[^/@[:space:]]+@[^/:[:space:]]+:') AND btrim(source.config->>'default_branch') <> ''
                AND job.args #>> '{provider,git_ssh}' = 'true')
            OR (req.kind = 'delegated_github_schema_introspection' AND source.type = 'github' AND source.is_active
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND target.github_token_expires_at > clock_timestamp()
                AND EXISTS (SELECT 1 FROM public.github_app_installations i JOIN public.github_app_repositories r ON
                    (r.organization_id, r.installation_id) = (i.organization_id, i.id)
                    WHERE i.organization_id = org.id AND i.deleted_at IS NULL AND i.suspended_at IS NULL
                        AND i.installation_id::text = job.args #>> '{provider,github,installation_id}'
                        AND i.account_id::text = job.args #>> '{provider,github,account_id}'
                        AND r.removed_at IS NULL AND r.repository_id::text = source.config #>> '{repository,id}'
                        AND r.full_name = source.config #>> '{repository,full_name}'
                        AND 'https://github.com/' || r.full_name = source.config #>> '{repository,web_url}'))
            OR (req.kind = 'delegated_gitlab_schema_introspection' AND source.type = 'gitlab' AND source.is_active
                AND credential.kind = 'oauth2_grant' AND oauth.provider = 'gitlab'
                AND oauth.account->>'ID' ~ '^[1-9][0-9]*$'
                AND oauth.account->>'ID' = job.args #>> '{provider,gitlab_account_id}'
                AND oauth.scopes && ARRAY['read_api','api']::text[]
                AND oauth.scopes && ARRAY['read_repository','write_repository']::text[])
            OR (req.kind = 'delegated_workspace_schema_introspection' AND source.type = 'google_workspace' AND source.is_active
                AND credential.kind = 'oauth2_grant' AND oauth.provider = 'google_workspace'
                AND COALESCE(NULLIF(source.config->>'access_mode', ''), 'selected_files') = 'selected_files'
                AND btrim(oauth.account->>'ID') <> '' AND oauth.account->>'ID' = job.args #>> '{provider,workspace_account_id}'
                AND oauth.scopes @> ARRAY['openid','https://www.googleapis.com/auth/drive.file']::text[]
                AND oauth.scopes && ARRAY['email','https://www.googleapis.com/auth/userinfo.email']::text[]
                AND oauth.scopes <@ ARRAY['openid','email','https://www.googleapis.com/auth/userinfo.email','profile',
                    'https://www.googleapis.com/auth/userinfo.profile','https://www.googleapis.com/auth/drive.file']::text[])
            OR (req.kind = 'delegated_bigquery_schema_introspection' AND source.type = 'bigquery' AND source.is_active
                AND job.args #>> '{provider,bigquery}' = 'true'
                AND btrim(source.config->>'project_id') <> '' AND btrim(source.config->>'project_id') = source.config->>'project_id'
                AND COALESCE(source.config->>'allow_private_hosts', 'false') = 'false'
                AND COALESCE(NULLIF(source.config->>'base_url',''), 'https://bigquery.googleapis.com') = 'https://bigquery.googleapis.com'
                AND COALESCE(NULLIF(source.config->>'token_url',''), 'https://oauth2.googleapis.com/token') = 'https://oauth2.googleapis.com/token'
                AND ((credential.kind = 'static_secret' AND credential.credential_type = 'bigquery' AND COALESCE(job.args #>> '{provider,bigquery_account_id}', '') = '')
                    OR (credential.kind = 'oauth2_grant' AND oauth.provider = 'bigquery'
                        AND btrim(oauth.account->>'ID') <> '' AND oauth.account->>'ID' = job.args #>> '{provider,bigquery_account_id}'
                        AND oauth.scopes @> ARRAY['openid','https://www.googleapis.com/auth/bigquery']::text[]
                        AND oauth.scopes && ARRAY['email','https://www.googleapis.com/auth/userinfo.email']::text[]))))
        AND req.state = 'running' AND req.cancel_requested_at IS NULL
        AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND job.kind = 'data_source_schema_import' AND job.queue = 'data_source_schema_import_delegated_v2'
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
            AND (source.type IN ('http', 'gitlab', 'google_workspace', 'bigquery') OR (source.type = 'hubspot' AND oauth.account->>'ID' ~ '^[1-9][0-9]*$'))))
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
    LEFT JOIN public.authorized_oauth_grant_metadata oauth ON oauth.credential_id = credential.id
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
            OR (req.kind = 'delegated_mongodb_saved_query' AND source.type = 'mongodb'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'mongodb')
            OR (req.kind = 'delegated_snowflake_saved_query' AND source.type = 'snowflake'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'snowflake')
            OR (req.kind = 'delegated_git_saved_query' AND source.type = 'git'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND btrim(source.config->>'repo_url') ILIKE 'https://%' AND btrim(source.config->>'default_branch') <> '')
            OR (req.kind = 'delegated_git_ssh_saved_query' AND source.type = 'git'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND (btrim(source.config->>'repo_url') ILIKE 'ssh://%' OR btrim(source.config->>'repo_url') ~ '^[^/@[:space:]]+@[^/:[:space:]]+:') AND btrim(source.config->>'default_branch') <> '')
            OR (req.kind = 'delegated_github_saved_query' AND source.type = 'github'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND t.github_token_expires_at > clock_timestamp()
                AND EXISTS (SELECT 1 FROM public.github_app_installations i JOIN public.github_app_repositories r ON
                    (r.organization_id, r.installation_id) = (i.organization_id, i.id)
                    WHERE i.organization_id = org.id AND i.deleted_at IS NULL AND i.suspended_at IS NULL
                        AND i.installation_id = t.github_installation_id AND i.account_id = t.github_account_id
                        AND r.removed_at IS NULL AND r.repository_id::text = source.config #>> '{repository,id}'
                        AND r.full_name = source.config #>> '{repository,full_name}'
                        AND 'https://github.com/' || r.full_name = source.config #>> '{repository,web_url}'))
            OR (req.kind = 'delegated_gitlab_saved_query' AND source.type = 'gitlab'
                AND credential.kind = 'oauth2_grant' AND oauth.provider = 'gitlab'
                AND oauth.account->>'ID' ~ '^[1-9][0-9]*$'
                AND oauth.account->>'ID' = t.gitlab_account_id
                AND oauth.scopes && ARRAY['read_api','api']::text[]
                AND oauth.scopes && ARRAY['read_repository','write_repository']::text[])
            OR (req.kind = 'delegated_workspace_saved_query' AND source.type = 'google_workspace'
                AND credential.kind = 'oauth2_grant' AND oauth.provider = 'google_workspace'
                AND COALESCE(NULLIF(source.config->>'access_mode', ''), 'selected_files') = 'selected_files'
                AND btrim(oauth.account->>'ID') <> '' AND oauth.account->>'ID' = t.workspace_account_id
                AND oauth.scopes @> ARRAY['openid','https://www.googleapis.com/auth/drive.file']::text[]
                AND oauth.scopes && ARRAY['email','https://www.googleapis.com/auth/userinfo.email']::text[]
                AND oauth.scopes <@ ARRAY['openid','email','https://www.googleapis.com/auth/userinfo.email','profile',
                    'https://www.googleapis.com/auth/userinfo.profile','https://www.googleapis.com/auth/drive.file']::text[])
            OR (req.kind = 'delegated_bigquery_saved_query' AND source.type = 'bigquery'
                AND source.config->>'project_id' ~ '^[a-z0-9][a-z0-9-]*$'
                AND COALESCE(source.config->>'allow_private_hosts', 'false') = 'false'
                AND COALESCE(NULLIF(source.config->>'base_url',''), 'https://bigquery.googleapis.com') = 'https://bigquery.googleapis.com'
                AND COALESCE(NULLIF(source.config->>'token_url',''), 'https://oauth2.googleapis.com/token') = 'https://oauth2.googleapis.com/token'
                AND ((credential.kind = 'static_secret' AND credential.credential_type = 'bigquery' AND t.bigquery_account_id IS NULL)
                    OR (credential.kind = 'oauth2_grant' AND oauth.provider = 'bigquery'
                        AND btrim(oauth.account->>'ID') <> '' AND oauth.account->>'ID' = t.bigquery_account_id
                        AND oauth.scopes @> ARRAY['openid','https://www.googleapis.com/auth/bigquery']::text[]
                        AND oauth.scopes && ARRAY['email','https://www.googleapis.com/auth/userinfo.email']::text[])))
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
                    AND (source.type IN ('http', 'gitlab', 'google_workspace', 'bigquery') OR (source.type = 'hubspot' AND oauth.account->>'ID' ~ '^[1-9][0-9]*$')))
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

CREATE OR REPLACE FUNCTION public.claimed_standing_schema_authorization(
    request_id uuid, claim_token uuid, user_refresh_scope text, machine_refresh_scope text,
    user_create_scope text, user_update_scope text, machine_create_scope text, machine_update_scope text
) RETURNS jsonb
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH targets AS (
    SELECT standing.*, origin.operation, origin.operation_scope_key, origin.issuer, origin.audience,
        origin.user_grant_id, origin.machine_client_id, origin.principal_id
    FROM public.execution_requests req
    JOIN public.execution_schema_targets target ON target.request_id = req.id
    JOIN public.owned_standing_preflight_schema_jobs standing ON standing.job_id = target.standing_job_id
    JOIN public.pipeline_trigger_delegations origin
        ON (origin.pipeline_trigger_id, origin.trigger_revision) = (standing.trigger_id, standing.trigger_revision)
    JOIN public.river_job job ON job.id = standing.job_id
    JOIN public.organizations org ON org.id = req.organization_id AND org.id = standing.organization_id
    JOIN public.data_sources source ON source.id = req.scope_data_source_id AND source.id = standing.data_source_id
        AND source.organization_id = org.id
    JOIN public.credentials credential ON credential.id = source.credential_id AND credential.organization_id = org.id
    LEFT JOIN public.authorized_oauth_grant_metadata oauth ON oauth.credential_id = credential.id
    WHERE req.id = $1 AND req.claim_token = $2
        AND req.state = 'running' AND req.cancel_requested_at IS NULL
        AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND ((req.kind = 'delegated_schema_introspection' AND source.type IN ('http', 'postgres'))
            OR (req.kind = 'delegated_mysql_schema_introspection' AND source.type = 'mysql'
                AND job.args #>> '{provider,mysql}' = 'true')
            OR (req.kind = 'delegated_hubspot_schema_introspection' AND source.type = 'hubspot'
                AND job.args #>> '{provider,hubspot}' = 'true')
            OR (req.kind = 'delegated_s3_schema_introspection' AND source.type = 's3'
                AND credential.kind = 'static_secret' AND credential.credential_type = 's3'
                AND job.args #>> '{provider,s3}' = 'true')
            OR (req.kind = 'delegated_ftp_schema_introspection' AND source.type = 'ftp'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'ftp'
                AND job.args #>> '{provider,ftp}' = 'true')
            OR (req.kind = 'delegated_mongodb_schema_introspection' AND source.type = 'mongodb' AND source.is_active
                AND credential.kind = 'static_secret' AND credential.credential_type = 'mongodb'
                AND job.args #>> '{provider,mongodb}' = 'true')
            OR (req.kind = 'delegated_snowflake_schema_introspection' AND source.type = 'snowflake' AND source.is_active
                AND credential.kind = 'static_secret' AND credential.credential_type = 'snowflake'
                AND job.args #>> '{provider,snowflake}' = 'true')
            OR (req.kind = 'delegated_git_schema_introspection' AND source.type = 'git'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND btrim(source.config->>'repo_url') ILIKE 'https://%' AND btrim(source.config->>'default_branch') <> ''
                AND job.args #>> '{provider,git}' = 'true')
            OR (req.kind = 'delegated_git_ssh_schema_introspection' AND source.type = 'git'
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND (btrim(source.config->>'repo_url') ILIKE 'ssh://%' OR btrim(source.config->>'repo_url') ~ '^[^/@[:space:]]+@[^/:[:space:]]+:') AND btrim(source.config->>'default_branch') <> ''
                AND job.args #>> '{provider,git_ssh}' = 'true')
            OR (req.kind = 'delegated_github_schema_introspection' AND source.type = 'github' AND source.is_active
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND target.github_token_expires_at > clock_timestamp()
                AND EXISTS (SELECT 1 FROM public.github_app_installations i JOIN public.github_app_repositories r ON
                    (r.organization_id, r.installation_id) = (i.organization_id, i.id)
                    WHERE i.organization_id = org.id AND i.deleted_at IS NULL AND i.suspended_at IS NULL
                        AND i.installation_id::text = job.args #>> '{provider,github,installation_id}'
                        AND i.account_id::text = job.args #>> '{provider,github,account_id}'
                        AND r.removed_at IS NULL AND r.repository_id::text = source.config #>> '{repository,id}'
                        AND r.full_name = source.config #>> '{repository,full_name}'
                        AND 'https://github.com/' || r.full_name = source.config #>> '{repository,web_url}'))
            OR (req.kind = 'delegated_gitlab_schema_introspection' AND source.type = 'gitlab' AND source.is_active
                AND credential.kind = 'oauth2_grant' AND oauth.provider = 'gitlab'
                AND oauth.account->>'ID' ~ '^[1-9][0-9]*$'
                AND oauth.account->>'ID' = job.args #>> '{provider,gitlab_account_id}'
                AND oauth.scopes && ARRAY['read_api','api']::text[]
                AND oauth.scopes && ARRAY['read_repository','write_repository']::text[])
            OR (req.kind = 'delegated_workspace_schema_introspection' AND source.type = 'google_workspace' AND source.is_active
                AND credential.kind = 'oauth2_grant' AND oauth.provider = 'google_workspace'
                AND COALESCE(NULLIF(source.config->>'access_mode', ''), 'selected_files') = 'selected_files'
                AND btrim(oauth.account->>'ID') <> '' AND oauth.account->>'ID' = job.args #>> '{provider,workspace_account_id}'
                AND oauth.scopes @> ARRAY['openid','https://www.googleapis.com/auth/drive.file']::text[]
                AND oauth.scopes && ARRAY['email','https://www.googleapis.com/auth/userinfo.email']::text[]
                AND oauth.scopes <@ ARRAY['openid','email','https://www.googleapis.com/auth/userinfo.email','profile',
                    'https://www.googleapis.com/auth/userinfo.profile','https://www.googleapis.com/auth/drive.file']::text[])
            OR (req.kind = 'delegated_bigquery_schema_introspection' AND source.type = 'bigquery' AND source.is_active
                AND job.args #>> '{provider,bigquery}' = 'true'
                AND btrim(source.config->>'project_id') <> '' AND btrim(source.config->>'project_id') = source.config->>'project_id'
                AND COALESCE(source.config->>'allow_private_hosts', 'false') = 'false'
                AND COALESCE(NULLIF(source.config->>'base_url',''), 'https://bigquery.googleapis.com') = 'https://bigquery.googleapis.com'
                AND COALESCE(NULLIF(source.config->>'token_url',''), 'https://oauth2.googleapis.com/token') = 'https://oauth2.googleapis.com/token'
                AND ((credential.kind = 'static_secret' AND credential.credential_type = 'bigquery' AND COALESCE(job.args #>> '{provider,bigquery_account_id}', '') = '')
                    OR (credential.kind = 'oauth2_grant' AND oauth.provider = 'bigquery'
                        AND btrim(oauth.account->>'ID') <> '' AND oauth.account->>'ID' = job.args #>> '{provider,bigquery_account_id}'
                        AND oauth.scopes @> ARRAY['openid','https://www.googleapis.com/auth/bigquery']::text[]
                        AND oauth.scopes && ARRAY['email','https://www.googleapis.com/auth/userinfo.email']::text[]))))
        AND source.connection_test_revision = (job.args #>> '{provider,connection_revision}')::bigint + CASE
            WHEN credential.kind = 'oauth2_grant' AND credential.updated_at <> (split_part(job.args #>> '{provider,credential_version}', '/', 2))::timestamptz
            THEN 1 ELSE 0 END
        AND encode(sha256(convert_to(source.config::text, 'UTF8')), 'hex') = job.args #>> '{provider,config_digest}'
        AND credential.slug = split_part(job.args #>> '{provider,credential_version}', '/', 1)
        AND credential.updated_at = target.credential_updated_at AND credential.status = 'active' AND credential.revoked_at IS NULL
        AND (credential.kind = 'static_secret' OR (credential.kind = 'oauth2_grant' AND oauth.provider = source.type
            AND oauth.access_token_expires_at > clock_timestamp()
            AND (source.type IN ('http', 'gitlab', 'google_workspace', 'bigquery') OR (source.type = 'hubspot' AND oauth.account->>'ID' ~ '^[1-9][0-9]*$'))))
), principals AS (
    SELECT t.*, g.user_slug AS user_slug, ''::text AS key_slug
    FROM targets t JOIN public.active_mcp_oauth_user_grants g ON (g.grant_id, g.issuer, g.audience) =
        (t.user_grant_id, t.issuer, t.audience)
    WHERE g.organization_slug = t.org_slug AND t.principal_id = 'member:' || g.member_id::text
        AND t.operation_scope_key = CASE t.operation WHEN 'createPipelineTrigger' THEN $5 ELSE $6 END
        AND t.operation_scope_key = ANY(g.operation_scope_keys)
        AND t.refresh_scope_key = $3 AND t.refresh_scope_key = ANY(g.operation_scope_keys)
    UNION ALL
    SELECT t.*, ''::text AS user_slug, g.api_key_slug AS key_slug
    FROM targets t JOIN public.active_mcp_oauth_machine_clients g ON (g.client_id, g.issuer, g.audience) =
        (t.machine_client_id, t.issuer, t.audience)
    WHERE g.organization_slug = t.org_slug AND t.principal_id = 'api_key:' || g.api_key_id::text
        AND t.operation_scope_key = CASE t.operation WHEN 'createPipelineTrigger' THEN $7 ELSE $8 END
        AND t.operation_scope_key = ANY(g.operation_scope_keys)
        AND t.refresh_scope_key = $4 AND t.refresh_scope_key = ANY(g.operation_scope_keys)
), resolved AS MATERIALIZED (
    SELECT principal.organization_id, principal.principal_id, principal.operation,
        checks.kind, checks.expected_id, checks.allowed_permissions,
        public.authorization_facts(principal.org_slug::text, principal.user_slug::text, principal.key_slug::text,
            checks.kind, checks.slug, checks.project, checks.environment, '') AS facts
    FROM principals principal
    CROSS JOIN LATERAL (VALUES
        ('datasources', principal.data_source_slug::text, '', '', 'datasources:' || principal.data_source_id::text,
            ARRAY['*:*','datasources:*','datasources:update']),
        ('deployed_pipelines', principal.pipeline_slug::text, principal.project_slug::text, principal.environment_slug::text,
            'pipelines:' || principal.pipeline_id::text, ARRAY['*:*','pipelines:*','pipelines:execute']),
        (CASE principal.operation WHEN 'createPipelineTrigger' THEN 'project_environments' ELSE 'pipeline_triggers' END,
            CASE principal.operation WHEN 'createPipelineTrigger' THEN '' ELSE principal.trigger_slug::text END,
            principal.project_slug::text, principal.environment_slug::text,
            CASE principal.operation WHEN 'createPipelineTrigger' THEN 'project_environments:' || principal.project_environment_id::text
                ELSE 'pipeline_triggers:' || principal.trigger_id::text END,
            CASE principal.operation WHEN 'createPipelineTrigger' THEN ARRAY['*:*','pipeline_triggers:*','pipeline_triggers:create']
                ELSE ARRAY['*:*','pipeline_triggers:*','pipeline_triggers:update'] END)
    ) AS checks(kind, slug, project, environment, expected_id, allowed_permissions)
), filtered AS (
    SELECT operation, kind, jsonb_set(facts - 'owner_slug' - 'api_key_role_slug',
        '{bindings}', COALESCE((
            SELECT jsonb_agg(jsonb_build_object('scope', b->'scope', 'scope_id', b->'scope_id', 'permissions', jsonb_build_array(p)))
            FROM jsonb_array_elements(facts->'bindings') b
            CROSS JOIN LATERAL jsonb_array_elements_text(b->'permissions') p
            WHERE p = ANY(allowed_permissions) AND (
                b->>'scope_id' = CASE b->>'scope' WHEN 'organization' THEN facts->>'organization_id'
                    WHEN 'environment' THEN facts->>'environment_id' WHEN 'project' THEN facts->>'project_id'
                    WHEN 'resource' THEN facts->>'target_id' END
                OR (b->>'scope' = 'resource' AND (facts->'ancestor_ids') ? (b->>'scope_id'))
            )
        ), '[]'::jsonb)) AS facts
    FROM resolved
    WHERE facts->>'target_id' = expected_id AND facts->>'principal_id' = principal_id
        AND facts->>'organization_id' = organization_id::text
)
SELECT jsonb_object_agg(kind, facts) || jsonb_build_object('trigger_operation', max(operation)) FROM filtered;
$$;
REVOKE ALL ON FUNCTION public.claimed_standing_schema_authorization(uuid, uuid, text, text, text, text, text, text) FROM PUBLIC;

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
    LEFT JOIN public.authorized_oauth_grant_metadata oauth ON oauth.credential_id = credential.id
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
