ALTER TABLE public.standing_preflight_schema_jobs
    ADD COLUMN refresh_scope_key text CHECK (refresh_scope_key <> '');

-- Share exact standing worker ownership between the schema service and isolated executor.
CREATE VIEW public.owned_standing_preflight_schema_jobs AS
SELECT child.id AS job_id, child.args AS request_args, org.id AS organization_id, bound.refresh_scope_key,
    org.slug AS org_slug, project.slug AS project_slug, env.slug AS environment_slug,
    trigger.slug AS trigger_slug, trigger.pipeline_slug, trigger.revision AS trigger_revision,
    trigger.id AS trigger_id, trigger.pipeline_id, pe.id AS project_environment_id,
    ds.slug AS data_source_slug, ds.id AS data_source_id
FROM standing_preflight_schema_jobs bound
JOIN pipeline_schedule_preflights pf
    ON (pf.pipeline_trigger_id, pf.trigger_revision, pf.scheduled_fire_at) =
        (bound.pipeline_trigger_id, bound.trigger_revision, bound.scheduled_fire_at)
JOIN pipeline_triggers trigger ON (trigger.id, trigger.revision) = (pf.pipeline_trigger_id, pf.trigger_revision)
JOIN project_environments pe ON (pe.id, pe.project_id) = (trigger.project_environment_id, trigger.project_id)
JOIN projects project ON (project.id, project.organization_id) = (pe.project_id, pe.organization_id)
JOIN organizations org ON org.id = pe.organization_id
JOIN environments env ON (env.id, env.organization_id) = (pe.environment_id, pe.organization_id)
JOIN river_job parent ON parent.id = bound.preflight_job_id
JOIN river_job child ON child.id = bound.job_id
JOIN data_sources ds ON (ds.id, ds.organization_id) = (bound.data_source_id, org.id)
WHERE child.state = 'running' AND bound.refresh_scope_key IS NOT NULL
    AND child.kind = 'data_source_schema_import' AND child.queue = 'data_source_schema_import_standing_v1'
    AND NOT (child.metadata ? 'cancel_attempted_at')
    AND child.args->>'delegated' = 'true' AND child.args->>'standing_preflight' = 'true'
    AND sha256(convert_to(child.args::text, 'UTF8')) = bound.request_digest
    AND child.args->>'organization_slug' = org.slug AND child.args->>'data_source_slug' = ds.slug
    AND ds.deleted_at IS NULL AND ds.schema_import_status = 'importing' AND ds.schema_import_attempt_id = child.args->>'attempt_id'
    AND trigger.enabled AND trigger.trigger_type = 'schedule' AND trigger.pipeline_slug = pf.pipeline_slug
    AND pe.deleted_at IS NULL AND env.deleted_at IS NULL
    AND pf.worker_job_id = bound.preflight_job_id AND pf.completed_at IS NULL AND pf.scheduled_fire_at > clock_timestamp()
    AND parent.kind = 'pipeline_schedule_preflight' AND parent.state IN ('available', 'running', 'scheduled', 'retryable')
    AND NOT (parent.metadata ? 'cancel_attempted_at')
    AND parent.args @> jsonb_build_object('organization_slug', org.slug, 'project_slug', project.slug,
        'environment_slug', env.slug, 'trigger_slug', trigger.slug, 'trigger_revision', trigger.revision)
    AND CASE WHEN pg_input_is_valid(parent.args->>'scheduled_fire_at', 'timestamp with time zone')
        THEN (parent.args->>'scheduled_fire_at')::timestamptz = pf.scheduled_fire_at ELSE false END
    AND CASE WHEN pg_input_is_valid(pf.schema_refreshes->>ds.slug::text, 'timestamp with time zone')
        THEN (pf.schema_refreshes->>ds.slug::text)::timestamptz = ds.schema_import_started_at ELSE false END;

ALTER TABLE public.execution_schema_targets
    ALTER COLUMN job_id DROP NOT NULL,
    ADD COLUMN standing_job_id bigint REFERENCES public.standing_preflight_schema_jobs(job_id) ON DELETE CASCADE,
    ADD CONSTRAINT chk_execution_schema_target_authority CHECK (num_nonnulls(job_id, standing_job_id) = 1);

-- Return only the policy grants needed for a claimed standing schema request.
CREATE FUNCTION public.claimed_standing_schema_authorization(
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
    LEFT JOIN public.credential_oauth_grants oauth ON oauth.credential_id = credential.id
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
