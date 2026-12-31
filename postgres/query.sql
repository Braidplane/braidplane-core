-- name: IsUserSlugReserved :one
SELECT EXISTS (SELECT 1 FROM users WHERE slug = sqlc.arg('user_slug'))::boolean;

-- name: OrganizationDeletionBlocked :one
-- Keep existing queue rows pinned through deletion so a completed job cannot
-- be retried between the processing check and removal.
WITH jobs AS MATERIALIZED (
    SELECT state, attempted_at FROM river_job
    WHERE args->>'organization_slug' = sqlc.arg('org_slug')::text
        OR args->>'org_slug' = sqlc.arg('org_slug')::text
        OR args->>'organization' = sqlc.arg('org_slug')::text
    ORDER BY id FOR UPDATE
)
SELECT EXISTS (SELECT 1 FROM projects WHERE organization_id = o.id)
    OR EXISTS (SELECT 1 FROM data_sources WHERE organization_id = o.id AND deleted_at IS NULL)
    OR EXISTS (SELECT 1 FROM snowflake_wif_bindings WHERE organization_id = o.id)
    OR EXISTS (SELECT 1 FROM execution_requests WHERE organization_id = o.id
        AND (state NOT IN ('succeeded', 'failed', 'cancelled') OR (state = 'cancelled' AND started_at IS NOT NULL)))
    OR EXISTS (
        SELECT 1 FROM jobs
        WHERE (state NOT IN ('completed', 'cancelled', 'discarded') OR (state = 'cancelled' AND attempted_at IS NOT NULL))
    ) AS blocked
FROM organizations o WHERE o.slug = sqlc.arg('org_slug');


-- name: DeleteOrganization :execrows
WITH target AS MATERIALIZED (
    SELECT id FROM organizations WHERE slug = sqlc.arg('org_slug')
), executions AS (
    DELETE FROM execution_requests WHERE organization_id IN (SELECT id FROM target) RETURNING id
), jobs AS (
    DELETE FROM river_job WHERE args->>'organization_slug' = sqlc.arg('org_slug')::text
        OR args->>'org_slug' = sqlc.arg('org_slug')::text
        OR args->>'organization' = sqlc.arg('org_slug')::text
    RETURNING id
), sources AS (
    DELETE FROM data_sources WHERE organization_id IN (SELECT id FROM target) RETURNING id
), installs AS (
    DELETE FROM credential_oauth_installs WHERE organization_id IN (SELECT id FROM target) RETURNING id
), destinations AS (
    DELETE FROM alert_destinations WHERE organization_id IN (SELECT id FROM target) RETURNING id
), environments AS (
    DELETE FROM environments WHERE organization_id IN (SELECT id FROM target) RETURNING id
), keys AS (
    DELETE FROM api_keys WHERE organization_id IN (SELECT id FROM target) RETURNING id
), invitations AS (
    DELETE FROM organization_member_invitations WHERE organization_id IN (SELECT id FROM target) RETURNING id
), members AS (
    DELETE FROM organization_members WHERE organization_id IN (SELECT id FROM target) RETURNING id
)
DELETE FROM organizations WHERE id IN (SELECT id FROM target)
    AND (SELECT count(*) FROM executions) >= 0
    AND (SELECT count(*) FROM jobs) >= 0
    AND (SELECT count(*) FROM sources) >= 0
    AND (SELECT count(*) FROM installs) >= 0
    AND (SELECT count(*) FROM destinations) >= 0
    AND (SELECT count(*) FROM environments) >= 0
    AND (SELECT count(*) FROM keys) >= 0
    AND (SELECT count(*) FROM invitations) >= 0
    AND (SELECT count(*) FROM members) >= 0;

-- name: LockAccountForDeletion :one
SELECT u.id, u.slug, u.email, u.deleted_at
FROM users u WHERE u.slug = sqlc.arg('user_slug') FOR UPDATE OF u;

-- name: LockDeletionSubjectByID :one
SELECT u.id, u.slug, u.email, u.deleted_at
FROM users u WHERE u.id = sqlc.arg('user_id') FOR UPDATE OF u;

-- name: FindAccountDeletionRequest :one
SELECT * FROM account_deletion_requests WHERE user_id = sqlc.arg('user_id');

-- name: LockAccountDeletionRequest :one
SELECT * FROM account_deletion_requests WHERE slug = sqlc.arg('request_slug') FOR UPDATE;

-- name: CreateAccountDeletionRequest :one
INSERT INTO account_deletion_requests (slug, user_id)
VALUES (sqlc.arg('request_slug'), sqlc.arg('user_id')) RETURNING *;

-- name: CompleteAccountDeletionRequest :one
UPDATE account_deletion_requests SET state = 'completed', user_id = NULL,
    completed_at = CURRENT_TIMESTAMP, failure_code = NULL
WHERE id = sqlc.arg('request_id') RETURNING *;

-- name: FailAccountDeletionRequest :exec
UPDATE account_deletion_requests SET state = 'failed', failure_code = 'deletion_failed'
WHERE slug = sqlc.arg('request_slug') AND state <> 'completed';

-- name: LockAccountDeletionOrganizations :many
SELECT o.slug, r.slug AS role_slug
FROM organizations o
JOIN organization_members m ON m.organization_id = o.id
JOIN roles r ON r.id = m.role_id
WHERE m.user_id = sqlc.arg('user_id')
ORDER BY o.id FOR UPDATE OF o;

-- name: HasOtherAccountDeletionAdmin :one
SELECT EXISTS (
    SELECT 1 FROM organization_members m
    JOIN organizations o ON o.id = m.organization_id
    JOIN roles r ON r.id = m.role_id
    JOIN users u ON u.id = m.user_id
    WHERE o.slug = sqlc.arg('org_slug') AND r.slug = 'admin'
        AND u.id <> sqlc.arg('user_id') AND u.deleted_at IS NULL
)::boolean;

-- name: HasOtherAccountDeletionMember :one
SELECT EXISTS (
    SELECT 1 FROM organization_members m
    JOIN organizations o ON o.id = m.organization_id
    JOIN users u ON u.id = m.user_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND u.id <> sqlc.arg('user_id') AND u.deleted_at IS NULL
)::boolean;

-- name: DeleteAccountPATs :exec
DELETE FROM personal_access_tokens WHERE user_id = sqlc.arg('user_id');

-- name: DeleteAccountMFAChallenges :exec
DELETE FROM user_mfa_challenges WHERE user_id = sqlc.arg('user_id');

-- name: DeleteAccountMemberships :exec
DELETE FROM organization_members WHERE user_id = sqlc.arg('user_id');

-- name: RevokeAccountPendingInvitations :exec
DELETE FROM organization_member_invitations
WHERE status = 'pending' AND lower(email COLLATE pg_catalog.pg_c_utf8) =
    lower(sqlc.arg('email')::text COLLATE pg_catalog.pg_c_utf8);

-- name: CancelAccountExecutionRequests :exec
UPDATE execution_requests
SET cancel_requested_at = COALESCE(cancel_requested_at, CURRENT_TIMESTAMP),
    state = CASE WHEN state = 'pending' THEN 'cancelled' ELSE state END,
    completed_at = CASE WHEN state = 'pending' THEN CURRENT_TIMESTAMP ELSE completed_at END,
    updated_at = CURRENT_TIMESTAMP
WHERE initiating_user_id = sqlc.arg('user_id') AND state IN ('pending', 'running');

-- name: RevokeAccount :exec
UPDATE users SET deleted_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP,
    password = NULL, oidc_provider = NULL, oidc_provider_id = NULL
WHERE id = sqlc.arg('user_id');

-- name: AccountDeletionProcessingPending :one
WITH jobs AS MATERIALIZED (
    SELECT state, attempted_at FROM river_job
    WHERE (kind IN ('pipeline_git_write_file', 'pipeline_git_delete_file') AND args->>'initiating_user_slug' = sqlc.arg('user_slug')::text)
        OR ((kind IN ('pipeline_git_publish_proposal', 'pipeline_git_refresh_proposal') AND args->>'member_slug' = sqlc.arg('user_slug')::text)
        OR (kind = 'pipeline_run_execution' AND args->'actor'->>'Type' = 'user' AND args->'actor'->>'Slug' = sqlc.arg('user_slug')::text)
        OR (kind = 'email_send' AND args->'user'->>'slug' = sqlc.arg('user_slug')::text))
    ORDER BY id FOR UPDATE
)
SELECT EXISTS (
    SELECT 1 FROM execution_requests WHERE initiating_user_id = sqlc.arg('user_id')
        AND (state NOT IN ('succeeded', 'failed', 'cancelled') OR (state = 'cancelled' AND started_at IS NOT NULL))
) OR EXISTS (
    SELECT 1 FROM jobs WHERE state NOT IN ('completed', 'cancelled', 'discarded')
        OR (state = 'cancelled' AND attempted_at IS NOT NULL)
) AS pending;


-- name: AccountDeletionLegacyProcessingPending :one
SELECT EXISTS (
    SELECT 1 FROM execution_requests e JOIN organization_members m ON m.organization_id = e.organization_id
    WHERE m.user_id = sqlc.arg('user_id') AND e.initiating_user_id IS NULL
        AND (e.state NOT IN ('succeeded', 'failed', 'cancelled') OR (e.state = 'cancelled' AND e.started_at IS NOT NULL))
) OR EXISTS (
    SELECT 1 FROM river_job j
    JOIN organizations o ON o.slug = j.args->>'organization_slug'
    JOIN organization_members m ON m.organization_id = o.id
    WHERE m.user_id = sqlc.arg('user_id') AND j.state NOT IN ('completed', 'cancelled', 'discarded')
        AND ((j.kind IN ('pipeline_git_write_file', 'pipeline_git_delete_file') AND COALESCE(j.args->>'initiating_user_slug', '') = '')
            OR (j.kind IN ('pipeline_git_publish_proposal', 'pipeline_git_refresh_proposal') AND COALESCE(j.args->>'member_slug', '') = ''))
) AS pending;

-- name: HardDeleteAccount :execrows
WITH executions AS (
    DELETE FROM execution_requests WHERE initiating_user_id = sqlc.arg('user_id') RETURNING id
), jobs AS (
    DELETE FROM river_job
    WHERE (kind IN ('pipeline_git_write_file', 'pipeline_git_delete_file') AND args->>'initiating_user_slug' = sqlc.arg('user_slug')::text)
        OR ((kind IN ('pipeline_git_publish_proposal', 'pipeline_git_refresh_proposal') AND args->>'member_slug' = sqlc.arg('user_slug')::text)
        OR (kind = 'pipeline_run_execution' AND args->'actor'->>'Type' = 'user' AND args->'actor'->>'Slug' = sqlc.arg('user_slug')::text)
        OR (kind = 'email_send' AND args->'user'->>'slug' = sqlc.arg('user_slug')::text))
    RETURNING id
), invitations AS (
    DELETE FROM organization_member_invitations WHERE accepted_by_user_id = sqlc.arg('user_id') RETURNING id
)
DELETE FROM users WHERE id = sqlc.arg('user_id') AND deleted_at IS NOT NULL
    AND (SELECT count(*) FROM executions) >= 0
    AND (SELECT count(*) FROM jobs) >= 0
    AND (SELECT count(*) FROM invitations) >= 0;

-- name: BindExecutionRequestUser :execrows
WITH active_user AS (
    SELECT id FROM users
    WHERE slug = sqlc.arg('user_slug') AND deleted_at IS NULL
    FOR SHARE
)
UPDATE execution_requests request
SET initiating_user_id = active_user.id
FROM active_user, organizations organization
WHERE request.id = sqlc.arg('request_id')::text::uuid
    AND request.organization_id = organization.id
    AND organization.slug = sqlc.arg('org_slug')
    AND request.state = 'pending'
    AND request.initiating_user_id IS NULL;

-- name: PollExecutionResponse :one
WITH observation AS MATERIALIZED (SELECT clock_timestamp() AS at)
SELECT r.state, r.kind, r.cancel_requested_at, r.queue_deadline_at,
       (CASE WHEN r.expires_at > observation.at AND r.state IN ('succeeded', 'failed') AND r.kind IN ('query', 'delegated_saved_query', 'delegated_pipeline_connector', 'delegated_pipeline_github_read', 'delegated_pipeline_gitlab_read', 'delegated_pipeline_bigquery')
             THEN r.request_ciphertext END)::bytea AS request_ciphertext,
       (CASE WHEN r.expires_at > observation.at AND r.state IN ('succeeded', 'failed')
             THEN r.result_ciphertext END)::bytea AS result_ciphertext
FROM execution_requests r
JOIN organizations o ON o.id = r.organization_id
CROSS JOIN observation
WHERE r.id = sqlc.arg('request_id')::uuid AND o.slug = sqlc.arg('org_slug');

-- name: LockExecutionInitiatingAccount :one
SELECT EXISTS (
    SELECT 1 FROM users WHERE slug = sqlc.arg('user_slug') AND deleted_at IS NULL FOR SHARE
);

-- name: LockAccountJobs :many
-- Account removal crosses memberships but cancels only the subject's own jobs.
SELECT id FROM river_job
WHERE state NOT IN ('cancelled', 'completed', 'discarded')
    AND ((kind IN ('pipeline_git_write_file', 'pipeline_git_delete_file') AND args->>'initiating_user_slug' = sqlc.arg('user_slug')::text)
        OR ((kind IN ('pipeline_git_publish_proposal', 'pipeline_git_refresh_proposal') AND args->>'member_slug' = sqlc.arg('user_slug')::text)
        OR (kind = 'pipeline_run_execution' AND args->'actor'->>'Type' = 'user' AND args->'actor'->>'Slug' = sqlc.arg('user_slug')::text)
        OR (kind = 'email_send' AND args->'user'->>'slug' = sqlc.arg('user_slug')::text)))
ORDER BY id FOR UPDATE;

-- name: LockExpiredExecutionInputs :one
-- Lock parent requests first; a later statement must recheck committed pins.
-- A fixed database cutoff excludes inputs that expire after this lock scan.
WITH cutoff AS MATERIALIZED (SELECT clock_timestamp() AS at),
locked AS MATERIALIZED (
    SELECT request.id
    FROM execution_requests request
    LEFT JOIN retained_file_streams stream ON stream.request_id=request.id
    CROSS JOIN cutoff
    WHERE request.expires_at <= cutoff.at OR stream.expires_at <= cutoff.at
    ORDER BY request.id
    FOR UPDATE OF request
)
SELECT cutoff.at AS cutoff, count(locked.id)::bigint AS locked_count
FROM cutoff LEFT JOIN locked ON TRUE
WHERE current_setting('transaction_isolation')='read committed'
GROUP BY cutoff.at;

-- name: ExpireExecutionRequests :one
-- Payload expiry must not erase an unresolved processing obligation. A lease
-- can mark started work cancelled without acknowledgement from its executor.
WITH expired_files AS (
    DELETE FROM retained_file_streams
    WHERE expires_at <= sqlc.arg('cutoff')::timestamptz
        AND NOT EXISTS (SELECT 1 FROM pipeline_checkpoint_file_retention pin
            WHERE pin.request_id=retained_file_streams.request_id AND pin.expires_at > sqlc.arg('cutoff')::timestamptz)
    RETURNING request_id
), expired AS MATERIALIZED (
    -- The snapshot still includes streams deleted above. Only surviving
    -- streams need their parent identity to prevent cascading file deletion.
    SELECT r.id,
        (r.state NOT IN ('pending', 'succeeded', 'failed')
            AND (r.state <> 'cancelled' OR r.started_at IS NOT NULL)) AS unresolved,
        (f.request_id IS NOT NULL AND gone.request_id IS NULL) AS keep_file
    FROM execution_requests r
    LEFT JOIN retained_file_streams f ON f.request_id=r.id
    LEFT JOIN expired_files gone ON gone.request_id=r.id
    WHERE r.expires_at <= sqlc.arg('cutoff')::timestamptz
), scrubbed AS (
    UPDATE execution_requests r
    SET request_ciphertext = ''::bytea, result_ciphertext = NULL,
        cancel_requested_at = CASE WHEN e.unresolved THEN COALESCE(r.cancel_requested_at, clock_timestamp())
                                   ELSE r.cancel_requested_at END,
        updated_at = clock_timestamp()
    FROM expired e
    WHERE r.id=e.id AND (e.unresolved OR e.keep_file)
        AND (octet_length(r.request_ciphertext) > 0 OR r.result_ciphertext IS NOT NULL
            OR (e.unresolved AND r.cancel_requested_at IS NULL))
    RETURNING r.id
), deleted AS (
    DELETE FROM execution_requests r USING expired e
    WHERE r.id=e.id AND NOT e.unresolved AND NOT e.keep_file
    RETURNING r.id
)
SELECT count(*) FROM deleted;

-- name: CreateUser :one
INSERT INTO
    users (
        slug,
        email,
        full_name,
        password,
        role,
        locale,
        pending_invitation_signup
    )
SELECT
    sqlc.arg ('slug'),
    lower(sqlc.arg ('email')::text COLLATE pg_catalog.pg_c_utf8),
    sqlc.arg ('full_name'),
    sqlc.arg ('password'),
    sqlc.arg ('role')::text,
    sqlc.arg ('locale'),
    sqlc.arg ('pending_invitation_signup')::boolean
WHERE NOT EXISTS (
    SELECT 1 FROM users WHERE lower(email COLLATE pg_catalog.pg_c_utf8) =
        lower(sqlc.arg ('email')::text COLLATE pg_catalog.pg_c_utf8)
)
ON CONFLICT (email) DO NOTHING
RETURNING
    *;

-- name: FindUserByEmail :one
SELECT *
FROM users
WHERE id = COALESCE(
    (SELECT id FROM users WHERE email = sqlc.arg ('email') AND deleted_at IS NULL),
    (SELECT min(id) FROM users
     WHERE lower(email COLLATE pg_catalog.pg_c_utf8) =
         lower(sqlc.arg ('email')::text COLLATE pg_catalog.pg_c_utf8) AND deleted_at IS NULL
     HAVING count(*) = 1)
)
AND deleted_at IS NULL
FOR UPDATE;

-- name: FindUserBySlug :one
SELECT * FROM users WHERE slug = sqlc.arg ('slug') AND deleted_at IS NULL;

-- name: FindUserBySlugForUpdate :one
SELECT * FROM users WHERE slug = sqlc.arg ('slug') AND deleted_at IS NULL FOR UPDATE;

-- name: LockInstanceAdminRoleChanges :exec
SELECT pg_advisory_xact_lock(hashtextextended('instance-admin-role-changes', 0));

-- name: FindInstanceAdminUserForUpdate :one
SELECT slug, role, verified_at
FROM users
WHERE slug = sqlc.arg('slug') AND deleted_at IS NULL
FOR UPDATE;

-- name: CountSuperAdmins :one
SELECT count(*)
FROM users
WHERE role = 'super_admin' AND deleted_at IS NULL;

-- name: SetInstanceAdminUserRole :execrows
UPDATE users
SET role = sqlc.arg('role')::text, updated_at = NOW()
WHERE slug = sqlc.arg('slug') AND deleted_at IS NULL;

-- name: CreateInstanceAdminAudit :exec
INSERT INTO instance_admin_audits (
    target_user_slug,
    previous_role,
    new_role,
    operator_identity
) VALUES (
    sqlc.arg('target_user_slug'),
    sqlc.arg('previous_role'),
    sqlc.arg('new_role'),
    current_user
);

-- name: CreateOIDCUser :one
INSERT INTO
    users (
        slug,
        email,
        full_name,
        oidc_provider,
        oidc_provider_id,
        avatar_url,
        role,
        verified_at,
        locale
    )
SELECT
    sqlc.arg ('slug'),
    lower(sqlc.arg ('email')::text COLLATE pg_catalog.pg_c_utf8),
    sqlc.arg ('full_name'),
    sqlc.arg ('oidc_provider')::text,
    sqlc.arg ('oidc_provider_id'),
    sqlc.arg ('avatar_url'),
    sqlc.arg ('role')::text,
    sqlc.arg ('verified_at'),
    sqlc.arg ('locale')
WHERE NOT EXISTS (
    SELECT 1 FROM users WHERE lower(email COLLATE pg_catalog.pg_c_utf8) =
        lower(sqlc.arg ('email')::text COLLATE pg_catalog.pg_c_utf8)
)
ON CONFLICT (email) DO NOTHING
RETURNING
    *;

-- name: FindUserByOIDCProvider :one
SELECT *
FROM users
WHERE
    oidc_provider = sqlc.arg ('oidc_provider')::text
    AND oidc_provider_id = sqlc.arg('oidc_provider_id')
    AND deleted_at IS NULL
LIMIT 1;

-- name: CreateEmailVerificationToken :exec
UPDATE users
SET
    email_verification_token_hash = sqlc.arg('email_verification_token_hash'),
    email_verification_token_expires_at = sqlc.arg('email_verification_token_expires_at'),
    updated_at = NOW()
WHERE
    slug = sqlc.arg('slug') AND deleted_at IS NULL;

-- name: CreatePasswordResetToken :exec
UPDATE users
SET
    password_reset_token_hash = sqlc.arg('password_reset_token_hash'),
    password_reset_token_expires_at = sqlc.arg('password_reset_token_expires_at'),
    updated_at = NOW()
WHERE
    slug = sqlc.arg('slug') AND deleted_at IS NULL;

-- name: FindUserByEmailVerificationToken :one
SELECT *
FROM users
WHERE
    email_verification_token_hash = sqlc.arg('email_verification_token_hash')
    AND deleted_at IS NULL
    AND email_verification_token_expires_at > NOW()
FOR UPDATE;

-- name: FindUserByPasswordResetToken :one
SELECT *
FROM users
WHERE
    password_reset_token_hash = sqlc.arg('password_reset_token_hash')
    AND deleted_at IS NULL
    AND password_reset_token_expires_at > NOW()
FOR UPDATE;

-- name: MarkAsVerified :exec
UPDATE users
SET
    verified_at = sqlc.arg('verified_at'),
    pending_invitation_signup = false,
    email_verification_token_hash = NULL,
    email_verification_token_expires_at = NULL,
    updated_at = NOW()
WHERE
    slug = sqlc.arg('slug') AND deleted_at IS NULL;

-- name: UpdateUserPassword :exec
UPDATE users
SET
    password = sqlc.arg('password'),
    authentication_version = authentication_version + 1,
    password_reset_token_hash = NULL,
    password_reset_token_expires_at = NULL,
    updated_at = NOW()
WHERE
    slug = sqlc.arg('slug') AND deleted_at IS NULL;

-- name: UpdateUserProfile :exec
UPDATE users
SET
    full_name = CASE
        WHEN sqlc.arg('full_name_set')::boolean THEN sqlc.arg('full_name')
        ELSE full_name
    END,
    locale = CASE
        WHEN sqlc.arg('locale_set')::boolean THEN sqlc.arg('locale')
        ELSE locale
    END,
    avatar_url = CASE
        WHEN sqlc.arg('avatar_url_set')::boolean THEN NULLIF(sqlc.arg('avatar_url'), '')
        ELSE avatar_url
    END,
    phone_number = CASE
        WHEN sqlc.arg('phone_number_set')::boolean THEN NULLIF(sqlc.arg('phone_number'), '')
        ELSE phone_number
    END,
    job_title = CASE
        WHEN sqlc.arg('job_title_set')::boolean THEN NULLIF(sqlc.arg('job_title'), '')
        ELSE job_title
    END,
    timezone = CASE
        WHEN sqlc.arg('timezone_set')::boolean THEN NULLIF(sqlc.arg('timezone'), '')
        ELSE timezone
    END,
    mfa_email_enabled = CASE
        WHEN sqlc.arg('mfa_email_enabled_set')::boolean THEN sqlc.arg('mfa_email_enabled')::boolean
        ELSE mfa_email_enabled
    END,
    updated_at = NOW()
WHERE
    slug = sqlc.arg ('slug') AND deleted_at IS NULL;

-- name: CreateUserMFAChallenge :one
INSERT INTO
    user_mfa_challenges (
        user_id,
        authentication_version,
        challenge_token_hash,
        code_hash,
        expires_at
    )
SELECT
    users.id,
    users.authentication_version,
    sqlc.arg('challenge_token_hash'),
    sqlc.arg('code_hash'),
    sqlc.arg('expires_at')
FROM users
WHERE users.slug = sqlc.arg('user_slug') AND users.deleted_at IS NULL
FOR SHARE OF users
RETURNING
    *;

-- name: FindUserMFAChallengeByToken :one
SELECT
    user_mfa_challenges.*,
    users.slug AS user_slug,
    users.email,
    users.full_name,
    users.role,
    users.locale,
    users.oidc_provider,
    users.oidc_provider_id,
    users.avatar_url,
    users.phone_number,
    users.job_title,
    users.timezone,
    users.mfa_email_enabled,
    users.authentication_version AS user_authentication_version,
    users.password IS NOT NULL AND users.password <> '' AS has_local_password,
    users.verified_at,
    users.created_at AS user_created_at,
    users.updated_at AS user_updated_at
FROM user_mfa_challenges
JOIN users ON users.id = user_mfa_challenges.user_id
WHERE
    user_mfa_challenges.challenge_token_hash = sqlc.arg('challenge_token_hash')
    AND users.deleted_at IS NULL
    AND user_mfa_challenges.authentication_version = users.authentication_version
FOR UPDATE OF user_mfa_challenges;

-- name: IncrementUserMFAChallengeAttempts :exec
UPDATE user_mfa_challenges
SET
    attempt_count = attempt_count + 1,
    updated_at = NOW()
WHERE
    id = sqlc.arg('id');

-- name: ConsumeUserMFAChallenge :one
UPDATE user_mfa_challenges
SET
    consumed_at = NOW(),
    updated_at = NOW()
WHERE
    id = sqlc.arg('id')
    AND consumed_at IS NULL
RETURNING
    id;

-- =====================
-- Organizations
-- =====================

-- name: CreateOrganization :one
INSERT INTO organizations (name, slug)
VALUES (
        sqlc.arg ('name'),
        sqlc.arg ('slug')
)
RETURNING *;

-- name: FindOrganizationBySlug :one
SELECT o.*
FROM organizations o
WHERE o.slug = sqlc.arg ('slug');

-- name: FindOrganizationBySlugForUpdate :one
SELECT * FROM organizations WHERE slug = sqlc.arg ('slug') FOR UPDATE;

-- name: UpdateOrganization :exec
UPDATE organizations
SET
    name = sqlc.arg ('name'),
    updated_at = NOW()
WHERE
    slug = sqlc.arg ('slug');

-- name: UpdateOrganizationSettings :exec
UPDATE organizations
SET
    settings = sqlc.arg ('settings')::jsonb,
    updated_at = NOW()
WHERE
    slug = sqlc.arg ('slug');

-- name: ListOrganizationRetentionSettings :many
-- Used by the daily retention worker; unbounded across organizations by design.
SELECT slug, settings
FROM organizations
ORDER BY slug;

-- name: HasSucceededOrganizationRetentionRunForJob :one
SELECT EXISTS (
    SELECT 1
    FROM organization_retention_runs orr
    JOIN organizations o ON o.id = orr.organization_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND orr.source_job_id = sqlc.arg('source_job_id')
        AND orr.status = 'succeeded'
);

-- name: CreateOrganizationRetentionRun :execrows
INSERT INTO organization_retention_runs (
    organization_id,
    slug,
    source_job_id,
    attempt,
    status,
    policy_snapshot,
    query_executions_deleted,
    replay_checkpoints_deleted,
    pipeline_runs_deleted,
    events_deleted,
    failure_code,
    started_at,
    completed_at
)
SELECT
    o.id,
    sqlc.arg('slug'),
    sqlc.arg('source_job_id'),
    sqlc.arg('attempt'),
    sqlc.arg('status'),
    sqlc.arg('policy_snapshot')::jsonb,
    sqlc.arg('query_executions_deleted'),
    sqlc.arg('replay_checkpoints_deleted'),
    sqlc.arg('pipeline_runs_deleted'),
    sqlc.arg('events_deleted'),
    NULLIF(sqlc.arg('failure_code'), ''),
    sqlc.arg('started_at'),
    sqlc.arg('completed_at')
FROM organizations o
WHERE o.slug = sqlc.arg('org_slug')
FOR KEY SHARE;

-- name: ListOrganizationRetentionRuns :many
SELECT
    orr.slug,
    orr.attempt,
    orr.status,
    orr.policy_snapshot,
    orr.query_executions_deleted,
    orr.replay_checkpoints_deleted,
    orr.pipeline_runs_deleted,
    orr.events_deleted,
    orr.failure_code,
    orr.started_at,
    orr.completed_at
FROM organization_retention_runs orr
JOIN organizations o ON o.id = orr.organization_id
WHERE o.slug = sqlc.arg('org_slug')
ORDER BY orr.started_at DESC, orr.slug DESC
LIMIT 100;

-- name: DeleteExpiredOrganizationRetentionRuns :execrows
DELETE FROM organization_retention_runs orr
USING organizations o
WHERE orr.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND orr.completed_at < sqlc.arg('cutoff');

-- name: DeleteExpiredAbuseControlBuckets :execrows
DELETE FROM abuse_control_buckets
WHERE window_started_at < sqlc.arg('cutoff');

-- =====================
-- Projects
-- =====================

-- name: CreateProject :one
INSERT INTO
    projects (
        organization_id,
        slug,
        name
    )
SELECT
        o.id,
        sqlc.arg ('project_slug'),
        sqlc.arg ('name')
FROM organizations o
WHERE
    o.slug = sqlc.arg ('org_slug')
RETURNING
    projects.*,
    COALESCE((
        SELECT ds.slug::text
        FROM data_sources ds
        WHERE ds.id = projects.pipeline_backend_data_source_id
    ), '') AS pipeline_backend_data_source_slug,
    COALESCE(projects.pipeline_backend_repo, '') AS pipeline_backend_repo,
    COALESCE(projects.pipeline_backend_tracked_branch, '') AS pipeline_backend_tracked_branch;

-- name: FindProjectBySlug :one
SELECT
    p.*,
    COALESCE(ds.slug::text, '') AS pipeline_backend_data_source_slug,
    COALESCE(p.pipeline_backend_repo, '') AS pipeline_backend_repo,
    COALESCE(p.pipeline_backend_tracked_branch, '') AS pipeline_backend_tracked_branch
FROM
    projects p
    JOIN organizations o ON p.organization_id = o.id
    LEFT JOIN data_sources ds ON p.pipeline_backend_data_source_id = ds.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug');

-- name: FindProjectBySlugForUpdate :one
SELECT
    p.*,
    COALESCE(ds.slug::text, '') AS pipeline_backend_data_source_slug,
    COALESCE(p.pipeline_backend_repo, '') AS pipeline_backend_repo,
    COALESCE(p.pipeline_backend_tracked_branch, '') AS pipeline_backend_tracked_branch
FROM
    projects p
    JOIN organizations o ON p.organization_id = o.id
    LEFT JOIN data_sources ds ON p.pipeline_backend_data_source_id = ds.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
FOR UPDATE OF p;

-- name: ListProjectsByOrg :many
SELECT
    p.*,
    COALESCE(ds.slug::text, '') AS pipeline_backend_data_source_slug,
    COALESCE(p.pipeline_backend_repo, '') AS pipeline_backend_repo,
    COALESCE(p.pipeline_backend_tracked_branch, '') AS pipeline_backend_tracked_branch
FROM
    projects p
    JOIN organizations o ON p.organization_id = o.id
    LEFT JOIN data_sources ds ON p.pipeline_backend_data_source_id = ds.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('sort_by') = 'created_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (p.created_at, p.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (p.created_at, p.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'updated_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (p.updated_at, p.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (p.updated_at, p.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'name'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (p.name, p.slug) > (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (p.name, p.slug) < (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN p.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN p.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN p.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN p.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'asc' THEN p.name
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'desc' THEN p.name
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN p.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN p.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: UpdateProject :execrows
UPDATE projects p
SET
    name = sqlc.arg ('name'),
    updated_at = NOW()
FROM organizations o
WHERE
    p.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug');

-- name: SetProjectPipelineBackend :execrows
UPDATE projects p
SET
    pipeline_backend_data_source_id = backend_ds.id,
    pipeline_backend_repo = sqlc.arg ('pipeline_backend_repo'),
    pipeline_backend_tracked_branch = sqlc.arg ('pipeline_backend_tracked_branch'),
    pipeline_backend_pipeline_dir = sqlc.arg ('pipeline_backend_pipeline_dir'),
    pipeline_backend_first_commit_sha = sqlc.narg ('pipeline_backend_first_commit_sha'),
    updated_at = NOW()
FROM organizations o
JOIN LATERAL (
    SELECT ds.id
    FROM data_sources ds
    WHERE
        ds.organization_id = o.id
        AND ds.slug = sqlc.arg ('pipeline_backend_data_source_slug')
        AND ds.deleted_at IS NULL
        AND ds.is_active = true
        AND NOT ds.read_only
    FOR SHARE
) backend_ds ON TRUE
WHERE
    p.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug');

-- name: RevokeChangedProjectProposalAuthority :exec
UPDATE pipeline_proposal_authorities pa
SET revoked_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
FROM projects p, organizations o
WHERE pa.project_id = p.id AND pa.organization_id = o.id AND p.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND pa.revoked_at IS NULL
    AND (
        sqlc.arg('executing_principal_id')::text <> ''
        OR pa.authority_source = 'github_app_installation'
        OR pa.authority_source = 'gitlab_oauth_connection'
        OR pa.publication_mode = 'repository_credential'
        OR pa.data_source_id IS DISTINCT FROM p.pipeline_backend_data_source_id
        OR EXISTS (
            SELECT 1 FROM gitlab_proposal_connection_bindings binding
            WHERE (binding.organization_id, binding.project_id) = (pa.organization_id, pa.project_id)
                AND binding.data_source_slug = sqlc.arg('data_source_slug')
        )
    )
    AND NOT (
        pa.publication_mode = 'repository_credential'
        AND pa.authority_source = 'git_data_source_credential'
        AND EXISTS (
            SELECT 1 FROM data_sources ds JOIN credentials c ON c.id = ds.credential_id AND c.organization_id = ds.organization_id
            WHERE ds.id = pa.data_source_id AND ds.id = p.pipeline_backend_data_source_id
                AND ds.organization_id = o.id AND ds.slug = sqlc.arg('data_source_slug')
                AND ds.type = 'git' AND c.id = pa.credential_id
        )
    )
    AND NOT (
        pa.publication_mode = 'organization_service' AND pa.authority_source = 'gitlab_oauth_connection'
        AND EXISTS (
            SELECT 1 FROM gitlab_proposal_connection_bindings binding
            WHERE (binding.organization_id, binding.project_id, binding.data_source_id, binding.credential_id) =
                (pa.organization_id, pa.project_id, pa.data_source_id, pa.credential_id)
                AND binding.data_source_slug = sqlc.arg('data_source_slug')
                AND (binding.provider_host, binding.provider_repository_id, binding.provider_account_id, binding.provider_credential_id) =
                    (pa.provider_host, pa.provider_repository_id, pa.provider_account_id, pa.provider_credential_id)
                AND pa.executing_principal_id = binding.provider_account_id
        )
    )
    AND NOT (
        pa.data_source_id IS NOT DISTINCT FROM p.pipeline_backend_data_source_id
        AND EXISTS (SELECT 1 FROM data_sources ds JOIN credentials c ON c.id = ds.credential_id AND c.organization_id = ds.organization_id
            WHERE ds.id = pa.data_source_id AND ds.organization_id = o.id AND ds.slug = sqlc.arg('data_source_slug')
                AND c.id = pa.credential_id AND c.slug = sqlc.arg('credential_slug'))
        AND pa.publication_mode = 'organization_service' AND pa.provider_host = 'github.com'
        AND pa.provider_account_id = sqlc.arg('provider_account_id')
        AND pa.provider_repository_id = sqlc.arg('provider_repository_id')
        AND pa.provider_credential_id = sqlc.arg('provider_credential_id')
        AND pa.executing_principal_id = sqlc.arg('executing_principal_id')
        AND pa.authority_source = 'github_app_installation'
    );

-- name: BindProjectGitHubProposalAuthority :execrows
INSERT INTO pipeline_proposal_authorities (
    organization_id, project_id, data_source_id, credential_id, publication_mode,
    provider_host, provider_account_id, provider_repository_id, provider_credential_id,
    executing_principal_id, executing_principal_display, authority_source
)
SELECT o.id, p.id, ds.id, c.id, 'organization_service',
    'github.com', installation.account_id::text, repository.repository_id::text, installation.installation_id::text,
    sqlc.arg('executing_principal_id'), sqlc.arg('executing_principal_display'), 'github_app_installation'
FROM organizations o
JOIN projects p ON p.organization_id = o.id
JOIN data_sources ds ON ds.id = p.pipeline_backend_data_source_id AND ds.organization_id = o.id
JOIN credentials c ON c.id = ds.credential_id AND c.organization_id = o.id
JOIN github_app_installations installation ON installation.organization_id = o.id
JOIN github_app_repositories repository ON repository.organization_id = o.id AND repository.installation_id = installation.id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND ds.slug = sqlc.arg('data_source_slug') AND c.slug = sqlc.arg('credential_slug')
    AND ds.type = 'github' AND ds.is_active AND NOT ds.read_only AND ds.deleted_at IS NULL
    AND c.status = 'active' AND c.revoked_at IS NULL AND c.kind = 'static_secret'
    AND installation.suspended_at IS NULL AND installation.deleted_at IS NULL AND repository.removed_at IS NULL
    AND installation.account_id::text = sqlc.arg('provider_account_id')
    AND installation.installation_id::text = sqlc.arg('provider_credential_id')
    AND repository.repository_id::text = sqlc.arg('provider_repository_id')
    AND repository.repository_id::text = ds.config #>> '{repository,id}'
    AND p.pipeline_backend_repo = 'github.com/' || repository.full_name
ON CONFLICT (organization_id, project_id) WHERE revoked_at IS NULL
DO UPDATE SET executing_principal_display = EXCLUDED.executing_principal_display, updated_at = CURRENT_TIMESTAMP
WHERE pipeline_proposal_authorities.data_source_id = EXCLUDED.data_source_id
    AND pipeline_proposal_authorities.credential_id = EXCLUDED.credential_id
    AND pipeline_proposal_authorities.publication_mode = EXCLUDED.publication_mode
    AND pipeline_proposal_authorities.provider_host = EXCLUDED.provider_host
    AND pipeline_proposal_authorities.provider_account_id = EXCLUDED.provider_account_id
    AND pipeline_proposal_authorities.provider_repository_id = EXCLUDED.provider_repository_id
    AND pipeline_proposal_authorities.provider_credential_id = EXCLUDED.provider_credential_id
    AND pipeline_proposal_authorities.executing_principal_id = EXCLUDED.executing_principal_id
    AND pipeline_proposal_authorities.authority_source = EXCLUDED.authority_source;

-- name: BindProjectGitBranchProposalAuthority :execrows
INSERT INTO pipeline_proposal_authorities (
    organization_id, project_id, data_source_id, credential_id, publication_mode,
    provider_host, provider_account_id, provider_repository_id, provider_credential_id,
    executing_principal_id, executing_principal_display, authority_source
)
SELECT o.id, p.id, ds.id, c.id, 'repository_credential',
    '', '', '', '', '', 'Configured Git connection', 'git_data_source_credential'
FROM organizations o
JOIN projects p ON p.organization_id = o.id
JOIN data_sources ds ON ds.id = p.pipeline_backend_data_source_id AND ds.organization_id = o.id
JOIN credentials c ON c.id = ds.credential_id AND c.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND ds.slug = sqlc.arg('data_source_slug') AND ds.type = 'git'
    AND ds.is_active AND NOT ds.read_only AND ds.deleted_at IS NULL
    AND c.status = 'active' AND c.revoked_at IS NULL AND c.kind = 'static_secret'
ON CONFLICT (organization_id, project_id) WHERE revoked_at IS NULL
DO UPDATE SET executing_principal_display = EXCLUDED.executing_principal_display
WHERE pipeline_proposal_authorities.data_source_id = EXCLUDED.data_source_id
    AND pipeline_proposal_authorities.credential_id = EXCLUDED.credential_id
    AND pipeline_proposal_authorities.publication_mode = EXCLUDED.publication_mode
    AND pipeline_proposal_authorities.authority_source = EXCLUDED.authority_source;

-- name: BindProjectGitLabProposalAuthority :exec
INSERT INTO pipeline_proposal_authorities (
    organization_id, project_id, data_source_id, credential_id, publication_mode,
    provider_host, provider_account_id, provider_repository_id, provider_credential_id,
    executing_principal_id, executing_principal_display, authority_source
)
SELECT organization_id, project_id, data_source_id, credential_id, 'organization_service',
    provider_host, provider_account_id, provider_repository_id, provider_credential_id,
    provider_account_id, 'Configured GitLab connection', 'gitlab_oauth_connection'
FROM gitlab_proposal_connection_bindings
WHERE org_slug = sqlc.arg('org_slug') AND project_slug = sqlc.arg('project_slug')
    AND data_source_slug = sqlc.arg('data_source_slug')
ON CONFLICT (organization_id, project_id) WHERE revoked_at IS NULL DO NOTHING;

-- name: ClearProjectPipelineBackend :execrows
UPDATE projects p
SET
    pipeline_backend_data_source_id = NULL,
    pipeline_backend_repo = NULL,
    pipeline_backend_tracked_branch = NULL,
    pipeline_backend_pipeline_dir = NULL,
    pipeline_backend_first_commit_sha = NULL,
    updated_at = NOW()
FROM organizations o
WHERE
    p.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug');

-- name: LockProjectGitCleanupSource :one
SELECT ds.id AS source_id, c.id AS credential_id, ds.slug AS source_slug,
    ds.type AS source_type, ds.config, ds.connection_test_revision, c.slug AS credential_slug, c.updated_at AS credential_updated_at,
    COALESCE(github.installation_id, 0)::bigint AS github_installation_id,
    COALESCE(github.account_id, 0)::bigint AS github_account_id,
    COALESCE(github.repository_id, gitlab.repository_id, '')::text AS provider_repository_id,
    COALESCE(gitlab.account_id, '')::text AS gitlab_account_id,
    COALESCE(github.repository_name, '')::text AS github_repository_name
FROM projects p
JOIN organizations org ON org.id = p.organization_id
JOIN data_sources ds ON (ds.organization_id, ds.id) = (p.organization_id, p.pipeline_backend_data_source_id)
JOIN credentials c ON (c.organization_id, c.id) = (ds.organization_id, ds.credential_id)
LEFT JOIN LATERAL public.project_git_cleanup_github_binding(org.id, ds.config) AS github ON ds.type = 'github'
LEFT JOIN LATERAL public.project_git_cleanup_gitlab_binding(org.id, ds.organization_gitlab_connection_id, c.id, ds.config) AS gitlab
    ON ds.type = 'gitlab' AND c.kind = 'oauth2_grant'
WHERE org.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND ds.deleted_at IS NULL AND ds.is_active AND NOT ds.read_only
    AND c.status = 'active' AND c.revoked_at IS NULL
    AND (gitlab.account_id IS NOT NULL OR (c.kind = 'static_secret' AND c.credential_type = 'git'
        AND (public.project_git_cleanup_static_remote(ds.type::text, ds.config) OR github.installation_id IS NOT NULL)))
FOR SHARE OF ds, c;

-- name: FindQueuedProjectGitCleanupSource :one
SELECT ds.type AS source_type, ds.config, ds.connection_test_revision, c.slug AS credential_slug, c.updated_at AS credential_updated_at,
    COALESCE(github.installation_id, 0)::bigint AS github_installation_id,
    COALESCE(github.account_id, 0)::bigint AS github_account_id,
    COALESCE(github.repository_id, gitlab.repository_id, '')::text AS provider_repository_id,
    COALESCE(gitlab.account_id, '')::text AS gitlab_account_id,
    COALESCE(github.repository_name, '')::text AS github_repository_name,
    EXISTS (SELECT 1 FROM credential_oauth_grants g WHERE g.credential_id = c.id AND g.provider = 'gitlab'
        AND g.refresh_claim_id IS NOT NULL AND g.refresh_claim_expires_at > now()) AS gitlab_refresh_in_progress
FROM data_sources ds
JOIN organizations org ON org.id = ds.organization_id
JOIN credentials c ON (c.organization_id, c.id) = (ds.organization_id, ds.credential_id)
LEFT JOIN LATERAL public.project_git_cleanup_github_binding(org.id, ds.config) AS github ON ds.type = 'github'
LEFT JOIN LATERAL public.project_git_cleanup_gitlab_binding(org.id, ds.organization_gitlab_connection_id, c.id, ds.config) AS gitlab
    ON ds.type = 'gitlab' AND c.kind = 'oauth2_grant'
WHERE org.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('source_slug') AND ds.id = sqlc.arg('source_id')
    AND c.id = sqlc.arg('credential_id')
    AND ds.deleted_at IS NULL AND ds.is_active AND NOT ds.read_only
    AND c.status = 'active' AND c.revoked_at IS NULL
    AND (gitlab.account_id IS NOT NULL OR (c.kind = 'static_secret' AND c.credential_type = 'git'
        AND (public.project_git_cleanup_static_remote(ds.type::text, ds.config) OR github.installation_id IS NOT NULL)));

-- name: ListOwnedProjectGitCleanupFiles :many
SELECT s.slug, s.source_path, s.source_ref, s.last_applied_commit
FROM pipeline_specs s
JOIN projects p ON p.id = s.project_id
JOIN organizations org ON org.id = p.organization_id
WHERE org.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND s.deleted_at IS NULL AND NULLIF(btrim(s.source_path), '') IS NOT NULL
ORDER BY s.source_path, s.slug
FOR SHARE OF s;

-- name: DeleteProject :execresult
DELETE FROM projects p
USING organizations o
WHERE
    p.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug');

-- =====================
-- Environments
-- =====================

-- name: CreateEnvironment :one
INSERT INTO
    environments (
        organization_id,
        slug,
        name,
        description,
        color,
        protected
    )
SELECT
    o.id,
    sqlc.arg ('environment_slug'),
    sqlc.arg ('name'),
    sqlc.narg ('description'),
    sqlc.arg ('color'),
    sqlc.arg ('protected')
FROM organizations o
WHERE
    o.slug = sqlc.arg ('org_slug')
RETURNING
    *;

-- name: FindEnvironmentBySlug :one
SELECT e.*
FROM
    environments e
    JOIN organizations o ON e.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND e.deleted_at IS NULL;

-- Advance the environment row version so an older authorization snapshot
-- detects concurrent secret writes even when it cannot read the new rows.
-- name: LockEnvironmentForSecretMutation :one
UPDATE environments e
SET updated_at = e.updated_at
FROM organizations o
WHERE
    e.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND e.deleted_at IS NULL
RETURNING e.*;

-- name: FindAnyEnvironmentBySlug :one
SELECT e.*
FROM
    environments e
    JOIN organizations o ON e.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND e.slug = sqlc.arg ('environment_slug');

-- name: ListEnvironmentsByOrg :many
SELECT e.*
FROM
    environments e
    JOIN organizations o ON e.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND (
        sqlc.arg ('include_deleted')::boolean = true
        OR e.deleted_at IS NULL
    )
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('sort_by') = 'created_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (e.created_at, e.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (e.created_at, e.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'updated_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (e.updated_at, e.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (e.updated_at, e.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'name'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (e.name, e.slug) > (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (e.name, e.slug) < (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN e.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN e.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN e.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN e.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'asc' THEN e.name
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'desc' THEN e.name
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN e.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN e.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: UpdateEnvironment :one
UPDATE environments e
SET
    name = sqlc.arg ('name'),
    description = sqlc.narg ('description'),
    color = sqlc.arg ('color'),
    protected = sqlc.arg ('protected'),
    updated_at = NOW()
FROM organizations o
WHERE
    e.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND e.deleted_at IS NULL
RETURNING
    e.*;

-- name: DeleteEnvironment :execrows
UPDATE environments e
SET
    deleted_at = NOW(),
    delete_reason = sqlc.narg ('delete_reason'),
    updated_at = NOW()
FROM organizations o
WHERE
    e.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND e.deleted_at IS NULL;

-- name: ClearProjectEnvironmentDefault :execrows
UPDATE project_environments pe
SET
    is_default = false,
    updated_at = NOW()
FROM
    organizations o
    JOIN projects p ON p.organization_id = o.id
WHERE
    pe.project_id = p.id
    AND o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND pe.is_default = true
    AND pe.deleted_at IS NULL;

-- name: EnableProjectEnvironment :one
WITH upserted AS (
    INSERT INTO
        project_environments (
            organization_id,
            project_id,
            environment_id,
            is_default
        )
    SELECT
        p.organization_id,
        p.id,
        e.id,
        sqlc.arg ('is_default')
    FROM
        organizations o
        JOIN projects p ON p.organization_id = o.id
        JOIN environments e ON e.organization_id = o.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND p.slug = sqlc.arg ('project_slug')
        AND e.slug = sqlc.arg ('environment_slug')
        AND e.deleted_at IS NULL
    ON CONFLICT (project_id, environment_id)
        DO UPDATE SET
            is_default = EXCLUDED.is_default,
            deleted_at = NULL,
            delete_reason = NULL,
            enabled_at = NOW(),
            updated_at = NOW()
    RETURNING
        *
)
SELECT
    upserted.*,
    e.slug AS environment_slug,
    e.name AS environment_name,
    e.description AS environment_description,
    e.color AS environment_color,
    e.protected AS environment_protected,
    e.deleted_at AS environment_deleted_at,
    e.created_at AS environment_created_at,
    e.updated_at AS environment_updated_at
FROM
    upserted
    JOIN environments e ON e.id = upserted.environment_id;

-- name: ListProjectEnvironments :many
SELECT
    pe.*,
    e.slug AS environment_slug,
    e.name AS environment_name,
    e.description AS environment_description,
    e.color AS environment_color,
    e.protected AS environment_protected,
    e.deleted_at AS environment_deleted_at,
    e.created_at AS environment_created_at,
    e.updated_at AS environment_updated_at
FROM
    project_environments pe
    JOIN projects p ON pe.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    JOIN environments e ON pe.environment_id = e.id
        AND e.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('sort_by') = 'created_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (e.created_at, e.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (e.created_at, e.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'updated_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (e.updated_at, e.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (e.updated_at, e.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'name'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (e.name, e.slug) > (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (e.name, e.slug) < (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN e.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN e.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN e.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN e.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'asc' THEN e.name
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'desc' THEN e.name
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN e.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN e.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: FindProjectEnvironmentProtection :one
SELECT
    e.slug AS environment_slug,
    e.protected
FROM
    project_environments pe
    JOIN projects p ON pe.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    JOIN environments e ON pe.environment_id = e.id
        AND e.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL;

-- name: FindProjectEnvironmentCatalogProtection :one
SELECT
    e.slug AS environment_slug,
    e.protected
FROM
    organizations o
    JOIN projects p ON p.organization_id = o.id
    JOIN environments e ON e.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND e.deleted_at IS NULL;

-- name: DisableProjectEnvironment :execrows
UPDATE project_environments pe
SET
    is_default = false,
    deleted_at = NOW(),
    delete_reason = NULL,
    updated_at = NOW()
FROM
    organizations o,
    projects p,
    environments e
WHERE
    pe.project_id = p.id
    AND pe.environment_id = e.id
    AND p.organization_id = o.id
    AND e.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND pe.deleted_at IS NULL;

-- name: UpsertRuntimeVariable :one
WITH target_environment AS (
    SELECT
        o.id AS organization_id,
        e.id AS environment_id,
        e.slug AS environment_slug
    FROM
        organizations o
        JOIN environments e ON e.organization_id = o.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND e.slug = sqlc.arg ('environment_slug')
        AND e.deleted_at IS NULL
), upserted AS (
    INSERT INTO
        environment_runtime_variables (
            organization_id,
            environment_id,
            key,
            value_type,
            value_text,
            description
        )
    SELECT
        target_environment.organization_id,
        target_environment.environment_id,
        sqlc.arg ('variable_key'),
        sqlc.arg ('value_type'),
        sqlc.arg ('value_text'),
        sqlc.narg ('description')
    FROM target_environment
    ON CONFLICT (environment_id, key)
        DO UPDATE SET
            value_type = EXCLUDED.value_type,
            value_text = EXCLUDED.value_text,
            description = EXCLUDED.description,
            updated_at = NOW()
    RETURNING
        *
)
SELECT
    upserted.*,
    target_environment.environment_slug
FROM
    upserted
    JOIN target_environment
        ON target_environment.environment_id = upserted.environment_id;

-- name: FindRuntimeVariable :one
SELECT
    rv.*,
    e.slug AS environment_slug
FROM
    environment_runtime_variables rv
    JOIN organizations o ON o.id = rv.organization_id
    JOIN environments e ON e.id = rv.environment_id
        AND e.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND rv.key = sqlc.arg ('variable_key')
    AND e.deleted_at IS NULL;

-- name: ListRuntimeVariables :many
SELECT
    rv.*,
    e.slug AS environment_slug
FROM
    environment_runtime_variables rv
    JOIN organizations o ON o.id = rv.organization_id
    JOIN environments e ON e.id = rv.environment_id
        AND e.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND e.deleted_at IS NULL
    AND (
        sqlc.narg ('cursor_key')::text IS NULL
        OR (
            (
                sqlc.arg ('order_dir') = 'asc'
                AND (rv.updated_at, rv.key) > (
                    sqlc.narg ('cursor_timestamp')::timestamptz,
                    sqlc.narg ('cursor_key')::text
                )
            )
            OR (
                sqlc.arg ('order_dir') = 'desc'
                AND (rv.updated_at, rv.key) < (
                    sqlc.narg ('cursor_timestamp')::timestamptz,
                    sqlc.narg ('cursor_key')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN rv.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN rv.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN rv.key
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN rv.key
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: ListRuntimeVariableResolutionInputs :many
WITH target AS (
    SELECT e.slug, e.id, e.organization_id
    FROM organizations o
    JOIN environments e ON e.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug') AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
)
SELECT rv.key, rv.value_type, rv.value_text, rv.description, rv.created_at, rv.updated_at,
    false AS is_definition, true AS has_value, rv.id::bigint AS authorization_id
FROM target
JOIN environment_runtime_variables rv ON rv.environment_id = target.id AND rv.organization_id = target.organization_id
UNION ALL
SELECT d.key, d.value_type, COALESCE(d.default_value, '') AS value_text, d.description, d.created_at, d.updated_at,
    true AS is_definition, d.default_value IS NOT NULL AS has_value, d.authorization_id::bigint AS authorization_id
FROM target
JOIN runtime_variable_definitions d ON d.organization_id = target.organization_id
ORDER BY key;

-- name: DeleteRuntimeVariable :execrows
DELETE FROM environment_runtime_variables rv
USING
    organizations o,
    environments e
WHERE
    rv.organization_id = o.id
    AND rv.environment_id = e.id
    AND e.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND rv.key = sqlc.arg ('variable_key')
    AND e.deleted_at IS NULL;

-- name: UpsertEnvironmentSecret :one
WITH target_environment AS (
    SELECT
        o.id AS organization_id,
        e.id AS environment_id,
        e.slug AS environment_slug
    FROM
        organizations o
        JOIN environments e ON e.organization_id = o.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND e.slug = sqlc.arg ('environment_slug')
        AND e.deleted_at IS NULL
), target_credential AS (
    SELECT
        c.id AS credential_id,
        c.slug AS credential_slug
    FROM
        credentials c
        JOIN target_environment ON target_environment.organization_id = c.organization_id
    WHERE
        c.slug = sqlc.arg ('credential_slug')
        AND c.kind = 'static_secret'
        AND c.credential_type = 'environment_secret'
        AND c.status = 'active'
), upserted AS (
    INSERT INTO
        environment_secrets (
            organization_id,
            environment_id,
            credential_id,
            key,
            description
        )
    SELECT
        target_environment.organization_id,
        target_environment.environment_id,
        target_credential.credential_id,
        sqlc.arg ('environment_secret_key'),
        sqlc.narg ('description')
    FROM
        target_environment,
        target_credential
    ON CONFLICT (environment_id, key)
        DO UPDATE SET
            credential_id = EXCLUDED.credential_id,
            description = EXCLUDED.description,
            updated_at = NOW()
    RETURNING
        *
)
SELECT
    upserted.*,
    target_environment.environment_slug,
    target_credential.credential_slug
FROM
    upserted
    JOIN target_environment
        ON target_environment.environment_id = upserted.environment_id
    JOIN target_credential
        ON target_credential.credential_id = upserted.credential_id;

-- name: FindEnvironmentSecret :one
SELECT
    es.*,
    e.slug AS environment_slug,
    c.slug AS credential_slug
FROM
    environment_secrets es
    JOIN environments e ON e.id = es.environment_id
    JOIN organizations o ON o.id = e.organization_id
    JOIN credentials c ON c.id = es.credential_id
        AND c.organization_id = e.organization_id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND es.key = sqlc.arg ('environment_secret_key')
    AND e.deleted_at IS NULL;

-- name: ListEnvironmentSecrets :many
SELECT
    es.*,
    e.slug AS environment_slug,
    c.slug AS credential_slug
FROM
    environment_secrets es
    JOIN environments e ON e.id = es.environment_id
    JOIN organizations o ON o.id = e.organization_id
    JOIN credentials c ON c.id = es.credential_id
        AND c.organization_id = e.organization_id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND e.deleted_at IS NULL
    AND (
        sqlc.narg ('cursor_key')::text IS NULL
        OR (
            (
                sqlc.arg ('order_dir') = 'asc'
                AND (es.updated_at, es.key) > (
                    sqlc.narg ('cursor_timestamp')::timestamptz,
                    sqlc.narg ('cursor_key')::text
                )
            )
            OR (
                sqlc.arg ('order_dir') = 'desc'
                AND (es.updated_at, es.key) < (
                    sqlc.narg ('cursor_timestamp')::timestamptz,
                    sqlc.narg ('cursor_key')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN es.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN es.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN es.key
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN es.key
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: ListAllEnvironmentSecrets :many
SELECT
    es.*,
    e.slug AS environment_slug,
    c.slug AS credential_slug
FROM
    environment_secrets es
    JOIN environments e ON e.id = es.environment_id
    JOIN organizations o ON o.id = e.organization_id
    JOIN credentials c ON c.id = es.credential_id
        AND c.organization_id = e.organization_id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND e.deleted_at IS NULL
ORDER BY
    es.key ASC;

-- name: DeleteEnvironmentSecret :one
WITH target_environment AS (
    SELECT
        o.id AS organization_id,
        e.id AS environment_id
    FROM
        organizations o
        JOIN environments e ON e.organization_id = o.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND e.slug = sqlc.arg ('environment_slug')
        AND e.deleted_at IS NULL
), deleted AS (
    DELETE FROM environment_secrets es
    USING target_environment
    WHERE
        es.environment_id = target_environment.environment_id
        AND es.key = sqlc.arg ('environment_secret_key')
    RETURNING es.credential_id
)
SELECT
    (SELECT count(*) FROM deleted)::bigint AS deleted_count;

-- name: DeleteEnvironmentSecretsForEnvironment :one
WITH target_environment AS (
    SELECT
        o.id AS organization_id,
        e.id AS environment_id
    FROM
        organizations o
        JOIN environments e ON e.organization_id = o.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND e.slug = sqlc.arg ('environment_slug')
        AND e.deleted_at IS NULL
), deleted AS (
    DELETE FROM environment_secrets es
    USING target_environment
    WHERE
        es.environment_id = target_environment.environment_id
    RETURNING es.credential_id
)
SELECT
    (SELECT count(*) FROM deleted)::bigint AS deleted_count;

-- =====================
-- Data Source Refs and Bindings
-- =====================

-- name: CreateDataSourceRef :one
WITH inserted AS (
    INSERT INTO
        data_source_refs (
            pipeline_spec_id,
            slug,
            name,
            data_source_type,
            required_capabilities
        )
    SELECT
        ps.id,
        sqlc.arg ('data_source_ref_slug'),
        sqlc.arg ('name'),
        sqlc.arg ('data_source_type'),
        sqlc.arg ('required_capabilities')::text []
    FROM
        organizations o
        JOIN projects p ON p.organization_id = o.id
        JOIN pipeline_specs ps ON ps.project_id = p.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND p.slug = sqlc.arg ('project_slug')
        AND ps.slug = sqlc.arg ('pipeline_slug')
        AND ps.deleted_at IS NULL
    RETURNING
        *
)
SELECT
    inserted.*,
    ps.slug AS pipeline_slug
FROM
    inserted
    JOIN pipeline_specs ps ON ps.id = inserted.pipeline_spec_id;

-- name: FindDataSourceRefBySlug :one
SELECT
    dsr.*,
    ps.slug AS pipeline_slug
FROM
    data_source_refs dsr
    JOIN pipeline_specs ps ON ps.id = dsr.pipeline_spec_id
    JOIN projects p ON ps.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND ps.slug = sqlc.arg ('pipeline_slug')
    AND ps.deleted_at IS NULL
    AND dsr.slug = sqlc.arg ('data_source_ref_slug');

-- name: LockDataSourceRef :one
SELECT dsr.slug
FROM data_source_refs dsr
JOIN pipeline_specs ps ON ps.id = dsr.pipeline_spec_id AND ps.deleted_at IS NULL
JOIN projects p ON p.id = ps.project_id
JOIN organizations o ON o.id = p.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND ps.slug = sqlc.arg('pipeline_slug') AND dsr.slug = sqlc.arg('data_source_ref_slug')
FOR NO KEY UPDATE OF dsr;

-- name: ListDataSourceRefs :many
SELECT
    dsr.*,
    ps.slug AS pipeline_slug
FROM
    data_source_refs dsr
    JOIN pipeline_specs ps ON ps.id = dsr.pipeline_spec_id
    JOIN projects p ON ps.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND ps.deleted_at IS NULL
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('order_dir') = 'asc'
                AND (dsr.created_at, ps.slug || '/' || dsr.slug) > (
                    sqlc.narg ('cursor_timestamp')::timestamptz,
                    sqlc.narg ('cursor_slug')::text
                )
            )
            OR (
                sqlc.arg ('order_dir') = 'desc'
                AND (dsr.created_at, ps.slug || '/' || dsr.slug) < (
                    sqlc.narg ('cursor_timestamp')::timestamptz,
                    sqlc.narg ('cursor_slug')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN dsr.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN dsr.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN ps.slug || '/' || dsr.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN ps.slug || '/' || dsr.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: ListDataSourceRefsByPipeline :many
SELECT
    dsr.*,
    ps.slug AS pipeline_slug
FROM
    data_source_refs dsr
    JOIN pipeline_specs ps ON ps.id = dsr.pipeline_spec_id
    JOIN projects p ON ps.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND ps.slug = sqlc.arg ('pipeline_slug')
    AND ps.deleted_at IS NULL
ORDER BY
    dsr.created_at ASC,
    dsr.slug ASC;

-- name: UpdateDataSourceRef :one
UPDATE data_source_refs dsr
SET
    name = sqlc.arg ('name'),
    data_source_type = sqlc.arg ('data_source_type'),
    required_capabilities = sqlc.arg ('required_capabilities')::text [],
    updated_at = NOW()
FROM
    organizations o,
    projects p,
    pipeline_specs ps
WHERE
    dsr.pipeline_spec_id = ps.id
    AND ps.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND ps.slug = sqlc.arg ('pipeline_slug')
    AND ps.deleted_at IS NULL
    AND dsr.slug = sqlc.arg ('data_source_ref_slug')
RETURNING
    dsr.*,
    ps.slug AS pipeline_slug;

-- name: DeleteDataSourceRef :execrows
DELETE FROM data_source_refs dsr
USING
    organizations o,
    projects p,
    pipeline_specs ps
WHERE
    dsr.pipeline_spec_id = ps.id
    AND ps.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND ps.slug = sqlc.arg ('pipeline_slug')
    AND ps.deleted_at IS NULL
    AND dsr.slug = sqlc.arg ('data_source_ref_slug');

-- name: DeleteDataSourceRefsForPipeline :execrows
DELETE FROM data_source_refs dsr
USING
    organizations o,
    projects p,
    pipeline_specs ps
WHERE
    dsr.pipeline_spec_id = ps.id
    AND ps.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND ps.slug = sqlc.arg ('pipeline_slug')
    AND ps.deleted_at IS NULL;

-- name: ListProtectedBindingEnvironmentsForDataSourceRef :many
SELECT
    e.slug AS environment_slug,
    e.protected
FROM
    data_source_refs dsr
    JOIN pipeline_specs ps ON ps.id = dsr.pipeline_spec_id
    JOIN projects p ON ps.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    JOIN data_source_bindings dsb ON dsb.data_source_ref_id = dsr.id
    JOIN project_environments pe ON pe.id = dsb.project_environment_id
        AND pe.project_id = p.id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND ps.slug = sqlc.arg ('pipeline_slug')
    AND ps.deleted_at IS NULL
    AND dsr.slug = sqlc.arg ('data_source_ref_slug')
    AND e.protected
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
ORDER BY
    e.slug ASC;

-- name: LockProtectedBindingEnvironmentsForDataSourceRef :many
WITH locked_environments AS MATERIALIZED (
SELECT
    e.slug AS environment_slug,
    e.protected
FROM
    data_source_refs dsr
    JOIN pipeline_specs ps ON ps.id = dsr.pipeline_spec_id
    JOIN projects p ON ps.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    JOIN data_source_bindings dsb ON dsb.data_source_ref_id = dsr.id
    JOIN project_environments pe ON pe.id = dsb.project_environment_id
        AND pe.project_id = p.id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND ps.slug = sqlc.arg ('pipeline_slug')
    AND ps.deleted_at IS NULL
    AND dsr.slug = sqlc.arg ('data_source_ref_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
ORDER BY
    e.slug ASC
FOR SHARE OF pe, e
)
SELECT environment_slug, protected
FROM locked_environments
WHERE protected
ORDER BY environment_slug ASC;

-- name: ListDataSourceBindingsForDataSourceRef :many
SELECT
    dsb.*,
    ps.slug AS pipeline_slug,
    dsr.slug AS data_source_ref_slug,
    dsr.name AS data_source_ref_name,
    dsr.required_capabilities AS ref_required_capabilities,
    e.slug AS environment_slug,
    ds.slug AS data_source_slug,
    ds.name AS data_source_name,
    ds.type AS data_source_type,
    ds.is_active AS data_source_active,
    ds.read_only AS data_source_read_only
FROM
    data_source_bindings dsb
    JOIN project_environments pe ON pe.id = dsb.project_environment_id
    JOIN data_source_refs dsr ON dsr.id = dsb.data_source_ref_id
    JOIN pipeline_specs ps ON ps.id = dsr.pipeline_spec_id
    JOIN projects p ON ps.project_id = p.id
        AND pe.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
    JOIN data_sources ds ON ds.id = dsb.data_source_id
        AND ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND ps.slug = sqlc.arg ('pipeline_slug')
    AND ps.deleted_at IS NULL
    AND dsr.slug = sqlc.arg ('data_source_ref_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND ds.deleted_at IS NULL
ORDER BY
    e.slug ASC;

-- name: LockReviewedRefBindings :one
WITH reviewed_ref AS MATERIALIZED (
    SELECT r.id, r.pipeline_spec_id, ps.project_id, p.organization_id
    FROM data_source_refs r
    JOIN pipeline_specs ps ON ps.id = r.pipeline_spec_id AND ps.deleted_at IS NULL
    JOIN projects p ON p.id = ps.project_id
    JOIN organizations o ON o.id = p.organization_id
    WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
        AND ps.slug = sqlc.arg('pipeline_slug') AND r.slug = sqlc.arg('data_source_ref_slug')
    FOR NO KEY UPDATE OF r NOWAIT
), locked_bindings AS MATERIALIZED (
    SELECT b.id
    FROM reviewed_ref r
    JOIN data_source_bindings b ON b.data_source_ref_id = r.id AND b.pipeline_spec_id = r.pipeline_spec_id
        AND b.project_id = r.project_id AND b.organization_id = r.organization_id
    JOIN project_environments pe ON pe.id = b.project_environment_id
        AND pe.project_id = r.project_id AND pe.organization_id = r.organization_id
    JOIN environments e ON e.id = pe.environment_id AND e.organization_id = r.organization_id
    JOIN data_sources ds ON ds.id = b.data_source_id AND ds.organization_id = r.organization_id
    ORDER BY b.id
    FOR SHARE OF b, ds, pe, e NOWAIT
)
SELECT (SELECT count(*) FROM locked_bindings)::bigint FROM reviewed_ref;

-- name: ProjectEnvironmentEnabled :one
SELECT EXISTS (
    SELECT 1
    FROM
        project_environments pe
        JOIN projects p ON pe.project_id = p.id
        JOIN organizations o ON p.organization_id = o.id
        JOIN environments e ON pe.environment_id = e.id
            AND e.organization_id = o.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND p.slug = sqlc.arg ('project_slug')
        AND e.slug = sqlc.arg ('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
);

-- name: LockBindingEnvironmentProtection :one
SELECT e.slug AS environment_slug, e.protected
FROM project_environments pe
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id AND o.id = pe.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND e.deleted_at IS NULL AND pe.deleted_at IS NULL
FOR SHARE OF pe, e;

-- name: UpsertDataSourceBinding :one
WITH upserted AS (
    INSERT INTO
        data_source_bindings (
            organization_id,
            project_id,
            pipeline_spec_id,
            project_environment_id,
            data_source_ref_id,
            data_source_id
        )
    SELECT
        o.id,
        p.id,
        ps.id,
        pe.id,
        dsr.id,
        ds.id
    FROM
        organizations o
        JOIN projects p ON p.organization_id = o.id
        JOIN environments e ON e.organization_id = o.id
        JOIN project_environments pe ON pe.project_id = p.id
            AND pe.environment_id = e.id
        JOIN pipeline_specs ps ON ps.project_id = p.id
        JOIN data_source_refs dsr ON dsr.pipeline_spec_id = ps.id
        JOIN data_sources ds ON ds.organization_id = o.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND p.slug = sqlc.arg ('project_slug')
        AND e.slug = sqlc.arg ('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
        AND ps.slug = sqlc.arg ('pipeline_slug')
        AND ps.deleted_at IS NULL
        AND dsr.slug = sqlc.arg ('data_source_ref_slug')
        AND ds.slug = sqlc.arg ('data_source_slug')
        AND ds.deleted_at IS NULL
    ON CONFLICT (project_environment_id, data_source_ref_id)
        DO UPDATE SET
            data_source_id = EXCLUDED.data_source_id,
            updated_at = NOW()
    RETURNING
        *
), binding_ref AS (
    -- Give repeatable-read contract checks a new reference row version after a rebind.
    UPDATE data_source_refs dsr
    SET updated_at = dsr.updated_at
    FROM upserted
    WHERE dsr.id = upserted.data_source_ref_id
    RETURNING dsr.*
)
SELECT
    upserted.*,
    ps.slug AS pipeline_slug,
    dsr.slug AS data_source_ref_slug,
    dsr.name AS data_source_ref_name,
    dsr.data_source_type AS ref_data_source_type,
    dsr.required_capabilities AS ref_required_capabilities,
    e.slug AS environment_slug,
    ds.slug AS data_source_slug,
    ds.name AS data_source_name,
    ds.type AS data_source_type,
    ds.is_active AS data_source_active,
    ds.read_only AS data_source_read_only
FROM
    upserted
    JOIN binding_ref dsr ON dsr.id = upserted.data_source_ref_id
    JOIN pipeline_specs ps ON ps.id = dsr.pipeline_spec_id
    JOIN project_environments pe ON pe.id = upserted.project_environment_id
    JOIN environments e ON e.id = pe.environment_id
    JOIN data_sources ds ON ds.id = upserted.data_source_id;

-- name: FindDataSourceBinding :one
SELECT
    dsb.*,
    ps.slug AS pipeline_slug,
    dsr.slug AS data_source_ref_slug,
    dsr.name AS data_source_ref_name,
    dsr.data_source_type AS ref_data_source_type,
    dsr.required_capabilities AS ref_required_capabilities,
    e.slug AS environment_slug,
    ds.slug AS data_source_slug,
    ds.name AS data_source_name,
    ds.type AS data_source_type,
    ds.is_active AS data_source_active,
    ds.read_only AS data_source_read_only
FROM
    data_source_bindings dsb
    JOIN project_environments pe ON pe.id = dsb.project_environment_id
    JOIN data_source_refs dsr ON dsr.id = dsb.data_source_ref_id
    JOIN pipeline_specs ps ON ps.id = dsr.pipeline_spec_id
    JOIN projects p ON ps.project_id = p.id
        AND pe.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
    JOIN data_sources ds ON ds.id = dsb.data_source_id
        AND ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND ps.slug = sqlc.arg ('pipeline_slug')
    AND ps.deleted_at IS NULL
    AND dsr.slug = sqlc.arg ('data_source_ref_slug')
    AND ds.deleted_at IS NULL;

-- name: ListDataSourceBindings :many
SELECT
    dsb.*,
    ps.slug AS pipeline_slug,
    dsr.slug AS data_source_ref_slug,
    dsr.name AS data_source_ref_name,
    dsr.data_source_type AS ref_data_source_type,
    dsr.required_capabilities AS ref_required_capabilities,
    e.slug AS environment_slug,
    ds.slug AS data_source_slug,
    ds.name AS data_source_name,
    ds.type AS data_source_type,
    ds.is_active AS data_source_active,
    ds.read_only AS data_source_read_only
FROM
    data_source_bindings dsb
    JOIN project_environments pe ON pe.id = dsb.project_environment_id
    JOIN data_source_refs dsr ON dsr.id = dsb.data_source_ref_id
    JOIN pipeline_specs ps ON ps.id = dsr.pipeline_spec_id
    JOIN projects p ON ps.project_id = p.id
        AND pe.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
    JOIN data_sources ds ON ds.id = dsb.data_source_id
        AND ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND ps.deleted_at IS NULL
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND ds.deleted_at IS NULL
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('order_dir') = 'asc'
                AND (dsb.updated_at, ps.slug || '/' || dsr.slug) > (
                    sqlc.narg ('cursor_timestamp')::timestamptz,
                    sqlc.narg ('cursor_slug')::text
                )
            )
            OR (
                sqlc.arg ('order_dir') = 'desc'
                AND (dsb.updated_at, ps.slug || '/' || dsr.slug) < (
                    sqlc.narg ('cursor_timestamp')::timestamptz,
                    sqlc.narg ('cursor_slug')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN dsb.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN dsb.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN ps.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN ps.slug
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN dsr.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN dsr.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: DeleteDataSourceBinding :execrows
DELETE FROM data_source_bindings dsb
USING
    organizations o,
    projects p,
    pipeline_specs ps,
    project_environments pe,
    environments e,
    data_source_refs dsr
WHERE
    dsb.project_environment_id = pe.id
    AND dsb.data_source_ref_id = dsr.id
    AND dsr.pipeline_spec_id = ps.id
    AND ps.project_id = p.id
    AND pe.project_id = p.id
    AND p.organization_id = o.id
    AND pe.environment_id = e.id
    AND e.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND pe.deleted_at IS NULL
    AND ps.slug = sqlc.arg ('pipeline_slug')
    AND ps.deleted_at IS NULL
    AND dsr.slug = sqlc.arg ('data_source_ref_slug');

-- =====================
-- Organization Members
-- =====================

-- name: CreateOrganizationMember :one
INSERT INTO
    organization_members (
        organization_id,
        user_id,
        role_id
    )
VALUES (
        (
            SELECT id
            FROM organizations
            WHERE
                slug = sqlc.arg ('org_slug')
        ),
        (
            SELECT id
            FROM users
            WHERE
                slug = sqlc.arg ('user_slug')
                AND deleted_at IS NULL
            FOR SHARE
        ),
        (
            SELECT id
            FROM roles
            WHERE
                slug = sqlc.arg ('role_slug')
                AND deleted_at IS NULL
                AND organization_id = (
                    SELECT id
                    FROM organizations
                    WHERE
                        slug = sqlc.arg ('org_slug')
                )
        )
    )
RETURNING
    *,
    (SELECT email FROM users WHERE id = organization_members.user_id) AS email;

-- name: FindOrganizationMember :one
SELECT om.*, u.slug, u.email, r.slug AS role_slug
FROM
    organization_members om
    JOIN users u ON om.user_id = u.id
    JOIN organizations o ON om.organization_id = o.id
    JOIN roles r ON om.role_id = r.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND u.slug = sqlc.arg ('user_slug');

-- name: FindOrganizationMemberByEmail :one
SELECT om.*, u.slug, u.email, r.slug AS role_slug
FROM
    organization_members om
    JOIN users u ON om.user_id = u.id
    JOIN organizations o ON om.organization_id = o.id
    JOIN roles r ON om.role_id = r.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND lower(u.email COLLATE pg_catalog.pg_c_utf8) =
        lower(sqlc.arg ('email')::text COLLATE pg_catalog.pg_c_utf8)
ORDER BY
    u.created_at ASC,
    u.slug ASC
LIMIT 1;

-- name: ListOrganizationMembers :many
SELECT om.*, u.slug, u.email, r.slug AS role_slug
FROM
    organization_members om
    JOIN users u ON om.user_id = u.id
    JOIN organizations o ON om.organization_id = o.id
    JOIN roles r ON om.role_id = r.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('sort_by') = 'created_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (om.created_at, u.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (om.created_at, u.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'updated_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (om.updated_at, u.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (om.updated_at, u.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'email'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (u.email, u.slug) > (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (u.email, u.slug) < (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN om.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN om.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN om.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN om.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'email'
        AND sqlc.arg ('order_dir') = 'asc' THEN u.email
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'email'
        AND sqlc.arg ('order_dir') = 'desc' THEN u.email
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN u.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN u.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: ListUserOrganizations :many
SELECT
    om.*,
    o.name,
    o.slug,
    o.settings,
    o.created_at AS org_created_at,
    o.updated_at AS org_updated_at,
    r.slug AS role_slug
FROM
    organization_members om
    JOIN organizations o ON om.organization_id = o.id
    JOIN users u ON om.user_id = u.id
    JOIN roles r ON om.role_id = r.id
WHERE
    u.slug = sqlc.arg ('slug')
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('sort_by') = 'created_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (o.created_at, o.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (o.created_at, o.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'updated_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (o.updated_at, o.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (o.updated_at, o.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'name'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (o.name, o.slug) > (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (o.name, o.slug) < (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN o.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN o.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN o.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN o.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'asc' THEN o.name
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'desc' THEN o.name
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN o.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN o.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: UpdateOrganizationMember :exec
UPDATE organization_members
SET
    role_id = (
        SELECT id
        FROM roles
        WHERE
            slug = sqlc.arg ('role_slug')
            AND deleted_at IS NULL
            AND organization_id = (
                SELECT id
                FROM organizations
                WHERE
                    slug = sqlc.arg ('org_slug')
            )
    ),
    updated_at = NOW()
WHERE
    organization_id = (
        SELECT id
        FROM organizations
        WHERE
            slug = sqlc.arg ('org_slug')
    )
    AND user_id = (
        SELECT id
        FROM users
        WHERE
            slug = sqlc.arg ('user_slug')
    );

-- name: DisconnectMemberGrants :exec
WITH revoked AS (
    UPDATE credentials c
    SET member_id = NULL, status = 'revoked', revoked_at = NOW(), updated_at = NOW(),
        failure_code = 'OAUTH_RECONNECT_REQUIRED',
        failure_message = 'Disconnected locally. Reconnect with a current member.'
    FROM organization_members m
    JOIN users u ON u.id = m.user_id
    JOIN organizations o ON o.id = m.organization_id
    WHERE o.slug = sqlc.arg('org_slug') AND u.slug = sqlc.arg('user_slug')
        AND c.organization_id = o.id AND c.member_id = m.id AND c.status = 'active'
    RETURNING c.id, c.organization_id, c.failure_message
), cleared AS (
    UPDATE credential_oauth_grants g SET encrypted_token_set = ''::bytea, updated_at = NOW()
    FROM revoked r WHERE g.credential_id = r.id
)
UPDATE data_sources ds SET is_active = false, test_error = r.failure_message,
    connection_test_revision = ds.connection_test_revision + 1, updated_at = NOW()
FROM revoked r WHERE ds.organization_id = r.organization_id AND ds.credential_id = r.id;

-- name: RemoveOrganizationMember :exec
DELETE FROM organization_members
WHERE
    organization_id = (
        SELECT id
        FROM organizations
        WHERE
            slug = sqlc.arg ('org_slug')
    )
    AND user_id = (
        SELECT id
        FROM users
        WHERE
            slug = sqlc.arg ('user_slug')
    );

-- name: CountOrganizationMembers :one
SELECT COUNT(*)
FROM
    organization_members om
    JOIN organizations o ON om.organization_id = o.id
    JOIN users u ON om.user_id = u.id AND u.deleted_at IS NULL
WHERE
    o.slug = sqlc.arg ('org_slug');

-- name: CountOrganizationMembersByRole :one
SELECT COUNT(*)
FROM
    organization_members om
    JOIN organizations o ON om.organization_id = o.id
    JOIN users u ON om.user_id = u.id AND u.deleted_at IS NULL
    JOIN roles r ON om.role_id = r.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND r.slug = sqlc.arg ('role_slug');

-- =====================
-- Organization Member Invitations
-- =====================

-- name: CreateOrganizationMemberInvitation :one
WITH inserted AS (
    INSERT INTO
        organization_member_invitations (
            organization_id,
            slug,
            email,
            role_id,
            invited_by_user_id,
            token_hash,
            expires_at
        )
    VALUES (
            (
                SELECT id
                FROM organizations
                WHERE
                    slug = sqlc.arg ('org_slug')
            ),
            sqlc.arg ('invitation_slug'),
            lower(sqlc.arg ('email')::text COLLATE pg_catalog.pg_c_utf8),
            (
                SELECT id
                FROM roles
                WHERE
                    slug = sqlc.arg ('role_slug')
                    AND deleted_at IS NULL
                    AND organization_id = (
                        SELECT id
                        FROM organizations
                        WHERE
                            slug = sqlc.arg ('org_slug')
                    )
            ),
            (
                SELECT id
                FROM users
                WHERE
                    slug = sqlc.narg ('invited_by_user_slug')
            ),
            sqlc.arg ('token_hash'),
            sqlc.arg ('expires_at')
        )
    RETURNING
        *
)
SELECT
    inserted.*,
    o.slug AS organization_slug,
    r.slug AS role_slug,
    COALESCE(invited_by.slug::text, '') AS invited_by_user_slug,
    COALESCE(accepted_by.slug::text, '') AS accepted_user_slug
FROM
    inserted
    JOIN organizations o ON inserted.organization_id = o.id
    JOIN roles r ON inserted.role_id = r.id
    LEFT JOIN users invited_by ON inserted.invited_by_user_id = invited_by.id
    LEFT JOIN users accepted_by ON inserted.accepted_by_user_id = accepted_by.id;

-- name: FindOrganizationMemberInvitation :one
WITH locked AS MATERIALIZED (
    SELECT omi.*
    FROM organization_member_invitations omi
    JOIN organizations o ON omi.organization_id = o.id
    WHERE o.slug = sqlc.arg ('org_slug') AND omi.slug = sqlc.arg ('invitation_slug')
    FOR NO KEY UPDATE OF omi
)
SELECT
    omi.*,
    o.slug AS organization_slug,
    r.slug AS role_slug,
    COALESCE(invited_by.slug::text, '') AS invited_by_user_slug,
    COALESCE(accepted_by.slug::text, '') AS accepted_user_slug
FROM
    locked omi
    JOIN organizations o ON omi.organization_id = o.id
    JOIN roles r ON omi.role_id = r.id
    LEFT JOIN users invited_by ON omi.invited_by_user_id = invited_by.id
    LEFT JOIN users accepted_by ON omi.accepted_by_user_id = accepted_by.id;

-- name: LockOrganizationInvitationRecipient :exec
SELECT id FROM users WHERE slug = sqlc.arg ('user_slug') AND deleted_at IS NULL FOR SHARE;

-- name: OrganizationInvitationRecipientMatches :one
SELECT (lower(sqlc.arg ('invite_email')::text COLLATE pg_catalog.pg_c_utf8) =
        lower(sqlc.arg ('user_email')::text COLLATE pg_catalog.pg_c_utf8))::boolean AS matches;

-- name: FindOrganizationMemberInvitationByTokenHash :one
WITH locked AS MATERIALIZED (
    SELECT *
    FROM organization_member_invitations
    WHERE token_hash = sqlc.arg ('token_hash')
    FOR NO KEY UPDATE
)
SELECT
    omi.*,
    o.slug AS organization_slug,
    r.slug AS role_slug,
    COALESCE(invited_by.slug::text, '') AS invited_by_user_slug,
    COALESCE(accepted_by.slug::text, '') AS accepted_user_slug
FROM
    locked omi
    JOIN organizations o ON omi.organization_id = o.id
    JOIN roles r ON omi.role_id = r.id
    LEFT JOIN users invited_by ON omi.invited_by_user_id = invited_by.id
    LEFT JOIN users accepted_by ON omi.accepted_by_user_id = accepted_by.id;

-- name: HasPendingInvitationForSignup :one
WITH pending AS MATERIALIZED (
    SELECT omi.expires_at
    FROM organization_member_invitations omi
    JOIN roles r ON r.id = omi.role_id AND r.organization_id = omi.organization_id
    WHERE lower(omi.email COLLATE pg_catalog.pg_c_utf8) =
          lower(sqlc.arg ('email')::text COLLATE pg_catalog.pg_c_utf8)
        AND (sqlc.narg ('token_hash')::text IS NULL OR omi.token_hash = sqlc.narg ('token_hash'))
        AND omi.status = 'pending'
        AND omi.expires_at > clock_timestamp() AT TIME ZONE 'UTC'
        AND r.deleted_at IS NULL
    ORDER BY omi.expires_at DESC
    LIMIT 1
    FOR SHARE OF omi, r
)
SELECT EXISTS (SELECT 1 FROM pending WHERE expires_at > clock_timestamp() AT TIME ZONE 'UTC');

-- name: FindPendingOrganizationMemberInvitationByEmail :one
SELECT
    omi.*,
    o.slug AS organization_slug,
    r.slug AS role_slug,
    COALESCE(invited_by.slug::text, '') AS invited_by_user_slug,
    COALESCE(accepted_by.slug::text, '') AS accepted_user_slug
FROM
    organization_member_invitations omi
    JOIN organizations o ON omi.organization_id = o.id
    JOIN roles r ON omi.role_id = r.id
    LEFT JOIN users invited_by ON omi.invited_by_user_id = invited_by.id
    LEFT JOIN users accepted_by ON omi.accepted_by_user_id = accepted_by.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND lower(omi.email COLLATE pg_catalog.pg_c_utf8) =
        lower(sqlc.arg ('email')::text COLLATE pg_catalog.pg_c_utf8)
    AND omi.status = 'pending'
ORDER BY omi.expires_at DESC, omi.slug ASC
LIMIT 1;

-- name: ListOrganizationMemberInvitations :many
SELECT
    omi.*,
    o.slug AS organization_slug,
    r.slug AS role_slug,
    COALESCE(invited_by.slug::text, '') AS invited_by_user_slug,
    COALESCE(accepted_by.slug::text, '') AS accepted_user_slug
FROM
    organization_member_invitations omi
    JOIN organizations o ON omi.organization_id = o.id
    JOIN roles r ON omi.role_id = r.id
    LEFT JOIN users invited_by ON omi.invited_by_user_id = invited_by.id
    LEFT JOIN users accepted_by ON omi.accepted_by_user_id = accepted_by.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND (
        sqlc.narg ('invitation_slug')::text IS NULL
        OR omi.slug = sqlc.narg ('invitation_slug')::text
    )
    AND (
        sqlc.narg ('status')::text IS NULL
        OR CASE
            WHEN omi.status = 'pending' AND omi.expires_at <= sqlc.narg ('effective_as_of')::timestamp THEN 'expired'
            ELSE omi.status
        END = sqlc.narg ('status')::text
    )
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('sort_by') = 'created_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (omi.created_at, omi.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (omi.created_at, omi.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'updated_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (omi.updated_at, omi.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (omi.updated_at, omi.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'email'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (omi.email, omi.slug) > (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (omi.email, omi.slug) < (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'expires_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (omi.expires_at, omi.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (omi.expires_at, omi.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN omi.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN omi.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN omi.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN omi.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'email'
        AND sqlc.arg ('order_dir') = 'asc' THEN omi.email
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'email'
        AND sqlc.arg ('order_dir') = 'desc' THEN omi.email
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'expires_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN omi.expires_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'expires_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN omi.expires_at
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN omi.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN omi.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: ExpirePendingOrganizationMemberInvitations :many
WITH expired AS (
    UPDATE organization_member_invitations omi
    SET
        status = 'expired',
        expired_at = sqlc.arg ('expired_at'),
        updated_at = sqlc.arg ('expired_at')
    WHERE
        omi.organization_id = (
            SELECT id
            FROM organizations
            WHERE
                slug = sqlc.arg ('org_slug')
        )
        AND omi.status = 'pending'
        AND omi.expires_at <= sqlc.arg ('expired_at')
    RETURNING omi.*
)
SELECT
    expired.*,
    o.slug AS organization_slug,
    r.slug AS role_slug,
    COALESCE(invited_by.slug::text, '') AS invited_by_user_slug,
    COALESCE(accepted_by.slug::text, '') AS accepted_user_slug
FROM
    expired
    JOIN organizations o ON expired.organization_id = o.id
    JOIN roles r ON expired.role_id = r.id
    LEFT JOIN users invited_by ON expired.invited_by_user_id = invited_by.id
    LEFT JOIN users accepted_by ON expired.accepted_by_user_id = accepted_by.id
ORDER BY
    expired.updated_at ASC,
    expired.slug ASC;

-- name: ListPendingOrganizationMemberInvitationsByEmail :many
SELECT
    omi.*,
    o.slug AS organization_slug,
    r.slug AS role_slug,
    COALESCE(invited_by.slug::text, '') AS invited_by_user_slug,
    COALESCE(accepted_by.slug::text, '') AS accepted_user_slug
FROM
    organization_member_invitations omi
    JOIN organizations o ON omi.organization_id = o.id
    JOIN roles r ON omi.role_id = r.id
    LEFT JOIN users invited_by ON omi.invited_by_user_id = invited_by.id
    LEFT JOIN users accepted_by ON omi.accepted_by_user_id = accepted_by.id
WHERE
    lower(omi.email COLLATE pg_catalog.pg_c_utf8) =
        lower(sqlc.arg ('email')::text COLLATE pg_catalog.pg_c_utf8)
    AND omi.status = 'pending'
    AND omi.expires_at > sqlc.arg ('as_of')
ORDER BY
    omi.created_at ASC,
    omi.slug ASC;

-- name: RefreshOrganizationMemberInvitationToken :one
WITH refreshed AS (
    UPDATE organization_member_invitations omi
    SET
        token_hash = sqlc.arg ('token_hash'),
        expires_at = sqlc.arg ('expires_at'),
        last_sent_at = sqlc.arg ('last_sent_at'),
        updated_at = sqlc.arg ('last_sent_at')
    WHERE
        omi.organization_id = (
            SELECT id
            FROM organizations
            WHERE
                slug = sqlc.arg ('org_slug')
        )
        AND omi.slug = sqlc.arg ('invitation_slug')
        AND omi.status = 'pending'
    RETURNING
        *
)
SELECT
    refreshed.*,
    o.slug AS organization_slug,
    r.slug AS role_slug,
    COALESCE(invited_by.slug::text, '') AS invited_by_user_slug,
    COALESCE(accepted_by.slug::text, '') AS accepted_user_slug
FROM
    refreshed
    JOIN organizations o ON refreshed.organization_id = o.id
    JOIN roles r ON refreshed.role_id = r.id
    LEFT JOIN users invited_by ON refreshed.invited_by_user_id = invited_by.id
    LEFT JOIN users accepted_by ON refreshed.accepted_by_user_id = accepted_by.id;

-- name: AcceptOrganizationMemberInvitation :one
WITH accepted AS (
    UPDATE organization_member_invitations omi
    SET
        status = 'accepted',
        accepted_by_user_id = (
            SELECT id
            FROM users
            WHERE
                slug = sqlc.arg ('accepted_user_slug')
        ),
        accepted_member_id = (
            SELECT om.id
            FROM
                organization_members om
                JOIN users u ON om.user_id = u.id
            WHERE
                om.organization_id = omi.organization_id
                AND u.slug = sqlc.arg ('accepted_user_slug')
        ),
        accepted_at = sqlc.arg ('accepted_at'),
        updated_at = sqlc.arg ('accepted_at')
    WHERE
        omi.organization_id = (
            SELECT id
            FROM organizations
            WHERE
                slug = sqlc.arg ('org_slug')
        )
        AND omi.slug = sqlc.arg ('invitation_slug')
        AND omi.status = 'pending'
    RETURNING
        *
)
SELECT
    accepted.*,
    o.slug AS organization_slug,
    r.slug AS role_slug,
    COALESCE(invited_by.slug::text, '') AS invited_by_user_slug,
    COALESCE(accepted_by.slug::text, '') AS accepted_user_slug
FROM
    accepted
    JOIN organizations o ON accepted.organization_id = o.id
    JOIN roles r ON accepted.role_id = r.id
    LEFT JOIN users invited_by ON accepted.invited_by_user_id = invited_by.id
    LEFT JOIN users accepted_by ON accepted.accepted_by_user_id = accepted_by.id;

-- name: DeclineOrganizationMemberInvitation :one
WITH declined AS (
    UPDATE organization_member_invitations omi
    SET
        status = 'declined',
        declined_at = sqlc.arg ('declined_at'),
        updated_at = sqlc.arg ('declined_at')
    WHERE
        omi.organization_id = (
            SELECT id
            FROM organizations
            WHERE
                slug = sqlc.arg ('org_slug')
        )
        AND omi.slug = sqlc.arg ('invitation_slug')
        AND omi.status = 'pending'
    RETURNING
        *
)
SELECT
    declined.*,
    o.slug AS organization_slug,
    r.slug AS role_slug,
    COALESCE(invited_by.slug::text, '') AS invited_by_user_slug,
    COALESCE(accepted_by.slug::text, '') AS accepted_user_slug
FROM
    declined
    JOIN organizations o ON declined.organization_id = o.id
    JOIN roles r ON declined.role_id = r.id
    LEFT JOIN users invited_by ON declined.invited_by_user_id = invited_by.id
    LEFT JOIN users accepted_by ON declined.accepted_by_user_id = accepted_by.id;

-- name: RevokeOrganizationMemberInvitation :one
WITH revoked AS (
    UPDATE organization_member_invitations omi
    SET
        status = 'revoked',
        revoked_at = sqlc.arg ('revoked_at'),
        updated_at = sqlc.arg ('revoked_at')
    WHERE
        omi.organization_id = (
            SELECT id
            FROM organizations
            WHERE
                slug = sqlc.arg ('org_slug')
        )
        AND omi.slug = sqlc.arg ('invitation_slug')
        AND omi.status = 'pending'
    RETURNING
        *
)
SELECT
    revoked.*,
    o.slug AS organization_slug,
    r.slug AS role_slug,
    COALESCE(invited_by.slug::text, '') AS invited_by_user_slug,
    COALESCE(accepted_by.slug::text, '') AS accepted_user_slug
FROM
    revoked
    JOIN organizations o ON revoked.organization_id = o.id
    JOIN roles r ON revoked.role_id = r.id
    LEFT JOIN users invited_by ON revoked.invited_by_user_id = invited_by.id
    LEFT JOIN users accepted_by ON revoked.accepted_by_user_id = accepted_by.id;

-- name: ExpireOrganizationMemberInvitation :one
WITH expired AS (
    UPDATE organization_member_invitations omi
    SET
        status = 'expired',
        expired_at = sqlc.arg ('expired_at'),
        updated_at = sqlc.arg ('expired_at')
    WHERE
        omi.organization_id = (
            SELECT id
            FROM organizations
            WHERE
                slug = sqlc.arg ('org_slug')
        )
        AND omi.slug = sqlc.arg ('invitation_slug')
        AND omi.status = 'pending'
        AND omi.expires_at <= sqlc.arg ('expired_at')
    RETURNING
        *
)
SELECT
    expired.*,
    o.slug AS organization_slug,
    r.slug AS role_slug,
    COALESCE(invited_by.slug::text, '') AS invited_by_user_slug,
    COALESCE(accepted_by.slug::text, '') AS accepted_user_slug
FROM
    expired
    JOIN organizations o ON expired.organization_id = o.id
    JOIN roles r ON expired.role_id = r.id
    LEFT JOIN users invited_by ON expired.invited_by_user_id = invited_by.id
    LEFT JOIN users accepted_by ON expired.accepted_by_user_id = accepted_by.id;

-- =====================
-- Roles
-- =====================

-- name: CreateRole :one
INSERT INTO
    roles (
        organization_id,
        slug,
        name,
        is_default
    )
VALUES (
        (
            SELECT id
            FROM organizations
            WHERE
                slug = sqlc.arg ('org_slug')
        ),
        sqlc.arg ('role_slug'),
        sqlc.arg ('name')::text,
        sqlc.arg ('is_default')::boolean
    )
RETURNING
    *;

-- name: EnsureDefaultRole :one
WITH org_row AS (
    SELECT id
    FROM organizations
    WHERE slug = sqlc.arg('org_slug')
),
inserted AS (
    INSERT INTO roles (
        organization_id,
        slug,
        name,
        is_default
    )
    SELECT
        org_row.id,
        sqlc.arg('role_slug'),
        sqlc.arg('name')::text,
        true
    FROM org_row
    ON CONFLICT (organization_id, slug) WHERE deleted_at IS NULL DO NOTHING
    RETURNING *
)
SELECT *
FROM inserted
UNION ALL
SELECT r.*
FROM roles r
JOIN org_row o ON r.organization_id = o.id
WHERE r.slug = sqlc.arg('role_slug')
    AND r.deleted_at IS NULL
LIMIT 1;

-- name: FindRoleBySlug :one
SELECT r.*
FROM roles r
    JOIN organizations o ON r.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND r.slug = sqlc.arg ('role_slug')
    AND r.deleted_at IS NULL;

-- name: ListRolesByOrganization :many
SELECT r.*
FROM roles r
WHERE
    r.organization_id = (
        SELECT id
        FROM organizations
        WHERE
            slug = sqlc.arg ('org_slug')
    )
    AND (
        (
            sqlc.arg ('only_deleted')::boolean
            AND r.deleted_at IS NOT NULL
        )
        OR (
            NOT sqlc.arg ('only_deleted')::boolean
            AND (
                sqlc.arg ('include_deleted')::boolean
                OR r.deleted_at IS NULL
            )
        )
    )
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('sort_by') = 'created_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (r.created_at, r.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (r.created_at, r.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'updated_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (r.updated_at, r.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (r.updated_at, r.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz AT TIME ZONE 'UTC',
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'name'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (r.name, r.slug) > (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (r.name, r.slug) < (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN r.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN r.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN r.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN r.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'asc' THEN r.name
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'desc' THEN r.name
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN r.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN r.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: GetUserPermissionsInOrganization :many
SELECT
    COALESCE(p.resource, '') AS resource,
    COALESCE(p.action, '') AS action
FROM
    organization_members om
    JOIN roles r ON om.role_id = r.id
    JOIN users u ON om.user_id = u.id
    JOIN organizations o ON om.organization_id = o.id
    LEFT JOIN role_permissions rp ON rp.role_id = r.id
    LEFT JOIN permissions p ON rp.permission_id = p.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND u.slug = sqlc.arg ('user_slug')
    AND r.deleted_at IS NULL;

-- =====================
-- API Keys
-- =====================

-- name: CreateAPIKey :one
INSERT INTO
    api_keys (
        organization_id,
        slug,
        name,
        description,
        token_hash,
        token_prefix,
        created_by_member_id,
        role_id,
        expires_at,
        can_manage_api_keys
    )
SELECT
    o.id,
    sqlc.arg ('api_key_slug'),
    sqlc.arg ('name'),
    sqlc.narg ('description'),
    sqlc.arg ('token_hash'),
    sqlc.arg ('token_prefix'),
    (
        SELECT om.id
        FROM organization_members om
        JOIN users u ON u.id = om.user_id
        WHERE om.organization_id = o.id
            AND u.slug = sqlc.narg ('created_by_user_slug')
        LIMIT 1
    ),
    r.id,
    sqlc.narg ('expires_at'),
    sqlc.arg ('can_manage_api_keys')
FROM
    organizations o
    JOIN roles r ON r.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND r.slug = sqlc.arg ('role_slug')
    AND r.deleted_at IS NULL
RETURNING
    api_keys.*;

-- name: FindAPIKeyBySlug :one
SELECT
    ak.*,
    r.slug AS role_slug,
    COALESCE(u.slug, '') AS created_by_user_slug
FROM
    api_keys ak
    JOIN organizations o ON ak.organization_id = o.id
    JOIN roles r ON ak.role_id = r.id
    LEFT JOIN organization_members om ON ak.created_by_member_id = om.id
    LEFT JOIN users u ON om.user_id = u.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ak.slug = sqlc.arg ('api_key_slug');

-- name: LockAPIKeyRoleBySlug :one
SELECT r.slug AS role_slug
FROM api_keys ak
JOIN organizations o ON ak.organization_id = o.id
JOIN roles r ON ak.role_id = r.id
WHERE o.slug = sqlc.arg ('org_slug')
    AND ak.slug = sqlc.arg ('api_key_slug')
FOR UPDATE OF ak;

-- name: ListAPIKeysByOrganization :many
SELECT
    ak.*,
    r.slug AS role_slug,
    COALESCE(u.slug, '') AS created_by_user_slug
FROM
    api_keys ak
    JOIN organizations o ON ak.organization_id = o.id
    JOIN roles r ON ak.role_id = r.id
    LEFT JOIN organization_members om ON ak.created_by_member_id = om.id
    LEFT JOIN users u ON om.user_id = u.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND (
        sqlc.arg ('role_slug_filter')::text = ''
        OR r.slug = sqlc.arg ('role_slug_filter')
    )
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('sort_by') = 'created_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (ak.created_at, ak.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (ak.created_at, ak.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'updated_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (ak.updated_at, ak.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (ak.updated_at, ak.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'name'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (ak.name, ak.slug) > (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (ak.name, ak.slug) < (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN ak.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN ak.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN ak.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN ak.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'asc' THEN ak.name
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'desc' THEN ak.name
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN ak.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN ak.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: UpdateAPIKey :exec
UPDATE api_keys ak
SET
    name = sqlc.arg ('name'),
    description = sqlc.narg ('description'),
    expires_at = sqlc.narg ('expires_at'),
    can_manage_api_keys = CASE
        WHEN sqlc.arg ('can_manage_api_keys_set')::boolean THEN sqlc.arg ('can_manage_api_keys')
        ELSE ak.can_manage_api_keys
    END,
    updated_at = NOW()
FROM organizations o
WHERE
    ak.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ak.slug = sqlc.arg ('api_key_slug');

-- name: RevokeAPIKey :exec
UPDATE api_keys ak
SET
    revoked_at = NOW(),
    updated_at = NOW()
FROM organizations o
WHERE
    ak.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ak.slug = sqlc.arg ('api_key_slug')
    AND ak.revoked_at IS NULL;

-- name: DeleteRevokedAPIKey :execrows
DELETE FROM api_keys ak USING organizations o
WHERE
    ak.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ak.slug = sqlc.arg ('api_key_slug')
    AND ak.revoked_at IS NOT NULL;

-- name: RotateAPIKey :one
WITH rotated AS (
    UPDATE api_keys ak
    SET
        token_hash = sqlc.arg ('token_hash'),
        token_prefix = sqlc.arg ('token_prefix'),
        last_used_at = NULL,
        updated_at = NOW()
    FROM organizations o
    WHERE
        ak.organization_id = o.id
        AND o.slug = sqlc.arg ('org_slug')
        AND ak.slug = sqlc.arg ('api_key_slug')
        AND ak.revoked_at IS NULL
    RETURNING
        ak.*
)
SELECT
    rotated.*,
    r.slug AS role_slug,
    COALESCE(u.slug, '') AS created_by_user_slug
FROM
    rotated
    JOIN roles r ON rotated.role_id = r.id
    LEFT JOIN organization_members om ON rotated.created_by_member_id = om.id
    LEFT JOIN users u ON om.user_id = u.id;

-- name: FindActiveAPIKeyByTokenHash :one
SELECT
    ak.*,
    o.slug AS org_slug,
    r.slug AS role_slug
FROM
    api_keys ak
    JOIN organizations o ON ak.organization_id = o.id
    JOIN roles r ON ak.role_id = r.id
WHERE
    ak.token_hash = sqlc.arg ('token_hash')
    AND r.deleted_at IS NULL
    AND ak.revoked_at IS NULL
    AND (
        ak.expires_at IS NULL
        OR ak.expires_at > NOW()
    );

-- name: MarkAPIKeyUsed :execrows
UPDATE api_keys ak
SET
    last_used_at = NOW(),
    updated_at = NOW()
FROM organizations o
WHERE
    ak.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ak.slug = sqlc.arg ('api_key_slug')
    AND ak.revoked_at IS NULL
    AND (
        ak.expires_at IS NULL
        OR ak.expires_at > NOW()
    );

-- =====================
-- Personal Access Tokens
-- =====================

-- name: CreatePersonalAccessToken :one
INSERT INTO
    personal_access_tokens (
        user_id,
        slug,
        name,
        description,
        token_hash,
        token_prefix,
        expires_at,
        can_manage_personal_access_tokens
    )
SELECT
    u.id,
    sqlc.arg ('pat_slug'),
    sqlc.arg ('name'),
    sqlc.narg ('description'),
    sqlc.arg ('token_hash'),
    sqlc.arg ('token_prefix'),
    sqlc.narg ('expires_at'),
    sqlc.arg ('can_manage_personal_access_tokens')
FROM users u
WHERE
    u.slug = sqlc.arg ('user_slug')
    AND u.deleted_at IS NULL
FOR SHARE OF u
RETURNING
    personal_access_tokens.*;

-- name: FindPersonalAccessTokenBySlug :one
SELECT
    pat.*,
    u.slug AS user_slug
FROM
    personal_access_tokens pat
    JOIN users u ON pat.user_id = u.id
WHERE
    u.slug = sqlc.arg ('user_slug')
    AND pat.slug = sqlc.arg ('pat_slug');

-- name: ListPersonalAccessTokensByUser :many
SELECT
    pat.*,
    u.slug AS user_slug
FROM
    personal_access_tokens pat
    JOIN users u ON pat.user_id = u.id
WHERE
    u.slug = sqlc.arg ('user_slug')
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('sort_by') = 'created_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (pat.created_at, pat.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (pat.created_at, pat.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'updated_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (pat.updated_at, pat.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (pat.updated_at, pat.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'name'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (pat.name, pat.slug) > (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (pat.name, pat.slug) < (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN pat.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN pat.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN pat.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN pat.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'asc' THEN pat.name
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'desc' THEN pat.name
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN pat.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN pat.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: UpdatePersonalAccessToken :execrows
UPDATE personal_access_tokens pat
SET
    name = sqlc.arg ('name'),
    description = CASE
        WHEN sqlc.arg ('description_set')::boolean THEN sqlc.narg ('description')
        ELSE pat.description
    END,
    expires_at = CASE
        WHEN sqlc.arg ('expires_at_set')::boolean THEN sqlc.narg ('expires_at')
        ELSE pat.expires_at
    END,
    can_manage_personal_access_tokens = CASE
        WHEN sqlc.arg ('can_manage_personal_access_tokens_set')::boolean THEN sqlc.arg ('can_manage_personal_access_tokens')
        ELSE pat.can_manage_personal_access_tokens
    END,
    updated_at = NOW()
FROM users u
WHERE
    pat.user_id = u.id
    AND u.slug = sqlc.arg ('user_slug')
    AND pat.slug = sqlc.arg ('pat_slug')
    AND pat.revoked_at IS NULL;

-- name: RevokePersonalAccessToken :execrows
UPDATE personal_access_tokens pat
SET
    revoked_at = NOW(),
    updated_at = NOW()
FROM users u
WHERE
    pat.user_id = u.id
    AND u.slug = sqlc.arg ('user_slug')
    AND pat.slug = sqlc.arg ('pat_slug')
    AND pat.revoked_at IS NULL;

-- name: DeleteRevokedPersonalAccessToken :execrows
DELETE FROM personal_access_tokens pat USING users u
WHERE
    pat.user_id = u.id
    AND u.slug = sqlc.arg ('user_slug')
    AND pat.slug = sqlc.arg ('pat_slug')
    AND pat.revoked_at IS NOT NULL;

-- name: RotatePersonalAccessToken :one
WITH rotated AS (
    UPDATE personal_access_tokens pat
    SET
        token_hash = sqlc.arg ('token_hash'),
        token_prefix = sqlc.arg ('token_prefix'),
        last_used_at = NULL,
        updated_at = NOW()
    FROM users u
    WHERE
        pat.user_id = u.id
        AND u.slug = sqlc.arg ('user_slug')
        AND pat.slug = sqlc.arg ('pat_slug')
        AND pat.revoked_at IS NULL
        AND (
            pat.expires_at IS NULL
            OR pat.expires_at > NOW()
        )
    RETURNING
        pat.*
)
SELECT
    rotated.*,
    u.slug AS user_slug
FROM
    rotated
    JOIN users u ON rotated.user_id = u.id;

-- name: FindActivePersonalAccessTokenByTokenHash :one
SELECT
    pat.*,
    u.slug AS user_slug
FROM
    personal_access_tokens pat
    JOIN users u ON pat.user_id = u.id
WHERE
    pat.token_hash = sqlc.arg ('token_hash')
    AND u.deleted_at IS NULL
    AND pat.revoked_at IS NULL
    AND (
        pat.expires_at IS NULL
        OR pat.expires_at > NOW()
    );

-- name: MarkPersonalAccessTokenUsed :execrows
UPDATE personal_access_tokens pat
SET
    last_used_at = NOW(),
    updated_at = NOW()
FROM users u
WHERE
    pat.user_id = u.id
    AND u.slug = sqlc.arg ('user_slug')
    AND pat.slug = sqlc.arg ('pat_slug')
    AND pat.revoked_at IS NULL
    AND (
        pat.expires_at IS NULL
        OR pat.expires_at > NOW()
    );

-- name: UpdateRole :execresult
UPDATE roles
SET
    name = sqlc.arg ('name')::text,
    updated_at = NOW()
WHERE
    organization_id = (
        SELECT id
        FROM organizations
        WHERE
            slug = sqlc.arg ('org_slug')
    )
    AND slug = sqlc.arg ('role_slug')
    AND is_default = false
    AND deleted_at IS NULL;

-- name: DeleteRole :execresult
UPDATE roles
SET
    deleted_at = NOW(),
    delete_reason = sqlc.narg ('delete_reason'),
    updated_at = NOW()
WHERE
    organization_id = (
        SELECT id
        FROM organizations
        WHERE
            slug = sqlc.arg ('org_slug')
    )
    AND slug = sqlc.arg ('role_slug')
    AND is_default = false
    AND deleted_at IS NULL;

-- name: RestoreRole :execresult
UPDATE roles
SET
    deleted_at = NULL,
    delete_reason = NULL,
    updated_at = NOW()
WHERE
    organization_id = (
        SELECT id
        FROM organizations
        WHERE
            slug = sqlc.arg ('org_slug')
    )
    AND slug = sqlc.arg ('role_slug')
    AND is_default = false
    AND deleted_at IS NOT NULL;

-- =====================
-- Permissions
-- =====================

-- name: CreatePermission :one
INSERT INTO
    permissions (resource, action)
VALUES (
        sqlc.arg ('resource')::text,
        sqlc.arg ('action')::text
    )
ON CONFLICT (resource, action) DO
UPDATE
SET
    resource = EXCLUDED.resource
RETURNING
    *;

-- name: FindOrCreatePermissions :many
INSERT INTO
    permissions (resource, action)
SELECT *
FROM UNNEST(
        sqlc.arg ('resources')::text [], sqlc.arg ('actions')::text []
    ) AS t (resource, action)
ON CONFLICT (resource, action) DO
UPDATE
SET
    resource = EXCLUDED.resource
RETURNING
    *;

-- name: ListAllPermissions :many
-- Bounded by design: permissions are generated from finite resource/action enums.
SELECT * FROM permissions ORDER BY resource, action;

-- name: ListPermissionsForRole :many
SELECT p.*
FROM
    permissions p
    JOIN role_permissions rp ON p.id = rp.permission_id
    JOIN roles r ON rp.role_id = r.id
WHERE
    r.organization_id = (
        SELECT id
        FROM organizations
        WHERE
            slug = sqlc.arg ('org_slug')
    )
    AND r.slug = sqlc.arg ('role_slug')
    -- Older installations could reuse an archived role's slug. Never mix
    -- permissions from several identities, even if all are now archived.
    AND (r.deleted_at IS NULL OR NOT EXISTS (
        SELECT 1 FROM roles other
        WHERE other.organization_id = r.organization_id
            AND other.slug = r.slug AND other.id <> r.id
    ))
ORDER BY p.resource, p.action;

-- name: AddPermissionToRole :exec
INSERT INTO
    role_permissions (role_id, permission_id)
VALUES (
        (
            SELECT id
            FROM roles
            WHERE
                organization_id = (
                    SELECT id
                    FROM organizations
                    WHERE
                        slug = sqlc.arg ('org_slug')
                )
                AND slug = sqlc.arg ('role_slug')
                AND deleted_at IS NULL
        ),
        (
            SELECT id
            FROM permissions
            WHERE
                resource = sqlc.arg ('resource')::text
                AND action = sqlc.arg ('action')::text
        )
    )
ON CONFLICT DO NOTHING;

-- name: RemovePermissionFromRole :exec
DELETE FROM role_permissions
WHERE
    role_id = (
        SELECT id
        FROM roles
        WHERE
            organization_id = (
                SELECT id
                FROM organizations
                WHERE
                    slug = sqlc.arg ('org_slug')
            )
            AND slug = sqlc.arg ('role_slug')
            AND deleted_at IS NULL
    )
    AND permission_id = (
        SELECT id
        FROM permissions
        WHERE
            resource = sqlc.arg ('resource')::text
            AND action = sqlc.arg ('action')::text
    );

-- name: ClearRolePermissions :exec
DELETE FROM role_permissions
WHERE
    role_id = (
        SELECT id
        FROM roles
        WHERE
            organization_id = (
                SELECT id
                FROM organizations
                WHERE
                    slug = sqlc.arg ('org_slug')
            )
            AND slug = sqlc.arg ('role_slug')
            AND deleted_at IS NULL
    );

-- =====================
-- Data Sources
-- =====================

-- name: CreateDataSource :one
INSERT INTO
    data_sources (
        organization_id,
        credential_id,
        name,
        slug,
        type,
        config,
        is_active,
        read_only
    )
SELECT
        o.id,
        c.id,
        sqlc.arg ('name'),
        sqlc.arg ('slug'),
        sqlc.arg ('type'),
        sqlc.arg ('config_json')::jsonb,
        false,
        sqlc.arg ('read_only')
FROM organizations o
JOIN credentials c ON c.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND c.slug = sqlc.arg ('credential_slug')
RETURNING
    *;

-- name: FindDataSourceBySlug :one
SELECT
    sqlc.embed(ds),
    jsonb_build_object(
        'slug', c.slug,
        'kind', c.kind,
        'status', c.status,
        'provider', CASE
            WHEN c.kind = 'oauth2_grant' THEN COALESCE(g.provider, ds.type)
            ELSE ''
        END,
        'updated_at', c.updated_at,
        'access_token_expires_at', g.access_token_expires_at,
        'scopes', COALESCE(g.scopes, '{}'::text[]),
        'account', COALESCE(g.account, '{}'::jsonb),
        'last_refreshed_at', g.last_refreshed_at,
        'revoked_at', c.revoked_at,
        'failure_code', c.failure_code,
        'failure_message', c.failure_message
    ) AS credential_metadata
FROM
    data_sources ds
    JOIN organizations o ON ds.organization_id = o.id
    JOIN credentials c
        ON c.organization_id = ds.organization_id
        AND c.id = ds.credential_id
    LEFT JOIN credential_oauth_grants g ON g.credential_id = c.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.deleted_at IS NULL;

-- name: IsDataSourceSlugReserved :one
SELECT EXISTS (
    SELECT 1
    FROM data_sources ds
    JOIN organizations o ON ds.organization_id = o.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND ds.slug = sqlc.arg ('ds_slug')
);

-- name: UpdateDataSourceCredentials :exec
WITH target AS (
    SELECT
        ds.id,
        ds.credential_id AS old_credential_id
    FROM data_sources ds
    JOIN organizations o ON ds.organization_id = o.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND ds.slug = sqlc.arg ('ds_slug')
        AND ds.deleted_at IS NULL
    FOR UPDATE OF ds
),
replacement AS (
    SELECT c.id
    FROM credentials c
    JOIN organizations o ON c.organization_id = o.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND c.slug = sqlc.arg ('credential_slug')
),
attached AS (
    UPDATE data_sources ds
    SET
        credential_id = replacement.id,
        connection_test_revision = ds.connection_test_revision + 1,
        updated_at = NOW()
    FROM target, replacement
    WHERE ds.id = target.id
    RETURNING
        ds.id,
        target.old_credential_id,
        replacement.id AS new_credential_id
),
retired AS (
    UPDATE credentials c
    SET
        member_id = NULL,
        status = 'rotated',
        rotated_at = NOW(),
        encrypted_payload = NULL,
        updated_at = NOW()
    FROM attached
    WHERE
        c.id = attached.old_credential_id
        AND c.id <> attached.new_credential_id
        AND NOT EXISTS (
            SELECT 1
            FROM data_sources ds2
            WHERE
                ds2.credential_id = attached.old_credential_id
                AND ds2.id <> attached.id
                AND (c.member_id IS NULL OR ds2.deleted_at IS NULL)
        )
    RETURNING c.id
),
tombstoned_old_grants AS (
    UPDATE credential_oauth_grants g
    SET
        encrypted_token_set = decode('', 'hex'),
        updated_at = NOW()
    FROM retired
    WHERE g.credential_id = retired.id
    RETURNING g.credential_id
)
SELECT retired.id
FROM retired
LEFT JOIN tombstoned_old_grants ON tombstoned_old_grants.credential_id = retired.id;

-- name: ListDataSourcesByOrg :many
SELECT
    sqlc.embed(ds),
    jsonb_build_object(
        'slug', c.slug,
        'kind', c.kind,
        'status', c.status,
        'provider', CASE
            WHEN c.kind = 'oauth2_grant' THEN COALESCE(g.provider, ds.type)
            ELSE ''
        END,
        'updated_at', c.updated_at,
        'access_token_expires_at', g.access_token_expires_at,
        'scopes', COALESCE(g.scopes, '{}'::text[]),
        'account', COALESCE(g.account, '{}'::jsonb),
        'last_refreshed_at', g.last_refreshed_at,
        'revoked_at', c.revoked_at,
        'failure_code', c.failure_code,
        'failure_message', c.failure_message
    ) AS credential_metadata
FROM
    data_sources ds
    JOIN organizations o ON ds.organization_id = o.id
    JOIN credentials c
        ON c.organization_id = ds.organization_id
        AND c.id = ds.credential_id
    LEFT JOIN credential_oauth_grants g ON g.credential_id = c.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.deleted_at IS NULL
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('sort_by') = 'created_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (ds.created_at, ds.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (ds.created_at, ds.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'updated_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (ds.updated_at, ds.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (ds.updated_at, ds.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'name'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (ds.name, ds.slug) > (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (ds.name, ds.slug) < (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN ds.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN ds.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN ds.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN ds.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'asc' THEN ds.name
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'desc' THEN ds.name
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN ds.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN ds.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: UpdateDataSource :exec
UPDATE data_sources ds
SET
    name = sqlc.arg ('name'),
    config = sqlc.arg ('config_json')::jsonb,
    is_active = sqlc.arg ('is_active'),
    read_only = sqlc.arg ('read_only'),
    connection_test_revision = ds.connection_test_revision + 1,
    updated_at = NOW()
FROM organizations o
WHERE
    ds.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.deleted_at IS NULL;

-- name: SetDataSourceReadOnly :exec
UPDATE data_sources ds
SET
    read_only = sqlc.arg ('read_only'),
    updated_at = NOW()
FROM organizations o
WHERE
    ds.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.deleted_at IS NULL;

-- name: MarkDataSourceTestSuccess :one
UPDATE data_sources ds
SET
    is_active = true,
    test_error = NULL,
    last_tested_at = sqlc.arg ('tested_at_ts'),
    connection_test_revision = ds.connection_test_revision + 1,
    updated_at = NOW()
FROM organizations o
WHERE
    ds.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.connection_test_revision = sqlc.arg ('expected_revision')
    AND ds.deleted_at IS NULL
RETURNING ds.*;

-- name: MarkDataSourceTestFailure :one
UPDATE data_sources ds
SET
    is_active = false,
    test_error = sqlc.arg ('error_message'),
    last_tested_at = sqlc.arg ('tested_at_ts'),
    connection_test_revision = ds.connection_test_revision + 1,
    updated_at = NOW()
FROM organizations o
WHERE
    ds.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.connection_test_revision = sqlc.arg ('expected_revision')
    AND ds.deleted_at IS NULL
RETURNING ds.*;

-- name: DataSourceHasProjectBackendReferences :one
SELECT EXISTS (
    SELECT 1
    FROM
        data_sources ds
        JOIN organizations o ON ds.organization_id = o.id
        JOIN projects p ON p.organization_id = o.id
            AND p.pipeline_backend_data_source_id = ds.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND ds.slug = sqlc.arg ('ds_slug')
        AND ds.deleted_at IS NULL
);

-- name: LockDataSourceForUpdate :one
-- Serialize sibling deletions before the separate DeleteDataSource statement
-- takes its snapshot. Match the credential-before-source order of refresh.
WITH locked_org AS MATERIALIZED (
    SELECT o.id FROM organizations o WHERE o.slug = sqlc.arg('org_slug') FOR NO KEY UPDATE
), target AS MATERIALIZED (
    SELECT ds.id, ds.organization_id, ds.credential_id
    FROM locked_org o JOIN data_sources ds ON ds.organization_id = o.id
    WHERE ds.slug = sqlc.arg('ds_slug') AND ds.deleted_at IS NULL
), locked_member_credential AS MATERIALIZED (
    SELECT c.id FROM target t
    JOIN credentials c ON (c.organization_id, c.id) = (t.organization_id, t.credential_id)
    WHERE c.member_id IS NOT NULL
    FOR UPDATE OF c
)
SELECT ds.id FROM target t
JOIN data_sources ds ON (ds.organization_id, ds.id, ds.credential_id) = (t.organization_id, t.id, t.credential_id)
WHERE ds.deleted_at IS NULL AND (SELECT count(*) FROM locked_member_credential) >= 0
FOR UPDATE OF ds;

-- name: LockProjectGitDataSource :one
-- Credential lifecycle operations lock the credential before updating attached sources.
WITH locked_credential AS MATERIALIZED (
    SELECT c.organization_id, c.id FROM credentials c
    JOIN organizations o ON o.id = c.organization_id
    JOIN data_sources ds ON (ds.organization_id, ds.credential_id) = (c.organization_id, c.id)
    WHERE o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('ds_slug') AND ds.deleted_at IS NULL
    FOR SHARE OF c
)
SELECT ds.id FROM data_sources ds
JOIN locked_credential c ON (ds.organization_id, ds.credential_id) = (c.organization_id, c.id)
WHERE ds.slug = sqlc.arg('ds_slug') AND ds.deleted_at IS NULL
FOR UPDATE OF ds;

-- name: DeleteDataSource :execresult
WITH deleted AS (
UPDATE data_sources ds
SET
    is_active = CASE WHEN EXISTS (
        SELECT 1 FROM credentials c WHERE c.id = ds.credential_id AND c.member_id IS NOT NULL
    ) THEN false ELSE ds.is_active END,
    schema_import_status = CASE WHEN ds.type IN ('google_workspace', 'bigquery') AND ds.schema_import_status = 'importing' THEN 'not_imported' ELSE ds.schema_import_status END,
    schema_import_attempt_id = CASE WHEN ds.type IN ('google_workspace', 'bigquery') AND ds.schema_import_status = 'importing' THEN NULL ELSE ds.schema_import_attempt_id END,
    schema_import_standing_job_id = CASE WHEN ds.type IN ('google_workspace', 'bigquery') AND ds.schema_import_status = 'importing' THEN NULL ELSE ds.schema_import_standing_job_id END,
    schema_import_started_at = CASE WHEN ds.type IN ('google_workspace', 'bigquery') AND ds.schema_import_status = 'importing' THEN NULL ELSE ds.schema_import_started_at END,
    connection_test_revision = ds.connection_test_revision + 1,
    deleted_at = NOW(),
    delete_reason = sqlc.narg ('delete_reason'),
    updated_at = NOW()
FROM organizations o
WHERE
    ds.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.deleted_at IS NULL
    AND NOT EXISTS (
        SELECT 1
        FROM projects p
        WHERE
            p.organization_id = o.id
            AND p.pipeline_backend_data_source_id = ds.id
    )
RETURNING ds.id, ds.organization_id, ds.credential_id
), invalidated AS (
    DELETE FROM credential_oauth_installs i USING deleted d
    WHERE i.organization_id = d.organization_id AND i.data_source_id = d.id
        AND (i.member_id IS NOT NULL OR i.provider IN ('google_workspace', 'bigquery')) AND i.consumed_at IS NULL
), revoked AS (
    UPDATE credentials c SET member_id = NULL, status = 'revoked', revoked_at = NOW(), updated_at = NOW(),
        failure_code = 'OAUTH_RECONNECT_REQUIRED',
        failure_message = 'Disconnected locally.'
    FROM deleted d
    WHERE c.organization_id = d.organization_id AND c.id = d.credential_id
        AND c.status = 'active'
        AND (c.member_id IS NOT NULL OR EXISTS (SELECT 1 FROM credential_oauth_grants g
            WHERE g.credential_id = c.id AND g.provider IN ('google_workspace', 'bigquery')))
        AND NOT EXISTS (SELECT 1 FROM data_sources sibling
            WHERE sibling.organization_id = d.organization_id AND sibling.credential_id = d.credential_id
                AND sibling.id <> d.id AND sibling.deleted_at IS NULL)
    RETURNING c.id
), cleared AS (
    UPDATE credential_oauth_grants g SET encrypted_token_set = ''::bytea, updated_at = NOW()
    FROM revoked r WHERE g.credential_id = r.id
)
SELECT id FROM deleted;

-- name: RestoreDataSource :execresult
-- Older tombstones can still point at an active sibling's Google grant.
-- Never attach it to the restored source or revoke it for a live sibling.
WITH locked AS MATERIALIZED (
    SELECT c.id, c.organization_id FROM credentials c
    JOIN organizations o ON o.id = c.organization_id
    JOIN data_sources ds ON (ds.organization_id, ds.credential_id) = (c.organization_id, c.id)
    WHERE o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('ds_slug')
    FOR UPDATE OF c
), target AS MATERIALIZED (
    SELECT ds.id, ds.organization_id, ds.credential_id, ds.deleted_at,
        ds.deleted_at IS NOT NULL AND EXISTS (SELECT 1 FROM credential_oauth_grants g
            WHERE g.credential_id = ds.credential_id AND g.provider IN ('google_workspace', 'bigquery')) AS google
    FROM data_sources ds JOIN organizations o ON o.id = ds.organization_id
    JOIN locked l ON (l.organization_id, l.id) = (ds.organization_id, ds.credential_id)
    WHERE o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('ds_slug')
    FOR UPDATE OF ds
), invalidated AS (
    DELETE FROM credential_oauth_installs i USING target t
    WHERE t.deleted_at IS NOT NULL AND i.organization_id = t.organization_id AND i.data_source_id = t.id
        AND i.provider IN ('google_workspace', 'bigquery') AND i.consumed_at IS NULL
), live_grant AS (
    SELECT c.id, c.organization_id FROM credentials c JOIN target t
        ON (c.organization_id, c.id) = (t.organization_id, t.credential_id)
    WHERE t.google AND c.status = 'active' FOR UPDATE OF c
), revoked AS (
    UPDATE credentials c SET member_id = NULL, status = 'revoked', revoked_at = NOW(), updated_at = NOW(),
        failure_code = 'OAUTH_RECONNECT_REQUIRED', failure_message = 'Disconnected locally.'
    FROM live_grant l WHERE c.id = l.id AND c.organization_id = l.organization_id
        AND NOT EXISTS (SELECT 1 FROM data_sources sibling
            WHERE sibling.organization_id = l.organization_id AND sibling.credential_id = l.id
                AND sibling.deleted_at IS NULL)
    RETURNING c.id
), cleared AS (
    UPDATE credential_oauth_grants g SET encrypted_token_set = ''::bytea, updated_at = NOW()
    FROM revoked r WHERE g.credential_id = r.id
), detached AS (
    INSERT INTO credentials (organization_id, slug, kind, status)
    SELECT l.organization_id, 'grant-' || gen_random_uuid()::text, 'oauth2_grant', 'pending'
    FROM live_grant l WHERE NOT EXISTS (SELECT 1 FROM revoked)
    RETURNING id
)
UPDATE data_sources ds SET
    credential_id = COALESCE((SELECT id FROM detached), ds.credential_id),
    is_active = CASE WHEN t.google THEN false ELSE ds.is_active END,
    schema_import_status = CASE WHEN t.google AND ds.schema_import_status = 'importing' THEN 'not_imported' ELSE ds.schema_import_status END,
    schema_import_attempt_id = CASE WHEN t.google AND ds.schema_import_status = 'importing' THEN NULL ELSE ds.schema_import_attempt_id END,
    schema_import_standing_job_id = CASE WHEN t.google AND ds.schema_import_status = 'importing' THEN NULL ELSE ds.schema_import_standing_job_id END,
    schema_import_started_at = CASE WHEN t.google AND ds.schema_import_status = 'importing' THEN NULL ELSE ds.schema_import_started_at END,
    deleted_at = NULL,
    delete_reason = NULL,
    updated_at = NOW()
FROM target t
WHERE ds.organization_id = t.organization_id AND ds.id = t.id;

-- =====================
-- Credentials
-- =====================

-- name: CreatePendingOAuthCredential :one
INSERT INTO
    credentials (
        organization_id,
        slug,
        kind,
        status
    )
SELECT
    o.id,
    sqlc.arg('credential_slug'),
    'oauth2_grant',
    sqlc.arg('status')
FROM organizations o
WHERE o.slug = sqlc.arg('org_slug')
RETURNING *;

-- name: CreateStaticCredential :one
INSERT INTO
    credentials (
        organization_id,
        slug,
        kind,
        credential_type,
        status,
        encrypted_payload
    )
SELECT
    o.id,
    sqlc.arg('credential_slug'),
    'static_secret',
    sqlc.arg('credential_type'),
    sqlc.arg('status'),
    sqlc.arg('encrypted_payload')
FROM organizations o
WHERE o.slug = sqlc.arg('org_slug')
RETURNING *;

-- name: CreatePipelineWebhookCredential :one
WITH target AS (
    SELECT o.id AS organization_id, p.id AS project_id, pt.id AS pipeline_trigger_id
    FROM organizations o
    JOIN projects p ON p.organization_id = o.id
    JOIN project_environments pe ON pe.project_id = p.id
    JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
    JOIN pipeline_triggers pt ON pt.project_id = p.id AND pt.project_environment_id = pe.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND pt.slug = sqlc.arg('trigger_slug')
        AND pt.trigger_type = 'webhook'
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
    FOR UPDATE OF pt
), next_version AS (
    SELECT target.*, COALESCE(MAX(pws.key_version), 0) + 1 AS key_version
    FROM target
    LEFT JOIN pipeline_webhook_secret_versions pws ON pws.pipeline_trigger_id = target.pipeline_trigger_id
    GROUP BY target.organization_id, target.project_id, target.pipeline_trigger_id
), inserted AS (
    INSERT INTO credentials (organization_id, slug, kind, credential_type, status, encrypted_payload)
    SELECT organization_id, sqlc.arg('credential_slug'), 'static_secret', 'pipeline_webhook', 'active', sqlc.arg('encrypted_payload')
    FROM next_version
    RETURNING *
), rotated AS (
    UPDATE credentials c
    SET status = 'rotated', encrypted_payload = NULL, rotated_at = sqlc.arg('rotated_at'), updated_at = NOW()
    FROM pipeline_webhook_secret_versions pws, next_version, inserted
    WHERE pws.pipeline_trigger_id = next_version.pipeline_trigger_id
        AND pws.credential_id = c.id
        AND pws.enabled
        AND c.id <> inserted.id
    RETURNING c.id
), disabled AS (
    UPDATE pipeline_webhook_secret_versions pws
    SET enabled = FALSE, disabled_at = sqlc.arg('rotated_at')
    FROM next_version, inserted
    WHERE pws.pipeline_trigger_id = next_version.pipeline_trigger_id
        AND pws.enabled
        AND pws.credential_id <> inserted.id
    RETURNING pws.credential_id
), linked AS (
    INSERT INTO pipeline_webhook_secret_versions (
        organization_id, project_id, pipeline_trigger_id, credential_id, key_version
    )
    SELECT next_version.organization_id, next_version.project_id, next_version.pipeline_trigger_id, inserted.id, next_version.key_version
    FROM next_version, inserted
    RETURNING key_version
)
SELECT inserted.*, linked.key_version
FROM inserted, linked;

-- name: LockPipelineWebhookCredentialOwner :one
SELECT pt.id
FROM organizations o
JOIN projects p ON p.organization_id = o.id
JOIN project_environments pe ON pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_triggers pt ON pt.project_id = p.id AND pt.project_environment_id = pe.id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND pt.slug = sqlc.arg('trigger_slug')
    AND pt.trigger_type = 'webhook'
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
FOR UPDATE OF pt;

-- name: ResolvePipelineWebhookCredential :one
SELECT c.*
FROM credentials c
JOIN pipeline_webhook_secret_versions pws
    ON pws.credential_id = c.id
    AND pws.organization_id = c.organization_id
JOIN pipeline_triggers pt ON pt.id = pws.pipeline_trigger_id
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND pt.slug = sqlc.arg('trigger_slug')
    AND pt.receiver_id = sqlc.arg('receiver_id')
    AND pt.revision = sqlc.arg('trigger_revision')
    AND pt.trigger_type = 'webhook'
    AND pt.enabled
    AND pt.disabled_at IS NULL
    AND pe.deleted_at IS NULL
    AND e.deleted_at IS NULL
    AND pws.key_version = sqlc.arg('key_version')
    AND pws.enabled
    AND pws.disabled_at IS NULL
    AND c.kind = 'static_secret'
    AND c.credential_type = 'pipeline_webhook'
    AND c.status = 'active'
    AND c.revoked_at IS NULL;

-- name: RevokePipelineWebhookCredentials :many
WITH target AS (
    SELECT pws.credential_id
    FROM organizations o
    JOIN projects p ON p.organization_id = o.id
    JOIN project_environments pe ON pe.project_id = p.id
    JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
    JOIN pipeline_triggers pt ON pt.project_id = p.id AND pt.project_environment_id = pe.id
    JOIN pipeline_webhook_secret_versions pws ON pws.pipeline_trigger_id = pt.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND pt.slug = sqlc.arg('trigger_slug')
), disabled AS (
    UPDATE pipeline_webhook_secret_versions pws
    SET enabled = FALSE, disabled_at = COALESCE(pws.disabled_at, sqlc.arg('revoked_at'))
    FROM target
    WHERE pws.credential_id = target.credential_id
    RETURNING pws.credential_id
)
UPDATE credentials c
SET status = 'revoked', encrypted_payload = NULL, revoked_at = COALESCE(c.revoked_at, sqlc.arg('revoked_at')), updated_at = NOW()
FROM disabled
WHERE c.id = disabled.credential_id
    AND c.credential_type = 'pipeline_webhook'
    AND c.status IN ('active', 'rotated', 'revoked')
RETURNING c.*;

-- name: FindStaticCredentialByDataSource :one
SELECT c.*
FROM credentials c
JOIN organizations o ON o.id = c.organization_id
JOIN data_sources ds ON ds.credential_id = c.id
    AND ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg('org_slug')
    AND ds.slug = sqlc.arg('data_source_slug')
    AND c.kind = 'static_secret'
    AND c.status = 'active'
    AND ds.deleted_at IS NULL
LIMIT 1;

-- name: FindStaticCredentialByEnvironmentSecret :one
SELECT c.*
FROM credentials c
JOIN organizations o ON o.id = c.organization_id
JOIN environment_secrets es ON es.credential_id = c.id
JOIN environments e ON e.id = es.environment_id
    AND e.organization_id = o.id
WHERE
    o.slug = sqlc.arg('org_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND es.key = sqlc.arg('environment_secret_key')
    AND c.kind = 'static_secret'
    AND c.credential_type = 'environment_secret'
    AND c.status = 'active'
    AND e.deleted_at IS NULL
LIMIT 1;

-- name: MarkStaticEnvironmentSecretRotated :many
UPDATE credentials c
SET
    status = 'rotated',
    encrypted_payload = NULL,
    rotated_at = sqlc.arg('rotated_at'),
    updated_at = NOW()
FROM organizations o
JOIN environments e ON e.organization_id = o.id
JOIN environment_secrets es ON es.environment_id = e.id
WHERE
    c.organization_id = o.id
    AND c.id = es.credential_id
    AND o.slug = sqlc.arg('org_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND es.key = sqlc.arg('environment_secret_key')
    AND c.slug <> sqlc.arg('replacement_credential_slug')
    AND c.kind = 'static_secret'
    AND c.credential_type = 'environment_secret'
    AND c.status = 'active'
    AND e.deleted_at IS NULL
RETURNING c.*;

-- name: MarkStaticEnvironmentSecretRevoked :one
UPDATE credentials c
SET
    status = 'revoked',
    encrypted_payload = NULL,
    revoked_at = COALESCE(c.revoked_at, sqlc.arg('revoked_at')),
    updated_at = NOW()
FROM organizations o
JOIN environments e ON e.organization_id = o.id
JOIN environment_secrets es ON es.environment_id = e.id
WHERE
    c.organization_id = o.id
    AND c.id = es.credential_id
    AND o.slug = sqlc.arg('org_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND es.key = sqlc.arg('environment_secret_key')
    AND c.kind = 'static_secret'
    AND c.credential_type = 'environment_secret'
    AND c.status IN ('active', 'revoked')
    AND e.deleted_at IS NULL
RETURNING c.*;

-- name: CreateOAuthInstall :one
WITH inserted AS (
INSERT INTO
    credential_oauth_installs (
        organization_id,
        data_source_id,
        slug,
        provider,
        state_hash,
        encrypted_pkce_verifier,
        intent,
        expected_credential_id,
        expected_credential_status,
        expected_source_revision,
        member_id,
        actor_type,
        actor_slug,
        requested_scopes,
        expires_at
    )
SELECT
    o.id,
    ds.id,
    sqlc.arg('install_slug'),
    sqlc.arg('provider'),
    sqlc.arg('state_hash'),
    sqlc.narg('encrypted_pkce_verifier'),
    sqlc.arg('intent'),
    c.id,
    c.status,
    ds.connection_test_revision,
    m.id,
    sqlc.arg('actor_type'),
    sqlc.narg('actor_slug'),
    sqlc.arg('requested_scopes')::text[],
    sqlc.arg('expires_at')
FROM organizations o
JOIN data_sources ds ON ds.organization_id = o.id
JOIN credentials c ON c.id = ds.credential_id
    AND c.organization_id = ds.organization_id
LEFT JOIN users u ON sqlc.arg('member_bound')::boolean AND u.slug = sqlc.narg('actor_slug') AND u.deleted_at IS NULL
LEFT JOIN organization_members m ON m.organization_id = o.id AND m.user_id = u.id
WHERE
    (NOT sqlc.arg('member_bound')::boolean OR (sqlc.arg('actor_type')::text = 'user' AND m.id IS NOT NULL))
    AND o.slug = sqlc.arg('org_slug')
    AND ds.slug = sqlc.arg('data_source_slug')
    AND ds.deleted_at IS NULL
    AND ds.organization_gitlab_connection_id IS NULL
RETURNING *
)
SELECT
    inserted.id,
    inserted.organization_id,
    inserted.data_source_id,
    inserted.slug,
    inserted.provider,
    inserted.state_hash,
    inserted.encrypted_pkce_verifier,
    inserted.intent,
    expected_credential.slug AS expected_credential_slug,
    inserted.expected_credential_status,
    inserted.expected_source_revision,
    inserted.actor_type,
    inserted.actor_slug,
    inserted.requested_scopes,
    inserted.expires_at,
    inserted.consumed_at,
    inserted.created_at,
    inserted.updated_at
FROM inserted
JOIN credentials expected_credential
    ON expected_credential.organization_id = inserted.organization_id
    AND expected_credential.id = inserted.expected_credential_id;

-- name: LockMemberConsentStart :exec
-- Serialize the install insert with the deletion transaction's source snapshot.
SELECT o.id FROM organizations o WHERE o.slug = sqlc.arg('org_slug') FOR SHARE;

-- name: LockMemberInstallOrganization :exec
-- After waiting for departure or deletion, read the binding in a fresh statement.
SELECT o.id FROM organizations o
JOIN credential_oauth_installs i ON i.organization_id = o.id
WHERE i.provider = sqlc.arg('provider') AND i.state_hash = sqlc.arg('state_hash')
FOR SHARE OF o;

-- name: FindOAuthInstallByState :one
SELECT
    i.id,
    i.organization_id,
    i.data_source_id,
    i.slug,
    i.provider,
    i.state_hash,
    i.encrypted_pkce_verifier,
    i.intent,
    expected_credential.slug AS expected_credential_slug,
    i.expected_credential_status,
    i.expected_source_revision,
    i.repository_setup_slug,
    i.repository_setup_project_slug,
    i.actor_type,
    i.actor_slug,
    i.requested_scopes,
    i.expires_at,
    i.consumed_at,
    i.created_at,
    i.updated_at,
    o.slug AS org_slug,
    COALESCE(ds.slug, '')::text AS data_source_slug,
    (i.organization_gitlab_connection_id IS NOT NULL)::boolean AS organization_owned,
    COALESCE(nc.slug, '')::text AS notification_connection_slug,
    CASE
        WHEN i.consumed_at IS NOT NULL THEN 'consumed'
        WHEN i.expires_at < sqlc.arg('now') THEN 'expired'
        ELSE 'valid'
    END AS state_status
FROM credential_oauth_installs i
JOIN organizations o ON o.id = i.organization_id
LEFT JOIN data_sources ds ON ds.id = i.data_source_id
    AND ds.organization_id = o.id
    AND ds.deleted_at IS NULL
LEFT JOIN organization_gitlab_connections connection
    ON connection.organization_id = i.organization_id AND connection.id = i.organization_gitlab_connection_id
LEFT JOIN notification_connections nc ON nc.organization_id = i.organization_id AND nc.id = i.notification_connection_id
JOIN credentials expected_credential
    ON expected_credential.organization_id = i.organization_id
    AND expected_credential.id = i.expected_credential_id
WHERE
    (ds.id IS NOT NULL OR connection.id IS NOT NULL OR nc.id IS NOT NULL)
    AND i.provider = sqlc.arg('provider')
    AND i.state_hash = sqlc.arg('state_hash')
LIMIT 1;

-- name: ConsumeOAuthInstall :one
WITH matched AS (
    SELECT
        i.*,
        o.slug AS org_slug,
        COALESCE(ds.slug, '')::text AS data_source_slug,
        (i.organization_gitlab_connection_id IS NOT NULL)::boolean AS organization_owned,
    COALESCE(nc.slug, '')::text AS notification_connection_slug,
        expected_credential.slug AS expected_credential_slug,
        CASE
            WHEN i.consumed_at IS NOT NULL THEN 'consumed'
            WHEN i.expires_at < sqlc.arg('consumed_at') THEN 'expired'
            ELSE 'valid'
        END AS state_status
    FROM credential_oauth_installs i
    JOIN organizations o ON o.id = i.organization_id
    LEFT JOIN data_sources ds ON ds.id = i.data_source_id
        AND ds.organization_id = o.id
        AND ds.deleted_at IS NULL
    LEFT JOIN organization_gitlab_connections connection
        ON connection.organization_id = i.organization_id AND connection.id = i.organization_gitlab_connection_id
    LEFT JOIN notification_connections nc ON nc.organization_id = i.organization_id AND nc.id = i.notification_connection_id
JOIN credentials expected_credential
        ON expected_credential.organization_id = i.organization_id
        AND expected_credential.id = i.expected_credential_id
    WHERE
        (ds.id IS NOT NULL OR connection.id IS NOT NULL OR nc.id IS NOT NULL)
        AND i.provider = sqlc.arg('provider')
        AND i.state_hash = sqlc.arg('state_hash')
    LIMIT 1
),
updated AS (
    UPDATE credential_oauth_installs i
    SET
        consumed_at = sqlc.arg('consumed_at'),
        updated_at = NOW()
    FROM matched
    WHERE
        i.id = matched.id
        AND matched.state_status = 'valid'
        AND i.consumed_at IS NULL
        AND i.expires_at >= sqlc.arg('consumed_at')
    RETURNING i.*
)
SELECT
    matched.id,
    matched.organization_id,
    matched.data_source_id,
    matched.slug,
    matched.provider,
    matched.state_hash,
    matched.encrypted_pkce_verifier,
    matched.intent,
    matched.expected_credential_slug,
    matched.expected_credential_status,
    matched.expected_source_revision,
    matched.repository_setup_slug,
    matched.repository_setup_project_slug,
    matched.actor_type,
    matched.actor_slug,
    matched.requested_scopes,
    matched.expires_at,
    COALESCE(updated.consumed_at, matched.consumed_at) AS consumed_at,
    matched.created_at,
    COALESCE(updated.updated_at, matched.updated_at) AS updated_at,
    matched.org_slug,
    matched.data_source_slug,
    matched.organization_owned,
    matched.notification_connection_slug,
    (
        CASE
        WHEN matched.state_status = 'valid' AND updated.id IS NULL THEN 'consumed'
        ELSE matched.state_status
        END
    )::text AS state_status
FROM matched
LEFT JOIN updated ON true;

-- name: LockOAuthGrantIntent :one
SELECT
    ds.type AS source_type,
    ds.read_only,
    COALESCE(ds.config ->> 'mode', '')::text AS source_mode,
    c.slug AS credential_slug,
    c.kind,
    c.status,
    ds.connection_test_revision,
    EXISTS (
        SELECT 1
        FROM credential_oauth_grants g
        WHERE g.credential_id = c.id
    ) AS has_grant
FROM data_sources ds
JOIN organizations o ON o.id = ds.organization_id
JOIN credentials c ON c.id = ds.credential_id
    AND c.organization_id = ds.organization_id
WHERE
    o.slug = sqlc.arg('org_slug')
    AND ds.slug = sqlc.arg('data_source_slug')
    AND ds.deleted_at IS NULL
    AND ds.organization_gitlab_connection_id IS NULL
FOR UPDATE OF ds, c;

-- name: CreateOAuthGrant :one
WITH target AS (
    SELECT
        i.member_id,
        ds.id,
        ds.organization_id,
        ds.credential_id AS old_credential_id,
        c.kind AS old_credential_kind,
        c.status AS old_credential_status
    FROM data_sources ds
    JOIN organizations o ON o.id = ds.organization_id
    JOIN credentials c ON c.id = ds.credential_id
        AND c.organization_id = ds.organization_id
    LEFT JOIN credential_oauth_installs i ON i.organization_id = ds.organization_id
        AND i.data_source_id = ds.id AND i.expected_credential_id = c.id
        AND i.provider = sqlc.arg('provider') AND i.state_hash = sqlc.arg('install_state_hash')
        AND i.consumed_at IS NOT NULL
    WHERE
        (sqlc.arg('install_state_hash')::text = '' OR i.member_id IS NOT NULL)
        AND o.slug = sqlc.arg('org_slug')
        AND ds.slug = sqlc.arg('data_source_slug')
        AND ds.deleted_at IS NULL
    AND ds.organization_gitlab_connection_id IS NULL
    FOR UPDATE OF ds
),
pending AS (
    SELECT target.old_credential_id AS id, target.member_id
    FROM target
    WHERE
        sqlc.arg('intent') = 'create_grant'
        AND target.old_credential_kind = 'oauth2_grant'
        AND target.old_credential_status = 'pending'
        AND NOT EXISTS (
            SELECT 1
            FROM credential_oauth_grants grant_record
            WHERE grant_record.credential_id = target.old_credential_id
        )
),
inserted AS (
    INSERT INTO
        credentials (
            member_id,
            organization_id,
            slug,
            kind,
            status
        )
    SELECT
        target.member_id,
        target.organization_id,
        sqlc.arg('credential_slug'),
        'oauth2_grant',
        sqlc.arg('status')
    FROM target
    WHERE sqlc.arg('intent') = 'rotate_grant'
    RETURNING *
),
selected AS (
    SELECT pending.id
    FROM pending
    UNION ALL
    SELECT inserted.id
    FROM inserted
),
activated_pending AS (
    UPDATE credentials c
    SET
        member_id = pending.member_id,
        status = 'active',
        failure_code = NULL,
        failure_message = NULL,
        updated_at = NOW()
    FROM pending
    WHERE c.id = pending.id
    RETURNING c.*
),
active_credential AS (
    SELECT inserted.*
    FROM inserted
    UNION ALL
    SELECT activated_pending.*
    FROM activated_pending
),
attached AS (
    UPDATE data_sources ds
    SET
        credential_id = selected.id,
        connection_test_revision = ds.connection_test_revision + 1,
        updated_at = NOW()
    FROM selected, target
    WHERE
        ds.id = target.id
    RETURNING
        ds.id,
        target.old_credential_id,
        selected.id AS new_credential_id
),
retired AS (
    UPDATE credentials c
    SET
        member_id = NULL,
        status = 'rotated',
        rotated_at = NOW(),
        encrypted_payload = NULL,
        updated_at = NOW()
    FROM attached
    WHERE
        c.id = attached.old_credential_id
        AND c.id <> attached.new_credential_id
        AND NOT EXISTS (
            SELECT 1
            FROM data_sources ds2
            WHERE
                ds2.credential_id = attached.old_credential_id
                AND ds2.id <> attached.id
                AND (c.member_id IS NULL OR ds2.deleted_at IS NULL)
        )
    RETURNING c.id
),
tombstoned_old_grants AS (
    UPDATE credential_oauth_grants g
    SET
        encrypted_token_set = decode('', 'hex'),
        updated_at = NOW()
    FROM retired
    WHERE g.credential_id = retired.id
    RETURNING g.credential_id
),
upserted AS (
    INSERT INTO
        credential_oauth_grants (
            credential_id,
            provider,
            encrypted_token_set,
            access_token_expires_at,
            scopes,
            account,
            last_refreshed_at
        )
    SELECT
        selected.id,
        sqlc.arg('provider'),
        sqlc.arg('encrypted_token_set'),
        sqlc.arg('access_token_expires_at'),
        sqlc.arg('scopes')::text[],
        sqlc.arg('account')::jsonb,
        sqlc.narg('last_refreshed_at')
    FROM selected
    JOIN attached ON true
    ON CONFLICT (credential_id)
    DO UPDATE SET
        provider = EXCLUDED.provider,
        encrypted_token_set = EXCLUDED.encrypted_token_set,
        access_token_expires_at = EXCLUDED.access_token_expires_at,
        scopes = EXCLUDED.scopes,
        account = EXCLUDED.account,
        last_refreshed_at = EXCLUDED.last_refreshed_at,
        updated_at = NOW()
    RETURNING *
)
SELECT
    active_credential.*,
    upserted.id AS grant_id,
    upserted.provider,
    upserted.encrypted_token_set,
    upserted.access_token_expires_at,
    upserted.scopes,
    upserted.account,
    upserted.last_refreshed_at,
    upserted.created_at AS grant_created_at,
    upserted.updated_at AS grant_updated_at
FROM active_credential
JOIN upserted ON true;

-- name: UpsertOAuthGrant :one
WITH credential AS (
    SELECT
        c.id,
        c.organization_id
    FROM credentials c
    JOIN organizations o ON o.id = c.organization_id
    WHERE
        o.slug = sqlc.arg('org_slug')
        AND c.slug = sqlc.arg('expected_credential_slug')
        AND c.kind = 'oauth2_grant' AND c.status = 'active'
        AND (
            (sqlc.arg('owner_kind')::text = 'organization_gitlab' AND EXISTS (
                SELECT 1 FROM organization_gitlab_connections connection
                WHERE connection.organization_id = c.organization_id AND connection.credential_id = c.id
            )) OR (sqlc.arg('owner_kind')::text = 'notification_connection' AND EXISTS (
                SELECT 1 FROM notification_connections connection
                WHERE connection.organization_id = c.organization_id AND connection.credential_id = c.id
                    AND connection.slug = sqlc.arg('notification_connection_slug')
            )) OR (sqlc.arg('owner_kind')::text = 'data_source' AND EXISTS (
                SELECT 1 FROM data_sources ds
                WHERE ds.organization_id = c.organization_id AND ds.credential_id = c.id
                    AND ds.slug = sqlc.arg('data_source_slug') AND ds.deleted_at IS NULL
                    AND ds.organization_gitlab_connection_id IS NULL
            ))
        )
    FOR UPDATE OF c
),
upserted AS (
INSERT INTO
    credential_oauth_grants (
        credential_id,
        provider,
        encrypted_token_set,
        access_token_expires_at,
        scopes,
        account,
        last_refreshed_at
)
SELECT
    credential.id,
    sqlc.arg('provider'),
    sqlc.arg('encrypted_token_set'),
    sqlc.arg('access_token_expires_at'),
    sqlc.arg('scopes')::text[],
    sqlc.arg('account')::jsonb,
    sqlc.narg('last_refreshed_at')
FROM credential
ON CONFLICT (credential_id)
DO UPDATE SET
    provider = EXCLUDED.provider,
    encrypted_token_set = EXCLUDED.encrypted_token_set,
    access_token_expires_at = EXCLUDED.access_token_expires_at,
    scopes = EXCLUDED.scopes,
    account = EXCLUDED.account,
    last_refreshed_at = EXCLUDED.last_refreshed_at,
    updated_at = NOW()
WHERE credential_oauth_grants.updated_at = sqlc.arg('expected_grant_updated_at')
RETURNING *
),
credential_updated AS (
    UPDATE credentials c
    SET updated_at = NOW()
    FROM upserted
    WHERE c.id = upserted.credential_id
    RETURNING c.*
),
revision_bumped AS (
    UPDATE data_sources ds
    SET
        connection_test_revision = ds.connection_test_revision + 1,
        updated_at = NOW()
    FROM credential, upserted
    WHERE ds.credential_id = credential.id AND ds.organization_id = credential.organization_id
    RETURNING ds.id
)
SELECT
    c.*,
    upserted.id AS grant_id,
    upserted.provider,
    upserted.encrypted_token_set,
    upserted.access_token_expires_at,
    upserted.scopes,
    upserted.account,
    upserted.last_refreshed_at,
    upserted.created_at AS grant_created_at,
    upserted.updated_at AS grant_updated_at
FROM upserted
JOIN credential_updated c ON c.id = upserted.credential_id
;

-- name: FindOAuthGrantByDataSource :one
SELECT
    c.*,
    (ds.organization_gitlab_connection_id IS NOT NULL)::boolean AS organization_owned,
    g.id AS grant_id,
    g.provider,
    g.encrypted_token_set,
    g.access_token_expires_at,
    g.scopes,
    g.account,
    g.last_refreshed_at,
    g.created_at AS grant_created_at,
    g.updated_at AS grant_updated_at
FROM credentials c
JOIN credential_oauth_grants g ON g.credential_id = c.id
JOIN organizations o ON o.id = c.organization_id
JOIN data_sources ds ON ds.credential_id = c.id
    AND ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg('org_slug')
    AND ds.slug = sqlc.arg('data_source_slug')
    AND c.kind = 'oauth2_grant'
    AND ds.deleted_at IS NULL
    AND (ds.organization_gitlab_connection_id IS NULL OR EXISTS (SELECT 1 FROM organization_gitlab_connections connection WHERE connection.organization_id = ds.organization_id AND connection.id = ds.organization_gitlab_connection_id AND connection.credential_id = c.id))
LIMIT 1
;

-- name: MarkCredentialRevoked :one
WITH target AS (
    SELECT
        c.id AS credential_id,
        c.organization_id
    FROM credentials c
    JOIN organizations o ON o.id = c.organization_id
    JOIN credential_oauth_grants g ON g.credential_id = c.id
    WHERE
        o.slug = sqlc.arg('org_slug')
        AND c.slug = sqlc.arg('expected_credential_slug')
        AND g.updated_at = sqlc.arg('expected_grant_updated_at')
        AND c.kind = 'oauth2_grant'
        AND (
            (sqlc.arg('owner_kind')::text = 'organization_gitlab' AND EXISTS (
                SELECT 1 FROM organization_gitlab_connections connection
                WHERE connection.organization_id = c.organization_id AND connection.credential_id = c.id
            )) OR (sqlc.arg('owner_kind')::text = 'notification_connection' AND EXISTS (
                SELECT 1 FROM notification_connections connection
                WHERE connection.organization_id = c.organization_id AND connection.credential_id = c.id
                    AND connection.slug = sqlc.arg('notification_connection_slug')
            )) OR (sqlc.arg('owner_kind')::text = 'data_source' AND EXISTS (
                SELECT 1 FROM data_sources ds
                WHERE ds.organization_id = c.organization_id AND ds.credential_id = c.id
                    AND ds.slug = sqlc.arg('data_source_slug') AND ds.deleted_at IS NULL
                    AND ds.organization_gitlab_connection_id IS NULL
            ))
        )
    FOR UPDATE OF c, g
),
tombstoned AS (
    UPDATE credential_oauth_grants g
    SET
        encrypted_token_set = decode('', 'hex'),
        updated_at = NOW()
    FROM target
    WHERE
        g.credential_id = target.credential_id
        AND g.updated_at = sqlc.arg('expected_grant_updated_at')
    RETURNING
        target.credential_id,
        target.organization_id,
        g.updated_at AS grant_updated_at
),
revoked AS (
    UPDATE credentials c
    SET
        member_id = NULL,
        status = 'revoked',
        revoked_at = sqlc.arg('revoked_at'),
        failure_code = sqlc.narg('failure_code'),
        failure_message = sqlc.narg('failure_message'),
        updated_at = NOW()
    FROM tombstoned
    WHERE
        c.id = tombstoned.credential_id
        AND c.organization_id = tombstoned.organization_id
    RETURNING c.*
),
deactivated AS (
    UPDATE data_sources ds
    SET
        schema_import_status = CASE WHEN ds.type IN ('google_workspace', 'bigquery') AND ds.schema_import_status = 'importing' THEN 'not_imported' ELSE ds.schema_import_status END,
        schema_import_attempt_id = CASE WHEN ds.type IN ('google_workspace', 'bigquery') AND ds.schema_import_status = 'importing' THEN NULL ELSE ds.schema_import_attempt_id END,
        schema_import_standing_job_id = CASE WHEN ds.type IN ('google_workspace', 'bigquery') AND ds.schema_import_status = 'importing' THEN NULL ELSE ds.schema_import_standing_job_id END,
        schema_import_started_at = CASE WHEN ds.type IN ('google_workspace', 'bigquery') AND ds.schema_import_status = 'importing' THEN NULL ELSE ds.schema_import_started_at END,
        is_active = false,
        test_error = COALESCE(sqlc.narg('failure_message'), 'Provider grant revoked'),
        last_tested_at = NOW(),
        connection_test_revision = ds.connection_test_revision + 1,
        updated_at = NOW()
    FROM revoked
    WHERE
        ds.credential_id = revoked.id
        AND ds.organization_id = revoked.organization_id
    RETURNING ds.credential_id
)
SELECT revoked.*, tombstoned.grant_updated_at
FROM revoked
JOIN tombstoned ON tombstoned.credential_id = revoked.id
;

-- =====================
-- Schema Metadata
-- =====================

-- name: FindSchemaMetadataByDataSourceSlug :one
SELECT sm.*
FROM
    schema_metadata sm
    JOIN data_sources ds ON sm.data_source_id = ds.id
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.deleted_at IS NULL
    AND (ds.type <> 'bigquery' OR (
        sm.updated_at > statement_timestamp() - interval '24 hours'
        AND EXISTS (SELECT 1 FROM bigquery_schema_authority a
            WHERE a.source_id = ds.id AND a.binding = sm.bigquery_authority)
    ));

-- name: DeleteExpiredSchemaMetadata :exec
-- One sweep per organization. Sources without an expiry policy keep their snapshots.
WITH policy(source_type, max_age) AS (
    VALUES ('bigquery'::text, interval '24 hours')
)
DELETE FROM schema_metadata sm
USING data_sources ds
JOIN organizations o ON o.id = ds.organization_id
JOIN policy p ON p.source_type = ds.type
WHERE sm.data_source_id = ds.id AND o.slug = sqlc.arg('org_slug')
    AND (sm.updated_at IS NULL OR sm.updated_at <= sqlc.arg('as_of')::timestamptz - p.max_age
        OR (ds.type = 'bigquery' AND NOT EXISTS (
            SELECT 1 FROM bigquery_schema_authority a
            WHERE a.source_id = ds.id AND a.binding = sm.bigquery_authority)));

-- name: DeleteSchemaMetadataByDataSourceSlug :exec
DELETE FROM schema_metadata sm
USING data_sources ds, organizations o
WHERE
    sm.data_source_id = ds.id
    AND ds.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.deleted_at IS NULL;

-- name: UpsertSchemaMetadataByDataSourceSlug :one
INSERT INTO
    schema_metadata (slug, data_source_id, schema_data, bigquery_authority)
SELECT sqlc.arg ('ds_slug') || '-' || substring(md5(random()::text), 1, 6),
    ds.id, sqlc.arg ('schema_data')::jsonb, a.binding
FROM data_sources ds
JOIN organizations o ON ds.organization_id = o.id
LEFT JOIN bigquery_schema_authority a ON a.source_id = ds.id
WHERE o.slug = sqlc.arg ('org_slug') AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.deleted_at IS NULL AND (ds.type <> 'bigquery' OR a.binding IS NOT NULL)
ON CONFLICT (data_source_id) DO UPDATE SET
    schema_data = EXCLUDED.schema_data,
    bigquery_authority = EXCLUDED.bigquery_authority,
    updated_at = NOW()
RETURNING *;

-- name: FindDataSourceSchemaImportState :one
SELECT
    ds.slug,
    ds.schema_import_status,
    ds.schema_import_error_code,
    ds.schema_import_error_message,
    ds.schema_import_started_at,
    ds.schema_import_finished_at,
    false::boolean AS started
FROM
    data_sources ds
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.deleted_at IS NULL;

-- name: StartDataSourceSchemaImport :one
WITH target AS (
    SELECT
        ds.id,
        ds.slug,
        ds.schema_import_status,
        ds.schema_import_error_code,
        ds.schema_import_error_message,
        ds.schema_import_attempt_id,
        ds.schema_import_standing_job_id,
        ds.schema_import_started_at,
        ds.schema_import_finished_at
    FROM
        data_sources ds
        JOIN organizations o ON ds.organization_id = o.id
    WHERE
        o.slug = sqlc.arg ('org_slug')
        AND ds.slug = sqlc.arg ('ds_slug')
        AND ds.deleted_at IS NULL
    FOR UPDATE OF ds
),
updated AS (
    UPDATE data_sources ds
    SET
        schema_import_status = 'importing',
        schema_import_error_code = NULL,
        schema_import_error_message = NULL,
        schema_import_attempt_id = sqlc.arg ('attempt_id'),
        schema_import_standing_job_id = NULL,
        schema_import_started_at = sqlc.arg ('started_at')::timestamptz,
        schema_import_finished_at = NULL,
        updated_at = NOW()
    FROM target
    WHERE
        ds.id = target.id
        AND (target.schema_import_status <> 'importing'
            OR (target.schema_import_standing_job_id IS NOT NULL AND NOT EXISTS (
                SELECT 1
                FROM standing_preflight_schema_jobs binding
                JOIN river_job child ON child.id = binding.job_id
                JOIN pipeline_schedule_preflights preflight
                    ON (preflight.pipeline_trigger_id, preflight.trigger_revision, preflight.scheduled_fire_at) =
                        (binding.pipeline_trigger_id, binding.trigger_revision, binding.scheduled_fire_at)
                JOIN pipeline_triggers trigger
                    ON (trigger.id, trigger.revision) = (preflight.pipeline_trigger_id, preflight.trigger_revision)
                JOIN river_job parent ON parent.id = binding.preflight_job_id AND parent.id = preflight.worker_job_id
                WHERE binding.job_id = target.schema_import_standing_job_id AND binding.data_source_id = target.id
                    AND preflight.completed_at IS NULL AND preflight.scheduled_fire_at > clock_timestamp()
                    AND trigger.enabled AND trigger.trigger_type = 'schedule'
                    AND child.args->>'attempt_id' = target.schema_import_attempt_id
                    AND child.kind = 'data_source_schema_import' AND child.queue = 'data_source_schema_import_standing_v1'
                    AND child.state IN ('available', 'running', 'scheduled', 'retryable')
                    AND sha256(convert_to(child.args::text, 'UTF8')) = binding.request_digest
                    AND NOT (child.metadata ? 'cancel_attempted_at')
                    AND parent.kind = 'pipeline_schedule_preflight'
                    AND parent.state IN ('available', 'running', 'scheduled', 'retryable')
                    AND NOT (parent.metadata ? 'cancel_attempted_at')
            )))
    RETURNING
        ds.slug,
        ds.schema_import_status,
        ds.schema_import_error_code,
        ds.schema_import_error_message,
        ds.schema_import_started_at,
        ds.schema_import_finished_at,
        true::boolean AS started
)
SELECT *
FROM updated
UNION ALL
SELECT
    target.slug,
    target.schema_import_status,
    target.schema_import_error_code,
    target.schema_import_error_message,
    target.schema_import_started_at,
    target.schema_import_finished_at,
    false::boolean AS started
FROM target
WHERE NOT EXISTS (SELECT 1 FROM updated);

-- name: FindCurrentDataSourceSchemaImportAttempt :one
SELECT
    ds.slug,
    ds.schema_import_status,
    ds.schema_import_error_code,
    ds.schema_import_error_message,
    ds.schema_import_started_at,
    ds.schema_import_finished_at,
    false::boolean AS started
FROM
    data_sources ds
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.deleted_at IS NULL
    AND ds.schema_import_status = 'importing'
    AND ds.schema_import_attempt_id = sqlc.arg ('attempt_id')
FOR UPDATE OF ds;

-- name: MarkDataSourceSchemaImportReady :one
UPDATE data_sources ds
SET
    schema_import_status = 'ready',
    schema_import_error_code = NULL,
    schema_import_error_message = NULL,
    schema_import_attempt_id = NULL,
    schema_import_finished_at = sqlc.arg ('finished_at')::timestamptz,
    updated_at = NOW()
FROM organizations o
WHERE
    ds.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.deleted_at IS NULL
    AND ds.schema_import_status = 'importing'
    AND ds.schema_import_attempt_id = sqlc.arg ('attempt_id')
RETURNING
    ds.slug,
    ds.schema_import_status,
    ds.schema_import_error_code,
    ds.schema_import_error_message,
    ds.schema_import_started_at,
    ds.schema_import_finished_at,
    false::boolean AS started;

-- name: MarkDataSourceSchemaImportFailed :one
UPDATE data_sources ds
SET
    schema_import_status = 'failed',
    schema_import_error_code = sqlc.arg ('error_code'),
    schema_import_error_message = sqlc.arg ('error_message'),
    schema_import_attempt_id = NULL,
    schema_import_finished_at = sqlc.arg ('finished_at')::timestamptz,
    updated_at = NOW()
FROM organizations o
WHERE
    ds.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.deleted_at IS NULL
    AND ds.schema_import_status = 'importing'
    AND ds.schema_import_attempt_id = sqlc.arg ('attempt_id')
RETURNING
    ds.slug,
    ds.schema_import_status,
    ds.schema_import_error_code,
    ds.schema_import_error_message,
    ds.schema_import_started_at,
    ds.schema_import_finished_at,
    false::boolean AS started;

-- name: ResetDataSourceSchemaImport :one
UPDATE data_sources ds
SET
    schema_import_status = 'not_imported',
    schema_import_error_code = NULL,
    schema_import_error_message = NULL,
    schema_import_attempt_id = NULL,
    schema_import_started_at = NULL,
    schema_import_finished_at = NULL,
    updated_at = NOW()
FROM organizations o
WHERE
    ds.organization_id = o.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('ds_slug')
    AND ds.deleted_at IS NULL
RETURNING
    ds.slug,
    ds.schema_import_status,
    ds.schema_import_error_code,
    ds.schema_import_error_message,
    ds.schema_import_started_at,
    ds.schema_import_finished_at,
    false::boolean AS started;

-- =====================
-- Queries
-- =====================

-- name: CreateQuery :one
INSERT INTO
    queries (
        data_source_id,
        slug,
        name,
        description,
        data,
        expected_input_contract,
        expected_input_contract_ref,
        output_contract,
        output_contract_ref
    )
SELECT
    ds.id,
    sqlc.arg ('slug'),
    sqlc.arg ('name'),
    sqlc.narg ('description'),
    sqlc.arg ('data'),
    sqlc.narg ('expected_input_contract'),
    sqlc.narg ('expected_input_contract_ref'),
    sqlc.narg ('output_contract'),
    sqlc.narg ('output_contract_ref')
FROM
    data_sources ds
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('data_source_slug')
    AND ds.deleted_at IS NULL
RETURNING *;

-- name: FindQueryBySlug :one
SELECT q.*
FROM
    queries q
    JOIN data_sources ds ON q.data_source_id = ds.id
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('data_source_slug')
    AND ds.deleted_at IS NULL
    AND q.slug = sqlc.arg ('query_slug')
    AND q.deleted_at IS NULL;

-- name: QueryExistsOnOtherDataSource :one
SELECT EXISTS (
    SELECT 1
    FROM queries q
    JOIN data_sources ds ON ds.id = q.data_source_id
    JOIN organizations o ON o.id = ds.organization_id
    WHERE o.slug = sqlc.arg('org_slug') AND ds.slug <> sqlc.arg('data_source_slug')
        AND ds.deleted_at IS NULL AND q.slug = sqlc.arg('query_slug') AND q.deleted_at IS NULL
);

-- name: FindSavedOperationSnapshot :one
SELECT ds.type AS data_source_type, q.data, q.expected_input_contract, q.expected_input_contract_ref, q.output_contract, q.output_contract_ref, q.updated_at,
    COALESCE((SELECT jsonb_agg(jsonb_build_object(
        'slug', qp.slug, 'name', qp.name, 'data_type', qp.data_type,
        'required', qp.is_required, 'default', qp.default_value
    ) ORDER BY qp.slug) FROM query_parameters qp WHERE qp.query_id = q.id), '[]'::jsonb)::jsonb AS parameters
FROM queries q
JOIN data_sources ds ON q.data_source_id = ds.id
JOIN organizations o ON ds.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND ds.slug = sqlc.arg('data_source_slug') AND ds.deleted_at IS NULL
    AND q.slug = sqlc.arg('query_slug') AND q.deleted_at IS NULL;

-- name: ListQueriesByDataSource :many
SELECT q.*
FROM
    queries q
    JOIN data_sources ds ON q.data_source_id = ds.id
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('data_source_slug')
    AND ds.deleted_at IS NULL
    AND (
        sqlc.arg ('include_deleted')::boolean
        OR q.deleted_at IS NULL
    )
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('sort_by') = 'created_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (q.created_at, q.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (q.created_at, q.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'updated_at'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (q.updated_at, q.slug) > (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (q.updated_at, q.slug) < (
                            sqlc.narg ('cursor_timestamp')::timestamptz,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
            OR (
                sqlc.arg ('sort_by') = 'name'
                AND (
                    (
                        sqlc.arg ('order_dir') = 'asc'
                        AND (q.name, q.slug) > (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                    OR (
                        sqlc.arg ('order_dir') = 'desc'
                        AND (q.name, q.slug) < (
                            sqlc.narg ('cursor_text')::text,
                            sqlc.narg ('cursor_slug')::text
                        )
                    )
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN q.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'created_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN q.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'asc' THEN q.updated_at
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'updated_at'
        AND sqlc.arg ('order_dir') = 'desc' THEN q.updated_at
    END DESC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'asc' THEN q.name
    END ASC,
    CASE
        WHEN sqlc.arg ('sort_by') = 'name'
        AND sqlc.arg ('order_dir') = 'desc' THEN q.name
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN q.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN q.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: UpdateQuery :one
UPDATE queries q
SET
    name = sqlc.arg ('name'),
    description = sqlc.narg ('description'),
    data = sqlc.arg ('data'),
    expected_input_contract = sqlc.narg ('expected_input_contract'),
    expected_input_contract_ref = sqlc.narg ('expected_input_contract_ref'),
    output_contract = sqlc.narg ('output_contract'),
    output_contract_ref = sqlc.narg ('output_contract_ref'),
    updated_at = NOW()
FROM
    data_sources ds
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('data_source_slug')
    AND q.data_source_id = ds.id
    AND q.slug = sqlc.arg ('query_slug')
    AND ds.deleted_at IS NULL
    AND q.deleted_at IS NULL
RETURNING q.*;

-- name: DeleteQuery :execresult
UPDATE queries q
SET
    deleted_at = NOW(),
    delete_reason = sqlc.narg ('delete_reason'),
    updated_at = NOW()
FROM
    data_sources ds
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    q.data_source_id = ds.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('data_source_slug')
    AND ds.deleted_at IS NULL
    AND q.slug = sqlc.arg ('query_slug')
    AND q.deleted_at IS NULL;

-- name: RestoreQuery :execresult
UPDATE queries q
SET
    deleted_at = NULL,
    delete_reason = NULL,
    updated_at = NOW()
FROM
    data_sources ds
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    q.data_source_id = ds.id
    AND o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('data_source_slug')
    AND ds.deleted_at IS NULL
    AND q.slug = sqlc.arg ('query_slug');

-- name: FindQueryDeletionState :one
SELECT q.deleted_at
FROM
    queries q
    JOIN data_sources ds ON q.data_source_id = ds.id
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('data_source_slug')
    AND ds.deleted_at IS NULL
    AND q.slug = sqlc.arg ('query_slug');

-- name: PurgeQuery :execresult
DELETE FROM queries
WHERE
    data_source_id = (
        SELECT ds.id
        FROM
            data_sources ds
            JOIN organizations o ON ds.organization_id = o.id
        WHERE
            o.slug = sqlc.arg ('org_slug')
            AND ds.slug = sqlc.arg ('data_source_slug')
            AND ds.deleted_at IS NULL
    )
    AND slug = sqlc.arg ('query_slug')
    AND deleted_at IS NOT NULL;

-- =====================
-- Query Parameters
-- =====================

-- name: CreateQueryParameter :one
INSERT INTO
    query_parameters (
        query_id,
        slug,
        name,
        data_type,
        is_required,
        default_value,
        description
    )
SELECT q.id, sqlc.arg ('slug'), sqlc.arg ('name'), sqlc.arg ('data_type'), sqlc.arg ('is_required'), sqlc.narg ('default_value'), sqlc.narg ('description')
FROM
    queries q
    JOIN data_sources ds ON q.data_source_id = ds.id
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('data_source_slug')
    AND ds.deleted_at IS NULL
    AND q.slug = sqlc.arg ('query_slug')
    AND q.deleted_at IS NULL
RETURNING
    id,
    query_id,
    slug,
    name,
    data_type,
    is_required,
    default_value,
    description,
    created_at;

-- name: ListQueryParametersByQuery :many
SELECT qp.*
FROM query_parameters qp
WHERE
    query_id = (
        SELECT q.id
        FROM
            queries q
            JOIN data_sources ds ON q.data_source_id = ds.id
            JOIN organizations o ON ds.organization_id = o.id
        WHERE
            o.slug = sqlc.arg ('org_slug')
            AND ds.slug = sqlc.arg ('data_source_slug')
            AND ds.deleted_at IS NULL
            AND q.slug = sqlc.arg ('query_slug')
            AND q.deleted_at IS NULL
    )
ORDER BY qp.id;

-- name: DeleteQueryParametersByQuery :exec
DELETE FROM query_parameters
WHERE
    query_id = (
        SELECT q.id
        FROM
            queries q
            JOIN data_sources ds ON q.data_source_id = ds.id
            JOIN organizations o ON ds.organization_id = o.id
        WHERE
            o.slug = sqlc.arg ('org_slug')
            AND ds.slug = sqlc.arg ('data_source_slug')
            AND ds.deleted_at IS NULL
            AND q.slug = sqlc.arg ('query_slug')
            AND q.deleted_at IS NULL
    );

-- =====================
-- Query Executions
-- =====================

-- name: CreateQueryExecution :one
INSERT INTO
    query_executions (
        query_id,
        slug,
        status,
        result
    )
SELECT q.id, sqlc.arg ('slug'), sqlc.arg ('status'), sqlc.arg ('result')
FROM
    queries q
    JOIN data_sources ds ON q.data_source_id = ds.id
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('data_source_slug')
    AND ds.deleted_at IS NULL
    AND q.slug = sqlc.arg ('query_slug')
    AND q.deleted_at IS NULL
RETURNING
    id,
    query_id,
    slug,
    status,
    result,
    executed_at;

-- name: ListQueryExecutionsByQuery :many
SELECT qe.*
FROM
    query_executions qe
    JOIN queries q ON qe.query_id = q.id
    JOIN data_sources ds ON q.data_source_id = ds.id
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('data_source_slug')
    AND ds.deleted_at IS NULL
    AND q.slug = sqlc.arg ('query_slug')
    AND q.deleted_at IS NULL
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('order_dir') = 'asc'
                AND (qe.executed_at, qe.slug) > (
                    sqlc.narg ('cursor_timestamp')::timestamptz,
                    sqlc.narg ('cursor_slug')::text
                )
            )
            OR (
                sqlc.arg ('order_dir') = 'desc'
                AND (qe.executed_at, qe.slug) < (
                    sqlc.narg ('cursor_timestamp')::timestamptz,
                    sqlc.narg ('cursor_slug')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN qe.executed_at
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN qe.executed_at
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN qe.slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN qe.slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: FindQueryExecutionBySlug :one
SELECT qe.*
FROM
    query_executions qe
    JOIN queries q ON qe.query_id = q.id
    JOIN data_sources ds ON q.data_source_id = ds.id
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.slug = sqlc.arg ('data_source_slug')
    AND ds.deleted_at IS NULL
    AND q.slug = sqlc.arg ('query_slug')
    AND q.deleted_at IS NULL
    AND qe.slug = sqlc.arg ('execution_slug');

-- name: FindLatestSuccessfulQueryExecutionByOrganization :one
SELECT
    qe.slug AS execution_slug,
    ds.slug AS data_source_slug,
    q.slug AS query_slug,
    qe.executed_at
FROM
    query_executions qe
    JOIN queries q ON qe.query_id = q.id
    JOIN data_sources ds ON q.data_source_id = ds.id
    JOIN organizations o ON ds.organization_id = o.id
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND ds.deleted_at IS NULL
    AND q.deleted_at IS NULL
    AND qe.status = 'success'
ORDER BY qe.executed_at DESC, qe.slug DESC
LIMIT 1;

-- name: DeleteExpiredOrganizationQueryExecutions :execrows
DELETE FROM query_executions qe
USING queries q, data_sources ds, organizations o
WHERE qe.query_id = q.id
    AND q.data_source_id = ds.id
    AND ds.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND qe.executed_at < sqlc.arg('cutoff');

-- =====================
-- Events
-- =====================

-- name: CreateEvent :one
WITH org_row AS (
    SELECT id
    FROM organizations
    WHERE slug = sqlc.arg('org_slug')
)
INSERT INTO events (
    organization_id,
    slug,
    event_class,
    actor_type,
    actor_slug,
    entity_type,
    entity_slug,
    action,
    occurred_at,
    request_id,
    schema_version,
    metadata
)
SELECT
    (SELECT id FROM org_row),
    sqlc.arg('slug'),
    sqlc.arg('event_class'),
    sqlc.arg('actor_type'),
    sqlc.narg('actor_slug'),
    sqlc.arg('entity_type'),
    sqlc.narg('entity_slug'),
    sqlc.arg('action'),
    sqlc.arg('occurred_at'),
    sqlc.narg('request_id'),
    sqlc.arg('schema_version'),
    sqlc.arg('metadata')
WHERE EXISTS (SELECT 1 FROM org_row)
RETURNING *;

-- name: FindEventBySlug :one
SELECT e.*
FROM events e
JOIN organizations o ON e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND e.slug = sqlc.arg('slug');

-- name: ListEventsByOrganization :many
SELECT e.*
FROM events e
JOIN organizations o ON e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND (
        sqlc.narg('event_class')::text IS NULL
        OR e.event_class = sqlc.narg('event_class')::text
    )
    AND (
        sqlc.narg('request_id')::text IS NULL
        OR e.request_id = sqlc.narg('request_id')::text
    )
    AND (
        sqlc.narg('occurred_from')::timestamptz IS NULL
        OR e.occurred_at >= sqlc.narg('occurred_from')::timestamptz
    )
    AND (
        sqlc.narg('occurred_before')::timestamptz IS NULL
        OR e.occurred_at < sqlc.narg('occurred_before')::timestamptz
    )
    AND (
        sqlc.narg('actor_type')::text IS NULL
        OR e.actor_type = sqlc.narg('actor_type')::text
    )
    AND (
        sqlc.narg('actor_slug')::text IS NULL
        OR e.actor_slug = sqlc.narg('actor_slug')::text
    )
    AND (
        sqlc.narg('entity_type')::text IS NULL
        OR e.entity_type = sqlc.narg('entity_type')::text
    )
    AND (
        sqlc.narg('entity_slug')::text IS NULL
        OR e.entity_slug = sqlc.narg('entity_slug')::text
    )
    AND (
        sqlc.narg('action')::text IS NULL
        OR e.action = sqlc.narg('action')::text
    )
    AND (
        sqlc.narg('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg('order_dir') = 'asc'
                AND (e.occurred_at, e.slug) > (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
            OR (
                sqlc.arg('order_dir') = 'desc'
                AND (e.occurred_at, e.slug) < (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN e.occurred_at
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN e.occurred_at
    END DESC,
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN e.slug
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN e.slug
    END DESC
LIMIT sqlc.arg('limit_count');

-- name: ListEventSourceRefsByOrganization :many
WITH source_ref_candidates AS (
    SELECT
        COALESCE(
            NULLIF(e.metadata ->> 'source_ref', ''),
            CASE e.entity_type
                WHEN 'data_source_binding' THEN NULLIF(e.metadata ->> 'data_source_ref_slug', '')
                WHEN 'pipeline_deployment' THEN NULLIF(e.metadata ->> 'pipeline_slug', '')
                WHEN 'pipeline_run' THEN NULLIF(e.metadata ->> 'pipeline_slug', '')
                WHEN 'pipeline_trigger' THEN NULLIF(e.metadata ->> 'trigger_slug', '')
                WHEN 'pipeline_version' THEN NULLIF(e.metadata ->> 'pipeline_slug', '')
                WHEN 'query_execution' THEN NULLIF(e.metadata ->> 'query_slug', '')
                ELSE NULL
            END,
            NULLIF(e.metadata ->> (e.entity_type || '_slug'), ''),
            e.entity_slug
        ) AS source_ref,
        COALESCE(
            NULLIF(e.metadata ->> 'source_label', ''),
            NULLIF(e.metadata ->> 'pipeline_slug', ''),
            NULLIF(e.metadata ->> 'project_slug', ''),
            e.entity_slug
        ) AS source_label,
        e.occurred_at
    FROM events e
    JOIN organizations o ON e.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND (
            sqlc.narg('source_kind')::text IS NULL
            OR e.entity_type = sqlc.narg('source_kind')::text
        )
        AND (
            sqlc.narg('source_action')::text IS NULL
            OR e.action = sqlc.narg('source_action')::text
        )
        AND (
            sqlc.narg('project_slug')::text IS NULL
            OR e.metadata ->> 'project_slug' = sqlc.narg('project_slug')::text
            OR (
                e.entity_type = 'project'
                AND e.entity_slug = sqlc.narg('project_slug')::text
            )
        )
        AND (
            sqlc.narg('environment_slug')::text IS NULL
            OR e.metadata ->> 'environment_slug' = sqlc.narg('environment_slug')::text
            OR (
                e.entity_type = 'environment'
                AND e.entity_slug = sqlc.narg('environment_slug')::text
            )
        )
),
source_refs AS (
    SELECT DISTINCT ON (source_ref)
        source_ref,
        source_label
	FROM source_ref_candidates
	WHERE source_ref IS NOT NULL
	    AND char_length(source_ref) BETWEEN 1 AND 100
	    AND source_ref ~ '^[a-z0-9]+(-[a-z0-9]+)*$'
	ORDER BY source_ref, occurred_at DESC, source_label
)
SELECT source_ref::text, source_label::text
FROM source_refs
ORDER BY LOWER(source_label), source_ref
LIMIT sqlc.arg('limit_count');

-- name: DeleteEventsOccurredBefore :execrows
DELETE FROM events
WHERE occurred_at < sqlc.arg('cutoff')
    AND NOT (event_class = 'security_audit' AND action = 'delete' AND metadata ? 'proof_receipt_key');

-- name: DeleteExpiredOrganizationEvents :execrows
DELETE FROM events e
USING organizations o
WHERE e.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND e.occurred_at < sqlc.arg('cutoff')
    AND NOT (e.event_class = 'security_audit' AND e.action = 'delete' AND e.metadata ? 'proof_receipt_key');

-- =====================
-- Notifications
-- =====================

-- name: CreateAlertDestination :one
INSERT INTO alert_destinations (
    organization_id,
    slug,
    name,
    type,
    non_secret_config,
    enabled
)
SELECT
    o.id,
    sqlc.arg('slug'),
    sqlc.arg('name'),
    sqlc.arg('type'),
    sqlc.arg('non_secret_config'),
    sqlc.arg('enabled')
FROM organizations o
WHERE o.slug = sqlc.arg('org_slug')
    AND (sqlc.arg('type')::text <> 'slack' OR EXISTS (
        SELECT 1 FROM notification_connections nc
        JOIN credentials c ON c.id=nc.credential_id AND c.organization_id=nc.organization_id
        WHERE nc.organization_id=o.id AND nc.provider='slack'
            AND nc.slug=sqlc.arg('non_secret_config')::jsonb->>'connection_slug'
            AND c.status='active'
    ))
RETURNING alert_destinations.*;

-- name: ListAlertDestinationsByOrganization :many
SELECT ad.*
FROM alert_destinations ad
JOIN organizations o ON o.id = ad.organization_id
WHERE o.slug = sqlc.arg('org_slug')
    AND (
        sqlc.narg('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg('order_dir') = 'asc'
                AND (ad.created_at, ad.slug) > (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
            OR (
                sqlc.arg('order_dir') = 'desc'
                AND (ad.created_at, ad.slug) < (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN ad.created_at
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN ad.created_at
    END DESC,
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN ad.slug
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN ad.slug
    END DESC
LIMIT sqlc.arg('limit_count');

-- name: FindAlertDestinationBySlug :one
SELECT ad.*
FROM alert_destinations ad
JOIN organizations o ON o.id = ad.organization_id
WHERE o.slug = sqlc.arg('org_slug')
    AND ad.slug = sqlc.arg('destination_slug');

-- name: UpdateAlertDestination :one
WITH org_row AS (
    SELECT id
    FROM organizations
    WHERE slug = sqlc.arg('org_slug')
),
updated AS (
    UPDATE alert_destinations ad
    SET
        name = sqlc.arg('name'),
        type = sqlc.arg('type'),
        non_secret_config = sqlc.arg('non_secret_config'),
        enabled = sqlc.arg('enabled'),
        updated_at = NOW()
    FROM org_row
    WHERE ad.organization_id = org_row.id
        AND ad.slug = sqlc.arg('destination_slug')
        AND (sqlc.arg('type')::text <> 'slack' OR EXISTS (
            SELECT 1 FROM notification_connections nc
            JOIN credentials c ON c.id=nc.credential_id AND c.organization_id=nc.organization_id
            WHERE nc.organization_id=org_row.id AND nc.provider='slack'
                AND nc.slug=sqlc.arg('non_secret_config')::jsonb->>'connection_slug'
                AND (NOT sqlc.arg('enabled')::boolean OR c.status='active')
        ))
    RETURNING ad.*
)
SELECT updated.*
FROM updated;

-- name: DeleteAlertDestination :one
DELETE FROM alert_destinations ad
USING organizations o
WHERE ad.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND ad.slug = sqlc.arg('destination_slug')
RETURNING ad.slug;

-- name: CreateAlertPolicy :one
WITH org_row AS (
    SELECT id
    FROM organizations
    WHERE slug = sqlc.arg('org_slug')
),
project_row AS (
    SELECT p.id, p.slug
    FROM projects p
    JOIN org_row o ON o.id = p.organization_id
    WHERE p.slug = sqlc.narg('project_slug')
),
environment_row AS (
    SELECT e.id, e.slug
    FROM environments e
    JOIN org_row o ON o.id = e.organization_id
    WHERE e.slug = sqlc.narg('environment_slug')
        AND e.deleted_at IS NULL
),
project_environment_row AS (
    SELECT pe.project_id, pe.environment_id
    FROM project_environments pe
    JOIN project_row p ON p.id = pe.project_id
    JOIN environment_row e ON e.id = pe.environment_id
    WHERE pe.deleted_at IS NULL
)
INSERT INTO alert_policies (
    organization_id,
    slug,
    name,
    scope,
    project_id,
    environment_id,
    notification_type,
    severity,
    lifecycle_state,
    source_kind,
    source_action,
    source_ref,
    enabled
)
SELECT
    (SELECT id FROM org_row),
    sqlc.arg('slug'),
    sqlc.arg('name'),
    sqlc.arg('scope'),
    (SELECT id FROM project_row),
    (SELECT id FROM environment_row),
    sqlc.narg('notification_type'),
    sqlc.narg('severity'),
    sqlc.narg('lifecycle_state'),
    sqlc.narg('source_kind'),
    sqlc.narg('source_action'),
    sqlc.narg('source_ref'),
    sqlc.arg('enabled')
WHERE EXISTS (SELECT 1 FROM org_row)
    AND (
        sqlc.narg('project_slug')::text IS NULL
        OR EXISTS (SELECT 1 FROM project_row)
    )
    AND (
        sqlc.narg('environment_slug')::text IS NULL
        OR EXISTS (SELECT 1 FROM environment_row)
    )
    AND (
        sqlc.narg('environment_slug')::text IS NULL
        OR EXISTS (SELECT 1 FROM project_environment_row)
    )
RETURNING
    alert_policies.*,
    COALESCE((SELECT slug FROM project_row), '')::text AS project_slug,
    COALESCE((SELECT slug FROM environment_row), '')::text AS environment_slug;

-- name: ListAlertPoliciesByOrganization :many
SELECT
    ap.*,
    COALESCE(p.slug, '')::text AS project_slug,
    COALESCE(e.slug, '')::text AS environment_slug,
    COALESCE(
        (
            SELECT ARRAY_AGG(ad.slug ORDER BY ad.slug)
            FROM alert_policy_destinations apd
            JOIN alert_destinations ad ON ad.id = apd.destination_id
            WHERE apd.alert_policy_id = ap.id
        ),
        ARRAY[]::text[]
    )::text[] AS destination_slugs
FROM alert_policies ap
JOIN organizations o ON o.id = ap.organization_id
LEFT JOIN projects p ON p.id = ap.project_id
LEFT JOIN environments e ON e.id = ap.environment_id
WHERE o.slug = sqlc.arg('org_slug')
    AND (
        sqlc.narg('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg('order_dir') = 'asc'
                AND (ap.created_at, ap.slug) > (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
            OR (
                sqlc.arg('order_dir') = 'desc'
                AND (ap.created_at, ap.slug) < (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN ap.created_at
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN ap.created_at
    END DESC,
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN ap.slug
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN ap.slug
    END DESC
LIMIT sqlc.arg('limit_count');

-- name: FindAlertPolicyBySlug :one
SELECT
    ap.*,
    COALESCE(p.slug, '')::text AS project_slug,
    COALESCE(e.slug, '')::text AS environment_slug,
    COALESCE(
        (
            SELECT ARRAY_AGG(ad.slug ORDER BY ad.slug)
            FROM alert_policy_destinations apd
            JOIN alert_destinations ad ON ad.id = apd.destination_id
            WHERE apd.alert_policy_id = ap.id
        ),
        ARRAY[]::text[]
    )::text[] AS destination_slugs
FROM alert_policies ap
JOIN organizations o ON o.id = ap.organization_id
LEFT JOIN projects p ON p.id = ap.project_id
LEFT JOIN environments e ON e.id = ap.environment_id
WHERE o.slug = sqlc.arg('org_slug')
    AND ap.slug = sqlc.arg('policy_slug');

-- name: UpdateAlertPolicy :one
WITH org_row AS (
    SELECT id
    FROM organizations
    WHERE slug = sqlc.arg('org_slug')
),
project_row AS (
    SELECT p.id, p.slug
    FROM projects p
    JOIN org_row o ON o.id = p.organization_id
    WHERE p.slug = sqlc.narg('project_slug')
),
environment_row AS (
    SELECT e.id, e.slug
    FROM environments e
    JOIN org_row o ON o.id = e.organization_id
    WHERE e.slug = sqlc.narg('environment_slug')
        AND e.deleted_at IS NULL
),
project_environment_row AS (
    SELECT pe.project_id, pe.environment_id
    FROM project_environments pe
    JOIN project_row p ON p.id = pe.project_id
    JOIN environment_row e ON e.id = pe.environment_id
    WHERE pe.deleted_at IS NULL
),
updated AS (
    UPDATE alert_policies ap
    SET
        name = sqlc.arg('name'),
        scope = sqlc.arg('scope'),
        project_id = (SELECT id FROM project_row),
        environment_id = (SELECT id FROM environment_row),
        notification_type = sqlc.narg('notification_type'),
        severity = sqlc.narg('severity'),
        lifecycle_state = sqlc.narg('lifecycle_state'),
        source_kind = sqlc.narg('source_kind'),
        source_action = sqlc.narg('source_action'),
        source_ref = sqlc.narg('source_ref'),
        enabled = sqlc.arg('enabled'),
        updated_at = NOW()
    FROM org_row
    WHERE ap.organization_id = org_row.id
        AND ap.slug = sqlc.arg('policy_slug')
        AND (
            sqlc.narg('project_slug')::text IS NULL
            OR EXISTS (SELECT 1 FROM project_row)
        )
        AND (
            sqlc.narg('environment_slug')::text IS NULL
            OR EXISTS (SELECT 1 FROM environment_row)
        )
        AND (
            sqlc.narg('environment_slug')::text IS NULL
            OR EXISTS (SELECT 1 FROM project_environment_row)
        )
    RETURNING ap.*
)
SELECT
    updated.*,
    COALESCE((SELECT slug FROM project_row), '')::text AS project_slug,
    COALESCE((SELECT slug FROM environment_row), '')::text AS environment_slug,
    COALESCE(
        (
            SELECT ARRAY_AGG(ad.slug ORDER BY ad.slug)
            FROM alert_policy_destinations apd
            JOIN alert_destinations ad ON ad.id = apd.destination_id
            WHERE apd.alert_policy_id = updated.id
        ),
        ARRAY[]::text[]
    )::text[] AS destination_slugs
FROM updated;

-- name: ClearAlertPolicyDestinations :execrows
DELETE FROM alert_policy_destinations apd
USING alert_policies ap, organizations o
WHERE apd.alert_policy_id = ap.id
    AND ap.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND ap.slug = sqlc.arg('policy_slug');

-- name: DeleteAlertPolicy :one
DELETE FROM alert_policies ap
USING organizations o
WHERE ap.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND ap.slug = sqlc.arg('policy_slug')
RETURNING ap.slug;

-- name: BindAlertPolicyDestination :one
WITH target_policy AS (
    SELECT np.organization_id, np.id
    FROM alert_policies np
    JOIN organizations o ON o.id = np.organization_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND np.slug = sqlc.arg('alert_policy_slug')
),
target_destination AS (
    SELECT nd.id
    FROM alert_destinations nd
    JOIN organizations o ON o.id = nd.organization_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND nd.slug = sqlc.arg('destination_slug')
),
inserted AS (
    INSERT INTO alert_policy_destinations (
        organization_id,
        alert_policy_id,
        destination_id
    )
    SELECT
        target_policy.organization_id,
        target_policy.id,
        target_destination.id
    FROM target_policy
    CROSS JOIN target_destination
    ON CONFLICT (alert_policy_id, destination_id) DO NOTHING
    RETURNING id
)
SELECT
    EXISTS (SELECT 1 FROM target_policy) AS policy_exists,
    EXISTS (SELECT 1 FROM target_destination) AS destination_exists,
    EXISTS (SELECT 1 FROM inserted) AS inserted;

-- name: UpsertNotificationRecord :one
WITH org_row AS (
    SELECT id
    FROM organizations
    WHERE slug = sqlc.arg('org_slug')
),
project_row AS (
    SELECT p.id, p.slug
    FROM projects p
    JOIN org_row o ON o.id = p.organization_id
    WHERE p.slug = sqlc.narg('project_slug')
),
environment_row AS (
    SELECT e.id, e.slug
    FROM environments e
    JOIN org_row o ON o.id = e.organization_id
    WHERE e.slug = sqlc.narg('environment_slug')
        AND e.deleted_at IS NULL
),
project_environment_row AS (
    SELECT pe.project_id, pe.environment_id
    FROM project_environments pe
    JOIN project_row p ON p.id = pe.project_id
    JOIN environment_row e ON e.id = pe.environment_id
    WHERE pe.deleted_at IS NULL
),
upserted AS (
    INSERT INTO notification_records (
        organization_id,
        slug,
        project_id,
        environment_id,
        notification_type,
        severity,
        lifecycle_state,
        dedupe_fingerprint,
        source_event_slug,
        source_entity_type,
        source_action,
        source_refs,
        safe_metadata,
        first_seen_at,
        last_seen_at,
        occurrence_count,
        last_occurrence_at,
        dispatch_summary,
        resolved_at
    )
    SELECT
        (SELECT id FROM org_row),
        sqlc.arg('slug'),
        (SELECT id FROM project_row),
        (SELECT id FROM environment_row),
        sqlc.arg('notification_type'),
        sqlc.arg('severity'),
        sqlc.arg('lifecycle_state'),
        sqlc.arg('dedupe_fingerprint'),
        sqlc.narg('source_event_slug'),
        sqlc.arg('source_entity_type'),
        sqlc.arg('source_action'),
        sqlc.arg('source_refs'),
        sqlc.arg('safe_metadata'),
        sqlc.arg('observed_at'),
        sqlc.arg('observed_at'),
        1,
        sqlc.arg('observed_at'),
        '{}'::jsonb,
        CASE WHEN sqlc.arg('lifecycle_state') = 'resolved' THEN sqlc.arg('observed_at')::timestamptz END
    WHERE EXISTS (SELECT 1 FROM org_row)
        AND (
            sqlc.narg('project_slug')::text IS NULL
            OR EXISTS (SELECT 1 FROM project_row)
        )
        AND (
            sqlc.narg('environment_slug')::text IS NULL
            OR EXISTS (SELECT 1 FROM environment_row)
        )
        AND (
            sqlc.narg('environment_slug')::text IS NULL
            OR EXISTS (SELECT 1 FROM project_environment_row)
        )
    ON CONFLICT (organization_id, dedupe_fingerprint)
    WHERE lifecycle_state <> 'resolved'
    DO UPDATE SET
        project_id = COALESCE(notification_records.project_id, EXCLUDED.project_id),
        environment_id = COALESCE(notification_records.environment_id, EXCLUDED.environment_id),
        severity = EXCLUDED.severity,
        source_event_slug = COALESCE(notification_records.source_event_slug, EXCLUDED.source_event_slug),
        source_entity_type = EXCLUDED.source_entity_type,
        source_action = EXCLUDED.source_action,
        source_refs = EXCLUDED.source_refs,
        safe_metadata = EXCLUDED.safe_metadata,
        last_seen_at = EXCLUDED.last_seen_at,
        occurrence_count = notification_records.occurrence_count + 1,
        last_occurrence_at = EXCLUDED.last_occurrence_at,
        updated_at = CURRENT_TIMESTAMP
    RETURNING *
)
SELECT
    upserted.*,
    COALESCE((SELECT p.slug FROM projects p WHERE p.id = upserted.project_id), '')::text AS project_slug,
    COALESCE((SELECT e.slug FROM environments e WHERE e.id = upserted.environment_id), '')::text AS environment_slug
FROM upserted
;

-- name: ListNotificationRecordsByOrganization :many
SELECT
    nr.*,
    COALESCE((SELECT p.slug FROM projects p WHERE p.id = nr.project_id), '')::text AS project_slug,
    COALESCE((SELECT e.slug FROM environments e WHERE e.id = nr.environment_id), '')::text AS environment_slug
FROM notification_records nr
JOIN organizations o ON o.id = nr.organization_id
WHERE o.slug = sqlc.arg('org_slug')
    AND (
        sqlc.narg('lifecycle_state')::text IS NULL
        OR nr.lifecycle_state = sqlc.narg('lifecycle_state')::text
    )
    AND (
        sqlc.narg('lifecycle_state')::text IS NOT NULL
        OR sqlc.arg('include_resolved')::boolean
        OR nr.lifecycle_state <> 'resolved'
    )
    AND (
        sqlc.narg('notification_type')::text IS NULL
        OR nr.notification_type = sqlc.narg('notification_type')::text
    )
    AND (
        sqlc.narg('severity')::text IS NULL
        OR nr.severity = sqlc.narg('severity')::text
    )
    AND (
        sqlc.narg('source_kind')::text IS NULL
        OR nr.source_entity_type = sqlc.narg('source_kind')::text
    )
    AND (
        sqlc.narg('source_action')::text IS NULL
        OR nr.source_action = sqlc.narg('source_action')::text
    )
    AND (
        sqlc.narg('source_ref')::text IS NULL
        OR nr.source_refs ->> 'source_ref' = sqlc.narg('source_ref')::text
        OR (
            nr.source_entity_type = 'pipeline_run'
            AND (
                sqlc.narg('source_kind')::text IS NULL
                OR sqlc.narg('source_kind')::text = 'pipeline_run'
            )
            AND nr.source_refs ->> 'pipeline_slug' = sqlc.narg('source_ref')::text
        )
    )
    AND (
        sqlc.narg('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg('order_dir') = 'asc'
                AND (nr.last_seen_at, nr.slug) > (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
            OR (
                sqlc.arg('order_dir') = 'desc'
                AND (nr.last_seen_at, nr.slug) < (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN nr.last_seen_at
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN nr.last_seen_at
    END DESC,
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN nr.slug
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN nr.slug
    END DESC
LIMIT sqlc.arg('limit_count');

-- name: FindNotificationRecordBySlug :one
SELECT
    nr.*,
    COALESCE((SELECT p.slug FROM projects p WHERE p.id = nr.project_id), '')::text AS project_slug,
    COALESCE((SELECT e.slug FROM environments e WHERE e.id = nr.environment_id), '')::text AS environment_slug
FROM notification_records nr
JOIN organizations o ON o.id = nr.organization_id
WHERE o.slug = sqlc.arg('org_slug')
    AND nr.slug = sqlc.arg('record_slug');

-- name: AcknowledgeNotificationRecord :one
WITH target_record AS (
    SELECT nr.id
    FROM notification_records nr
    JOIN organizations o ON o.id = nr.organization_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND nr.slug = sqlc.arg('record_slug')
),
updated AS (
    UPDATE notification_records nr
    SET lifecycle_state = CASE
            WHEN nr.lifecycle_state = 'open' THEN 'acknowledged'
            ELSE nr.lifecycle_state
        END,
        acknowledged_at = CASE
            WHEN nr.lifecycle_state <> 'resolved' AND nr.acknowledged_at IS NULL THEN sqlc.arg('acknowledged_at')
            ELSE nr.acknowledged_at
        END,
        updated_at = CASE
            WHEN nr.lifecycle_state <> 'resolved'
                AND (nr.lifecycle_state = 'open' OR nr.acknowledged_at IS NULL) THEN CURRENT_TIMESTAMP
            ELSE nr.updated_at
        END
    FROM target_record
    WHERE nr.id = target_record.id
    RETURNING nr.*
)
SELECT
    updated.*,
    COALESCE((SELECT p.slug FROM projects p WHERE p.id = updated.project_id), '')::text AS project_slug,
    COALESCE((SELECT e.slug FROM environments e WHERE e.id = updated.environment_id), '')::text AS environment_slug
FROM updated;

-- name: ResolveNotificationRecord :one
WITH target_record AS (
    SELECT nr.id
    FROM notification_records nr
    JOIN organizations o ON o.id = nr.organization_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND nr.slug = sqlc.arg('record_slug')
),
updated AS (
    UPDATE notification_records nr
    SET lifecycle_state = 'resolved',
        resolved_at = CASE
            WHEN nr.lifecycle_state <> 'resolved' THEN COALESCE(nr.resolved_at, sqlc.arg('resolved_at'))
            ELSE nr.resolved_at
        END,
        updated_at = CASE
            WHEN nr.lifecycle_state <> 'resolved' OR nr.resolved_at IS NULL THEN CURRENT_TIMESTAMP
            ELSE nr.updated_at
        END
    FROM target_record
    WHERE nr.id = target_record.id
    RETURNING nr.*
)
SELECT
    updated.*,
    COALESCE((SELECT p.slug FROM projects p WHERE p.id = updated.project_id), '')::text AS project_slug,
    COALESCE((SELECT e.slug FROM environments e WHERE e.id = updated.environment_id), '')::text AS environment_slug
FROM updated;

-- name: ListNotificationDeliveryTargetsForRecord :many
WITH matching_targets AS (
    SELECT
        o.slug AS org_slug,
        o.name AS organization_name,
        nr.slug AS record_slug,
        ap.slug AS alert_policy_slug,
        ad.slug AS destination_slug,
        ad.name AS destination_name,
        ad.type AS destination_type,
        ad.non_secret_config,
        nr.notification_type,
        nr.severity,
        nr.source_entity_type,
        nr.source_action,
        nr.source_refs,
        nr.safe_metadata,
        nr.occurrence_count,
        CASE ap.scope
            WHEN 'project_environment' THEN 3
            WHEN 'project' THEN 2
            WHEN 'organization' THEN 1
            ELSE 0
        END AS alert_scope_specificity
    FROM notification_records nr
    JOIN organizations o ON o.id = nr.organization_id
    JOIN alert_policies ap ON ap.organization_id = nr.organization_id
    JOIN alert_policy_destinations apd ON apd.alert_policy_id = ap.id
        AND apd.organization_id = nr.organization_id
    JOIN alert_destinations ad ON ad.id = apd.destination_id
        AND ad.organization_id = nr.organization_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND nr.slug = sqlc.arg('record_slug')
        AND ap.enabled
        AND ad.enabled
        AND ad.type IN ('email', 'slack')
        AND (nr.notification_type NOT IN ('pipeline.run_succeeded', 'pipeline.scheduled_preflight_failed')
            OR ap.notification_type = nr.notification_type)
        AND (
            ap.notification_type IS NULL
            OR ap.notification_type = nr.notification_type
        )
        AND (
            ap.severity IS NULL
            OR ap.severity = nr.severity
        )
        AND (
            ap.lifecycle_state IS NULL
            OR ap.lifecycle_state = nr.lifecycle_state
        )
        AND (
            ap.source_kind IS NULL
            OR ap.source_kind = nr.source_entity_type
        )
        AND (
            ap.source_action IS NULL
            OR ap.source_action = nr.source_action
        )
        AND (
            ap.source_ref IS NULL
            OR nr.source_refs ->> 'source_ref' = ap.source_ref
            OR (
                ap.source_kind = 'pipeline_run'
                AND nr.source_refs ->> 'pipeline_slug' = ap.source_ref
            )
        )
        AND (
            (
                ap.scope = 'project_environment'
                AND nr.project_id IS NOT NULL
                AND nr.environment_id IS NOT NULL
                AND ap.project_id = nr.project_id
                AND ap.environment_id = nr.environment_id
            )
            OR (
                ap.scope = 'project'
                AND nr.project_id IS NOT NULL
                AND ap.project_id = nr.project_id
                AND ap.environment_id IS NULL
            )
            OR (
                ap.scope = 'organization'
                AND ap.project_id IS NULL
                AND ap.environment_id IS NULL
            )
        )
        AND NOT nr.dispatch_summary ? ad.slug
)
SELECT
    org_slug,
    organization_name,
    record_slug,
    alert_policy_slug,
    destination_slug,
    destination_name,
    destination_type,
    non_secret_config,
    notification_type,
    severity,
    source_entity_type,
    source_action,
    source_refs,
    safe_metadata,
    occurrence_count
FROM (
    SELECT DISTINCT ON (destination_slug)
        *
    FROM matching_targets
    ORDER BY destination_slug, alert_scope_specificity DESC, alert_policy_slug ASC
) selected_targets
ORDER BY destination_slug ASC;

-- name: FindNotificationDeliveryWork :one
SELECT
    o.slug AS org_slug,
    o.name AS organization_name,
    nr.slug AS record_slug,
    ap.slug AS alert_policy_slug,
    nd.slug AS destination_slug,
    nd.name AS destination_name,
    nd.type AS destination_type,
    nd.non_secret_config,
    nr.notification_type,
    nr.severity,
    nr.source_entity_type,
    nr.source_action,
    nr.source_refs,
    nr.safe_metadata,
    nr.occurrence_count
FROM notification_records nr
JOIN organizations o ON o.id = nr.organization_id
JOIN alert_destinations nd ON nd.organization_id = nr.organization_id
JOIN alert_policies ap ON ap.organization_id = nr.organization_id
    AND ap.slug = sqlc.arg('alert_policy_slug')
WHERE o.slug = sqlc.arg('org_slug')
    AND nr.slug = sqlc.arg('record_slug')
    AND nd.slug = sqlc.arg('destination_slug')
    AND (nr.notification_type NOT IN ('pipeline.run_succeeded', 'pipeline.scheduled_preflight_failed')
        OR ap.notification_type = nr.notification_type)
    AND (nd.type <> 'slack' OR (nd.enabled AND ap.enabled AND EXISTS (
        SELECT 1 FROM alert_policy_destinations binding
        WHERE binding.organization_id=o.id AND binding.destination_id=nd.id AND binding.alert_policy_id=ap.id
    )));

-- name: CreateAlertDeliveryAttempt :one
WITH org_row AS (
    SELECT id
    FROM organizations
    WHERE slug = sqlc.arg('org_slug')
),
record_row AS (
    SELECT nr.id
    FROM notification_records nr
    JOIN org_row o ON o.id = nr.organization_id
    WHERE nr.slug = sqlc.arg('record_slug')
),
policy_row AS (
    SELECT ap.id
    FROM alert_policies ap
    JOIN org_row o ON o.id = ap.organization_id
    WHERE ap.slug = sqlc.arg('alert_policy_slug')
),
destination_row AS (
    SELECT ad.id
    FROM alert_destinations ad
    JOIN org_row o ON o.id = ad.organization_id
    WHERE ad.slug = sqlc.arg('destination_slug')
),
binding_row AS (
    SELECT 1
    FROM alert_policy_destinations apd
    JOIN policy_row pr ON pr.id = apd.alert_policy_id
    JOIN destination_row dr ON dr.id = apd.destination_id
),
inserted AS (
    INSERT INTO alert_delivery_attempts (
        organization_id,
        slug,
        notification_record_id,
        alert_policy_id,
        destination_id,
        destination_type,
        status,
        provider_attempt,
        job_kind,
        job_queue,
        job_state,
        provider_response_metadata,
        queued_at
    )
    SELECT
        (SELECT id FROM org_row),
        sqlc.arg('slug')::text,
        (SELECT id FROM record_row),
        (SELECT id FROM policy_row),
        (SELECT id FROM destination_row),
        sqlc.arg('destination_type')::text,
        sqlc.arg('status')::text,
        sqlc.arg('provider_attempt')::int,
        sqlc.arg('job_kind')::text,
        sqlc.arg('job_queue')::text,
        sqlc.arg('job_state')::text,
        sqlc.arg('provider_response_metadata')::jsonb,
        sqlc.arg('queued_at')::timestamptz
    WHERE EXISTS (SELECT 1 FROM org_row)
        AND EXISTS (SELECT 1 FROM record_row)
        AND EXISTS (SELECT 1 FROM policy_row)
        AND EXISTS (SELECT 1 FROM destination_row)
        AND EXISTS (SELECT 1 FROM binding_row)
    RETURNING *
)
SELECT
    inserted.*,
    o.slug AS org_slug,
    nr.slug AS notification_record_slug,
    COALESCE(ap.slug, '')::text AS alert_policy_slug,
    COALESCE(ad.slug, '')::text AS destination_slug,
    COALESCE(ad.name, '')::text AS destination_name
FROM inserted
JOIN notification_records nr ON nr.id = inserted.notification_record_id
JOIN organizations o ON o.id = nr.organization_id
JOIN alert_policies ap ON ap.id = inserted.alert_policy_id
JOIN alert_destinations ad ON ad.id = inserted.destination_id;

-- name: MarkAlertDeliveryAttemptSent :one
WITH org_row AS (
    SELECT id
    FROM organizations
    WHERE slug = sqlc.arg('org_slug')
),
updated AS (
    UPDATE alert_delivery_attempts ada
    SET
        status = 'sent',
        provider_attempt = sqlc.arg('provider_attempt')::int,
        job_state = sqlc.arg('job_state')::text,
        provider_response_metadata = sqlc.arg('provider_response_metadata')::jsonb,
        error_category = NULL,
        error_message = NULL,
        sent_at = sqlc.arg('sent_at')::timestamptz,
        failed_at = NULL,
        updated_at = CURRENT_TIMESTAMP
    FROM notification_records nr
    JOIN org_row o ON o.id = nr.organization_id
    WHERE ada.slug = sqlc.arg('attempt_slug')
        AND ada.notification_record_id = nr.id
        AND ada.status = 'queued'
    RETURNING ada.*
)
SELECT
    updated.*,
    o.slug AS org_slug,
    nr.slug AS notification_record_slug,
    COALESCE(ap.slug, '')::text AS alert_policy_slug,
    COALESCE(ad.slug, '')::text AS destination_slug,
    COALESCE(ad.name, '')::text AS destination_name
FROM updated
JOIN notification_records nr ON nr.id = updated.notification_record_id
JOIN organizations o ON o.id = nr.organization_id
LEFT JOIN alert_policies ap ON ap.id = updated.alert_policy_id
    AND ap.organization_id = nr.organization_id
LEFT JOIN alert_destinations ad ON ad.id = updated.destination_id
    AND ad.organization_id = nr.organization_id;

-- name: MarkAlertDeliveryAttemptFailed :one
WITH org_row AS (
    SELECT id
    FROM organizations
    WHERE slug = sqlc.arg('org_slug')
),
updated AS (
    UPDATE alert_delivery_attempts ada
    SET
        status = 'failed',
        provider_attempt = sqlc.arg('provider_attempt')::int,
        job_state = sqlc.arg('job_state')::text,
        provider_response_metadata = sqlc.arg('provider_response_metadata')::jsonb,
        error_category = sqlc.narg('error_category')::text,
        error_message = sqlc.narg('error_message')::text,
        sent_at = NULL,
        failed_at = sqlc.arg('failed_at')::timestamptz,
        updated_at = CURRENT_TIMESTAMP
    FROM notification_records nr
    JOIN org_row o ON o.id = nr.organization_id
    WHERE ada.slug = sqlc.arg('attempt_slug')
        AND ada.notification_record_id = nr.id
        AND ada.status = 'queued'
    RETURNING ada.*
)
SELECT
    updated.*,
    o.slug AS org_slug,
    nr.slug AS notification_record_slug,
    COALESCE(ap.slug, '')::text AS alert_policy_slug,
    COALESCE(ad.slug, '')::text AS destination_slug,
    COALESCE(ad.name, '')::text AS destination_name
FROM updated
JOIN notification_records nr ON nr.id = updated.notification_record_id
JOIN organizations o ON o.id = nr.organization_id
LEFT JOIN alert_policies ap ON ap.id = updated.alert_policy_id
    AND ap.organization_id = nr.organization_id
LEFT JOIN alert_destinations ad ON ad.id = updated.destination_id
    AND ad.organization_id = nr.organization_id;

-- name: ListAlertDeliveryAttemptsForRecord :many
SELECT
    ada.*,
    o.slug AS org_slug,
    nr.slug AS notification_record_slug,
    COALESCE(ap.slug, '')::text AS alert_policy_slug,
    COALESCE(ad.slug, '')::text AS destination_slug,
    COALESCE(ad.name, '')::text AS destination_name
FROM alert_delivery_attempts ada
JOIN notification_records nr ON nr.id = ada.notification_record_id
JOIN organizations o ON o.id = nr.organization_id
LEFT JOIN alert_policies ap ON ap.id = ada.alert_policy_id
    AND ap.organization_id = nr.organization_id
LEFT JOIN alert_destinations ad ON ad.id = ada.destination_id
    AND ad.organization_id = nr.organization_id
WHERE o.slug = sqlc.arg('org_slug')
    AND nr.slug = sqlc.arg('record_slug')
    AND (
        sqlc.narg('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg('order_dir') = 'asc'
                AND (ada.created_at, ada.slug) > (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
            OR (
                sqlc.arg('order_dir') = 'desc'
                AND (ada.created_at, ada.slug) < (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN ada.created_at
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN ada.created_at
    END DESC,
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN ada.slug
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN ada.slug
    END DESC
LIMIT sqlc.arg('limit_count');

-- name: ListRecentAlertDeliveryAttemptsForRecords :many
WITH ranked AS (
    SELECT
        ada.*,
        o.slug AS org_slug,
        nr.slug AS notification_record_slug,
        COALESCE(ap.slug, '')::text AS alert_policy_slug,
        COALESCE(ad.slug, '')::text AS destination_slug,
        COALESCE(ad.name, '')::text AS destination_name,
        row_number() OVER (
            PARTITION BY nr.slug
            ORDER BY ada.created_at DESC, ada.slug DESC
        ) AS attempt_rank
    FROM alert_delivery_attempts ada
    JOIN notification_records nr ON nr.id = ada.notification_record_id
    JOIN organizations o ON o.id = nr.organization_id
    LEFT JOIN alert_policies ap ON ap.id = ada.alert_policy_id
        AND ap.organization_id = nr.organization_id
    LEFT JOIN alert_destinations ad ON ad.id = ada.destination_id
        AND ad.organization_id = nr.organization_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND nr.slug = ANY(sqlc.arg('record_slugs')::text[])
)
SELECT *
FROM ranked
WHERE attempt_rank <= sqlc.arg('limit_per_record')::int
ORDER BY notification_record_slug, created_at DESC, slug DESC;

-- name: UpdateNotificationRecordDispatchSummary :one
WITH org_row AS (
    SELECT id
    FROM organizations
    WHERE slug = sqlc.arg('org_slug')
),
destination_row AS (
    SELECT nd.slug
    FROM alert_destinations nd
    JOIN org_row o ON o.id = nd.organization_id
    WHERE nd.slug = sqlc.arg('destination_slug')
),
updated AS (
    UPDATE notification_records nr
    SET
        dispatch_summary = jsonb_set(
            nr.dispatch_summary,
            ARRAY[(SELECT slug FROM destination_row)]::text[],
            jsonb_build_object(
                'status', sqlc.arg('status')::text,
                'queued_at', sqlc.arg('queued_at')::timestamptz,
                'job_kind', sqlc.arg('job_kind')::text,
                'job_queue', sqlc.arg('job_queue')::text,
                'job_state', sqlc.arg('job_state')::text
            ),
            true
        ),
        updated_at = CURRENT_TIMESTAMP
    FROM org_row
    WHERE nr.organization_id = org_row.id
        AND nr.slug = sqlc.arg('record_slug')
        AND EXISTS (SELECT 1 FROM destination_row)
    RETURNING nr.*
)
SELECT
    updated.*,
    COALESCE((SELECT p.slug FROM projects p WHERE p.id = updated.project_id), '')::text AS project_slug,
    COALESCE((SELECT e.slug FROM environments e WHERE e.id = updated.environment_id), '')::text AS environment_slug
FROM updated
;

-- =====================
-- Pipeline Sink Effects
-- =====================

-- name: FindSucceededPipelineSinkEffect :one
SELECT pse.started_at
FROM pipeline_sink_effects pse
JOIN project_environments pe ON pe.id = pse.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pse.run_slug = sqlc.arg('replay_identity')
    AND pse.sink_step_slug = sqlc.arg('sink_step_slug')
    AND pse.idempotency_key = sqlc.arg('idempotency_key')
    AND pse.state = 'succeeded'
    AND (sqlc.arg('owner_run_slug')::text = '' OR EXISTS (
        SELECT 1 FROM pipeline_runs pr
        WHERE pr.project_environment_id = pe.id
            AND pr.run_slug = sqlc.arg('owner_run_slug')::text
            AND pr.status = 'running'
        FOR SHARE OF pr
    ));

-- name: BeginPipelineSinkEffect :one
WITH scoped_environment AS (
    SELECT pe.id AS project_environment_id
    FROM project_environments pe
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
),
running_owner AS MATERIALIZED (
    SELECT pr.id
    FROM pipeline_runs pr
    JOIN scoped_environment se ON se.project_environment_id = pr.project_environment_id
    WHERE pr.run_slug = sqlc.arg('owner_run_slug')::text AND pr.status = 'running'
    FOR SHARE OF pr
),
inserted AS (
    INSERT INTO pipeline_sink_effects AS pse (
        project_environment_id,
        run_slug,
        sink_step_slug,
        idempotency_key,
        idempotency_class,
        replay_method,
        replay_decision,
        owner_run_slug,
        diagnostic_code,
        diagnostic_summary
    )
    SELECT
        project_environment_id,
        sqlc.arg('replay_identity'),
        sqlc.arg('sink_step_slug'),
        sqlc.arg('idempotency_key'),
        sqlc.arg('idempotency_class'),
        sqlc.arg('replay_method'),
        sqlc.arg('replay_decision'),
        NULLIF(sqlc.arg('owner_run_slug')::text, ''),
        sqlc.narg('diagnostic_code'),
        sqlc.narg('diagnostic_summary')
    FROM scoped_environment
    -- Empty owner is retained for standalone ledger consumers. Runtime workers always bind their run.
    WHERE sqlc.arg('owner_run_slug')::text = '' OR EXISTS (SELECT 1 FROM running_owner)
    ON CONFLICT (project_environment_id, run_slug, sink_step_slug, idempotency_key)
    DO UPDATE SET updated_at = pse.updated_at
    RETURNING pse.*, (xmax = 0) AS claimed
)
SELECT * FROM inserted;

-- name: ReleaseUndispatchedPipelineSinkEffect :execrows
WITH running_owner AS MATERIALIZED (
    SELECT pr.project_environment_id
    FROM pipeline_runs pr
    JOIN project_environments pe ON pe.id = pr.project_environment_id
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
    JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
        AND pr.run_slug = sqlc.arg('owner_run_slug')
        AND pr.status = 'running'
    FOR SHARE OF pr
)
DELETE FROM pipeline_sink_effects pse
USING running_owner
WHERE pse.project_environment_id = running_owner.project_environment_id
    AND pse.id = sqlc.arg('claim_id')
    AND pse.owner_run_slug = sqlc.arg('owner_run_slug')
    AND pse.run_slug = sqlc.arg('replay_identity')
    AND pse.sink_step_slug = sqlc.arg('sink_step_slug')
    AND pse.idempotency_key = sqlc.arg('idempotency_key')
    AND pse.receipt_claim IS NULL AND pse.state = 'in_progress';

-- name: MarkPipelineSinkEffectSucceeded :one
UPDATE pipeline_sink_effects pse
SET
    state = 'succeeded',
    replay_decision = sqlc.arg('replay_decision'),
    diagnostic_code = sqlc.narg('diagnostic_code'),
    diagnostic_summary = sqlc.narg('diagnostic_summary'),
    succeeded_at = CURRENT_TIMESTAMP,
    updated_at = CURRENT_TIMESTAMP
FROM project_environments pe
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
WHERE pse.project_environment_id = pe.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pse.run_slug = sqlc.arg('replay_identity')
    AND pse.sink_step_slug = sqlc.arg('sink_step_slug')
    AND pse.idempotency_key = sqlc.arg('idempotency_key')
    AND pse.receipt_claim IS NULL AND pse.state = 'in_progress'
RETURNING pse.*;

-- =====================
-- Pipeline Runs
-- =====================

-- name: CreatePipelineRun :one
WITH project_row AS (
    SELECT p.id AS project_id
    FROM projects p
    JOIN organizations o ON p.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
),
project_environment_row AS (
    SELECT pe.id AS project_environment_id, e.slug AS environment_slug
    FROM project_environments pe
    JOIN environments e ON pe.environment_id = e.id
    JOIN project_row p ON pe.project_id = p.project_id
    WHERE e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
),
version_row AS (
    SELECT pv.id, pv.spec_hash
    FROM pipeline_versions pv
    JOIN project_row p ON pv.project_id = p.project_id
    WHERE pv.id = sqlc.narg('pipeline_version_id')::bigint
        AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
)
INSERT INTO pipeline_runs AS pr (
    project_id,
    project_environment_id,
    worker_job_id,
    pipeline_version_id,
    deployment_resolution_digest,
    deployment_id,
    deployment_revision,
    pipeline_version_spec_hash,
    api_version,
    pipeline_slug,
    run_slug,
    request_id,
    source_type,
    source_summary,
    source_entrypoint,
    source_actor_type,
    source_actor_slug,
    source_request_id,
    source_trace_id,
    source_environment_slug,
    source_parameter_keys,
    source_schedule_trigger_slug,
    source_schedule_trigger_revision,
    source_schedule_cron,
    source_schedule_timezone,
    source_schedule_scheduled_fire_at,
    source_schedule_actual_fire_at,
    source_schedule_misfire_result,
    source_webhook_delivery_id,
    status,
    duration_ms,
    step_count,
    step_slug,
    error_summary,
    failure_kind,
    failure_side,
    started_at,
    ended_at,
    replay_of_run_slug,
    replay_from_step,
    source_attempt_number,
    source_root_run_slug,
    source_retry_of_run_slug,
    run_mode,
    checkpoint_status,
    incremental_source_step_slug,
    incremental_blocked_reason,
    replay_safety_status,
    replay_blocked_reason,
    backfill_series_slug,
    backfill_chunk_index,
    backfill_chunk_count,
    incremental_diagnostics,
    timeline
)
SELECT
    (SELECT project_id FROM project_row),
    (SELECT project_environment_id FROM project_environment_row),
    sqlc.narg('worker_job_id')::bigint,
    (SELECT id FROM version_row),
    sqlc.narg('deployment_resolution_digest'),
    sqlc.narg('deployment_id')::bigint,
    sqlc.narg('deployment_revision')::bigint,
    (SELECT spec_hash FROM version_row),
    sqlc.arg('api_version'),
    sqlc.arg('pipeline_slug'),
    sqlc.arg('run_slug'),
    sqlc.narg('request_id'),
    sqlc.arg('source_type'),
    sqlc.arg('source_summary'),
    sqlc.arg('source_entrypoint'),
    sqlc.arg('source_actor_type'),
    sqlc.narg('source_actor_slug'),
    sqlc.narg('source_request_id'),
    sqlc.narg('source_trace_id'),
    (SELECT environment_slug FROM project_environment_row),
    sqlc.arg('source_parameter_keys'),
    sqlc.narg('source_schedule_trigger_slug'),
    sqlc.narg('source_schedule_trigger_revision')::bigint,
    sqlc.narg('source_schedule_cron'),
    sqlc.narg('source_schedule_timezone'),
    sqlc.narg('source_schedule_scheduled_fire_at')::timestamptz,
    sqlc.narg('source_schedule_actual_fire_at')::timestamptz,
    sqlc.narg('source_schedule_misfire_result'),
    sqlc.narg('source_webhook_delivery_id')::bigint,
    sqlc.arg('status'),
    sqlc.arg('duration_ms'),
    sqlc.arg('step_count'),
    sqlc.arg('step_slug'),
    sqlc.narg('error_summary'),
    sqlc.narg('failure_kind'),
    sqlc.narg('failure_side'),
    sqlc.arg('started_at'),
    sqlc.narg('ended_at'),
    sqlc.narg('replay_of_run_slug'),
    sqlc.narg('replay_from_step'),
    sqlc.arg('source_attempt_number'),
    sqlc.arg('source_root_run_slug'),
    sqlc.narg('source_retry_of_run_slug'),
    sqlc.arg('run_mode'),
    sqlc.arg('checkpoint_status'),
    sqlc.narg('incremental_source_step_slug'),
    sqlc.narg('incremental_blocked_reason'),
    sqlc.narg('replay_safety_status'),
    sqlc.narg('replay_blocked_reason'),
    sqlc.narg('backfill_series_slug'),
    sqlc.arg('backfill_chunk_index'),
    sqlc.arg('backfill_chunk_count'),
    sqlc.arg('incremental_diagnostics')::jsonb,
    sqlc.arg('timeline')
WHERE (EXISTS (SELECT 1 FROM version_row) OR
        (sqlc.narg('pipeline_version_id')::bigint IS NULL AND sqlc.arg('status') = 'queued'
            AND EXISTS (SELECT 1 FROM pipeline_specs ps JOIN project_row p ON ps.project_id = p.project_id
                WHERE ps.slug = sqlc.arg('pipeline_slug') AND ps.deleted_at IS NULL)))
    AND EXISTS (SELECT 1 FROM project_environment_row)
-- Preserve the row so duplicate intake can be inspected without aborting its enqueue transaction.
ON CONFLICT (project_environment_id, run_slug) DO UPDATE SET run_slug = pr.run_slug
RETURNING
    (xmax = 0)::boolean AS inserted,
    sqlc.embed(pr),
    (
        SELECT jsonb_build_object(
            'trigger_slug', pt.slug,
            'trigger_revision', pwd.trigger_revision,
            'delivery_id', pwd.delivery_id,
            'payload_digest', pwd.payload_digest,
            'payload_size_bytes', pwd.payload_size_bytes,
            'received_at', pwd.received_at,
            'verification_status', 'verified'
        )
        FROM pipeline_webhook_deliveries pwd
        JOIN pipeline_triggers pt ON pt.id = pwd.pipeline_trigger_id
            AND pt.project_id = pwd.project_id
        WHERE pwd.id = pr.source_webhook_delivery_id
            AND pwd.project_environment_id = pr.project_environment_id
            AND pwd.pipeline_slug = pr.pipeline_slug
    ) AS source_webhook;

-- name: UpdatePipelineRunSourceEvent :execrows
UPDATE pipeline_runs pr
SET source_event_slug = sqlc.arg('source_event_slug')
FROM project_environments pe
JOIN projects p ON pe.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
JOIN environments e ON pe.environment_id = e.id
WHERE
    pr.project_environment_id = pe.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pr.run_slug = sqlc.arg('run_slug');

-- name: MarkPipelineRunRunning :one
-- Completion authority is fenced by the claim owner; retired contexts still need a refusal outcome.
UPDATE pipeline_runs pr
SET
    status = 'running',
    duration_ms = 0,
    started_at = sqlc.arg('started_at')::timestamptz,
    ended_at = NULL,
    timeline = CASE WHEN pr.timeline ? 'structural_checks' THEN pr.timeline ELSE sqlc.arg('timeline')::jsonb END
FROM project_environments pe
JOIN projects p ON pe.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
JOIN environments e ON pe.environment_id = e.id
WHERE
    pr.project_environment_id = pe.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND ((e.deleted_at IS NULL AND pe.deleted_at IS NULL) OR pr.source_type = 'completion')
    AND pr.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pr.run_slug = sqlc.arg('run_slug')
    AND pr.status = 'queued'
RETURNING
    sqlc.embed(pr),
    (
        SELECT jsonb_build_object(
            'trigger_slug', pt.slug,
            'trigger_revision', pwd.trigger_revision,
            'delivery_id', pwd.delivery_id,
            'payload_digest', pwd.payload_digest,
            'payload_size_bytes', pwd.payload_size_bytes,
            'received_at', pwd.received_at,
            'verification_status', 'verified'
        )
        FROM pipeline_webhook_deliveries pwd
        JOIN pipeline_triggers pt ON pt.id = pwd.pipeline_trigger_id
            AND pt.project_id = pwd.project_id
        WHERE pwd.id = pr.source_webhook_delivery_id
            AND pwd.project_environment_id = pr.project_environment_id
            AND pwd.pipeline_slug = pr.pipeline_slug
    ) AS source_webhook;

-- name: CompletePipelineRun :one
UPDATE pipeline_runs pr
SET
    pipeline_version_id = COALESCE(pr.pipeline_version_id, (
        SELECT pv.id FROM pipeline_versions pv WHERE pv.id = sqlc.narg('pipeline_version_id')::bigint
            AND pv.project_id = pr.project_id AND pv.pipeline_slug = pr.pipeline_slug)),
    pipeline_version_spec_hash = COALESCE(pr.pipeline_version_spec_hash, (
        SELECT pv.spec_hash FROM pipeline_versions pv WHERE pv.id = sqlc.narg('pipeline_version_id')::bigint
            AND pv.project_id = pr.project_id AND pv.pipeline_slug = pr.pipeline_slug)),
    deployment_id = COALESCE(pr.deployment_id, sqlc.narg('deployment_id')::bigint),
    deployment_revision = COALESCE(pr.deployment_revision, sqlc.narg('deployment_revision')::bigint),
    deployment_resolution_digest = COALESCE(pr.deployment_resolution_digest, sqlc.narg('deployment_resolution_digest')::text),
    status = sqlc.arg('status'),
    duration_ms = sqlc.arg('duration_ms'),
    step_count = sqlc.arg('step_count'),
    step_slug = sqlc.arg('step_slug'),
    error_summary = sqlc.narg('error_summary'),
    failure_kind = sqlc.narg('failure_kind'),
    failure_side = sqlc.narg('failure_side'),
    started_at = sqlc.arg('started_at')::timestamptz,
    ended_at = sqlc.narg('ended_at')::timestamptz,
    replay_of_run_slug = sqlc.narg('replay_of_run_slug'),
    replay_from_step = sqlc.narg('replay_from_step'),
    run_mode = sqlc.arg('run_mode'),
    checkpoint_status = sqlc.arg('checkpoint_status'),
    incremental_source_step_slug = sqlc.narg('incremental_source_step_slug'),
    incremental_blocked_reason = sqlc.narg('incremental_blocked_reason'),
    replay_safety_status = sqlc.narg('replay_safety_status'),
    replay_blocked_reason = sqlc.narg('replay_blocked_reason'),
    backfill_series_slug = sqlc.narg('backfill_series_slug'),
    backfill_chunk_index = sqlc.arg('backfill_chunk_index'),
    backfill_chunk_count = sqlc.arg('backfill_chunk_count'),
    incremental_diagnostics = sqlc.arg('incremental_diagnostics')::jsonb,
    timeline = CASE WHEN pr.timeline ? 'execution_context'
        THEN sqlc.arg('timeline')::jsonb || jsonb_build_object('execution_context', pr.timeline->'execution_context')
        ELSE sqlc.arg('timeline')::jsonb END
        || CASE WHEN pr.timeline ? 'worker_observed_at' THEN jsonb_build_object(
            'worker_observed_at', GREATEST((pr.timeline->>'worker_observed_at')::timestamptz,
                (sqlc.arg('timeline')::jsonb->>'worker_observed_at')::timestamptz)) ELSE '{}'::jsonb END
FROM project_environments pe
JOIN projects p ON pe.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
JOIN environments e ON pe.environment_id = e.id
WHERE
    pr.project_environment_id = pe.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND (
        (e.deleted_at IS NULL AND pe.deleted_at IS NULL) OR pr.source_type = 'completion'
        OR (sqlc.arg('status') = 'canceled' AND pr.source_type = 'webhook'
            AND pr.worker_job_id = sqlc.arg('cancel_owned_webhook_job_id')::bigint
            AND EXISTS (
                SELECT 1 FROM pipeline_webhook_deliveries delivery
                JOIN pipeline_trigger_delegations origin ON (origin.pipeline_trigger_id, origin.trigger_revision) =
                    (delivery.pipeline_trigger_id, delivery.trigger_revision)
                JOIN river_job job ON job.id = pr.worker_job_id
                WHERE (delivery.id, delivery.organization_id, delivery.project_id, delivery.project_environment_id) =
                    (pr.source_webhook_delivery_id, o.id, p.id, pe.id)
                    AND (delivery.pipeline_slug, delivery.run_slug, delivery.attempt_number) =
                        (pr.pipeline_slug, pr.source_root_run_slug, pr.source_attempt_number)
                    AND job.kind = 'pipeline_webhook_delivery' AND job.queue = 'pipeline_webhook_standing'
                    AND job.args @> jsonb_build_object('receiver_id', delivery.receiver_id,
                        'delivery_id', delivery.delivery_id, 'run_attempt', delivery.attempt_number, 'standing', true)
                    AND COALESCE(job.args->'delegated', 'false'::jsonb) = 'false'::jsonb
                    AND COALESCE(job.args->'finalize_only', 'false'::jsonb) = 'false'::jsonb
                    AND COALESCE(job.args->'cleanup', 'false'::jsonb) = 'false'::jsonb
            ))
    )
    AND pr.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pr.run_slug = sqlc.arg('run_slug')
    AND pr.status IN ('queued', 'running')
    AND (sqlc.narg('pipeline_version_id')::bigint IS NULL OR pr.pipeline_version_id IS NULL
        OR pr.pipeline_version_id = sqlc.narg('pipeline_version_id')::bigint)
    AND (sqlc.narg('pipeline_version_id')::bigint IS NULL OR EXISTS (
        SELECT 1 FROM pipeline_versions pv WHERE pv.id = sqlc.narg('pipeline_version_id')::bigint
            AND pv.project_id = p.id AND pv.pipeline_slug = pr.pipeline_slug))
    AND (pr.deployment_id IS NULL OR sqlc.narg('deployment_id')::bigint IS NULL
        OR pr.deployment_id = sqlc.narg('deployment_id')::bigint)
    AND (pr.deployment_revision IS NULL OR sqlc.narg('deployment_revision')::bigint IS NULL
        OR pr.deployment_revision = sqlc.narg('deployment_revision')::bigint)
    AND (pr.deployment_resolution_digest IS NULL OR sqlc.narg('deployment_resolution_digest')::text IS NULL
        OR pr.deployment_resolution_digest = sqlc.narg('deployment_resolution_digest')::text)
    -- A revision is an attempt-local compare-and-swap fence, including terminal writes.
    AND (COALESCE((sqlc.arg('timeline')::jsonb->>'revision')::bigint, 0)
            = COALESCE((pr.timeline->>'revision')::bigint, 0) + 1
        OR (NOT (pr.timeline ? 'revision') AND NOT (sqlc.arg('timeline')::jsonb ? 'revision')))
    AND (NOT EXISTS (
        SELECT 1 FROM jsonb_array_elements(COALESCE(NULLIF(pr.timeline->'events', 'null'::jsonb), '[]'::jsonb)) WITH ORDINALITY AS prior(event, position)
        WHERE prior.event IS DISTINCT FROM sqlc.arg('timeline')::jsonb->'events'->(prior.position::int - 1)
    ))
    AND (NOT (pr.timeline ? 'revision') OR NOT EXISTS (
        SELECT 1 FROM jsonb_each(pr.timeline) AS identity(key, value)
        WHERE identity.key IN ('compiled_plan_digest', 'deployment_resolution_digest')
            AND identity.value IS DISTINCT FROM sqlc.arg('timeline')::jsonb->identity.key
    ))
    AND (NOT (pr.timeline ? 'execution_context')
        OR NOT (sqlc.arg('timeline')::jsonb ? 'execution_context')
        OR pr.timeline->'execution_context' = sqlc.arg('timeline')::jsonb->'execution_context')
RETURNING
    sqlc.embed(pr),
    (
        SELECT jsonb_build_object(
            'trigger_slug', pt.slug,
            'trigger_revision', pwd.trigger_revision,
            'delivery_id', pwd.delivery_id,
            'payload_digest', pwd.payload_digest,
            'payload_size_bytes', pwd.payload_size_bytes,
            'received_at', pwd.received_at,
            'verification_status', 'verified'
        )
        FROM pipeline_webhook_deliveries pwd
        JOIN pipeline_triggers pt ON pt.id = pwd.pipeline_trigger_id
            AND pt.project_id = pwd.project_id
        WHERE pwd.id = pr.source_webhook_delivery_id
            AND pwd.project_environment_id = pr.project_environment_id
            AND pwd.pipeline_slug = pr.pipeline_slug
    ) AS source_webhook;

-- name: ListPipelineRunsByProject :many
-- Historical reads intentionally do not filter environments.deleted_at.
-- Deleting an environment catalog row must not hide persisted run/audit history.
SELECT
    sqlc.embed(pr),
    (
        SELECT jsonb_build_object(
            'trigger_slug', pt.slug,
            'trigger_revision', pwd.trigger_revision,
            'delivery_id', pwd.delivery_id,
            'payload_digest', pwd.payload_digest,
            'payload_size_bytes', pwd.payload_size_bytes,
            'received_at', pwd.received_at,
            'verification_status', 'verified'
        )
        FROM pipeline_webhook_deliveries pwd
        JOIN pipeline_triggers pt ON pt.id = pwd.pipeline_trigger_id
            AND pt.project_id = pwd.project_id
        WHERE pwd.id = pr.source_webhook_delivery_id
            AND pwd.project_environment_id = pr.project_environment_id
            AND pwd.pipeline_slug = pr.pipeline_slug
    ) AS source_webhook
FROM
    pipeline_runs pr
    JOIN project_environments pe ON pr.project_environment_id = pe.id
    JOIN projects p ON pe.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    JOIN environments e ON pe.environment_id = e.id
    JOIN pipeline_specs ps ON ps.project_id = pe.project_id
        AND ps.slug = pr.pipeline_slug
        AND ps.deleted_at IS NULL
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND (
        sqlc.narg ('status')::text IS NULL
        OR pr.status = sqlc.narg ('status')::text
    )
    AND (
        sqlc.narg ('pipeline_slug')::text IS NULL
        OR pr.pipeline_slug = sqlc.narg ('pipeline_slug')::text
    )
    AND (
        sqlc.narg ('run_mode')::text IS NULL
        OR pr.run_mode = sqlc.narg ('run_mode')::text
    )
    AND (
        sqlc.narg ('backfill_series_slug')::text IS NULL
        OR pr.backfill_series_slug = sqlc.narg ('backfill_series_slug')::text
    )
    AND (
        sqlc.narg ('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg ('order_dir') = 'asc'
                AND (pr.created_at, pr.run_slug) > (
                    sqlc.narg ('cursor_timestamp')::timestamptz,
                    sqlc.narg ('cursor_slug')::text
                )
            )
            OR (
                sqlc.arg ('order_dir') = 'desc'
                AND (pr.created_at, pr.run_slug) < (
                    sqlc.narg ('cursor_timestamp')::timestamptz,
                    sqlc.narg ('cursor_slug')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN pr.created_at
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN pr.created_at
    END DESC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'asc' THEN pr.run_slug
    END ASC,
    CASE
        WHEN sqlc.arg ('order_dir') = 'desc' THEN pr.run_slug
    END DESC
LIMIT sqlc.arg ('limit_count');

-- name: FindPipelineRunByRunSlug :one
-- Historical reads intentionally do not filter environments.deleted_at.
-- Deleting an environment catalog row must not hide persisted run/audit history.
SELECT
    sqlc.embed(pr),
    (
        SELECT jsonb_build_object(
            'trigger_slug', pt.slug,
            'trigger_revision', pwd.trigger_revision,
            'delivery_id', pwd.delivery_id,
            'payload_digest', pwd.payload_digest,
            'payload_size_bytes', pwd.payload_size_bytes,
            'received_at', pwd.received_at,
            'verification_status', 'verified'
        )
        FROM pipeline_webhook_deliveries pwd
        JOIN pipeline_triggers pt ON pt.id = pwd.pipeline_trigger_id
            AND pt.project_id = pwd.project_id
        WHERE pwd.id = pr.source_webhook_delivery_id
            AND pwd.project_environment_id = pr.project_environment_id
            AND pwd.pipeline_slug = pr.pipeline_slug
    ) AS source_webhook,
    (EXISTS (
        SELECT 1 FROM pipeline_artifact_deliveries d
        WHERE d.organization_id = o.id AND d.project_environment_id = pe.id AND d.producer_attempt_slug = pr.run_slug
    ) OR EXISTS (
        SELECT 1 FROM pipeline_completion_snapshots snapshot
        WHERE snapshot.organization_id = o.id AND snapshot.project_environment_id = pe.id
            AND snapshot.child_run_slug = COALESCE(NULLIF(pr.source_root_run_slug, ''), pr.run_slug)
            AND snapshot.artifact_delivery_id IS NOT NULL
    ))::boolean AS has_artifact_evidence
FROM
    pipeline_runs pr
    JOIN project_environments pe ON pr.project_environment_id = pe.id
    JOIN projects p ON pe.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    JOIN environments e ON pe.environment_id = e.id
    JOIN pipeline_specs ps ON ps.project_id = pe.project_id
        AND ps.slug = pr.pipeline_slug
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND pr.run_slug = sqlc.arg ('run_slug')
    AND ((sqlc.arg('retained_standing_webhook_job_id')::bigint = 0 AND (ps.deleted_at IS NULL OR pr.source_type = 'completion'))
        OR (sqlc.arg('retained_standing_webhook_job_id')::bigint > 0 AND pr.source_type = 'webhook'
            AND pr.worker_job_id = sqlc.arg('retained_standing_webhook_job_id')::bigint AND EXISTS (
                SELECT 1 FROM pipeline_webhook_deliveries delivery
                JOIN pipeline_trigger_delegations origin ON (origin.pipeline_trigger_id, origin.trigger_revision) =
                    (delivery.pipeline_trigger_id, delivery.trigger_revision)
                JOIN river_job job ON job.id = pr.worker_job_id
                WHERE (delivery.id, delivery.organization_id, delivery.project_id, delivery.project_environment_id) =
                    (pr.source_webhook_delivery_id, o.id, p.id, pe.id)
                    AND (delivery.pipeline_slug, delivery.run_slug, delivery.attempt_number) =
                        (pr.pipeline_slug, pr.source_root_run_slug, pr.source_attempt_number)
                    AND pr.source_environment_slug = e.slug
                    AND job.kind = 'pipeline_webhook_delivery' AND job.queue = 'pipeline_webhook_standing'
                    AND job.args @> jsonb_build_object('receiver_id', delivery.receiver_id,
                        'delivery_id', delivery.delivery_id, 'run_attempt', delivery.attempt_number, 'standing', true)
                    AND COALESCE(job.args->'delegated', 'false'::jsonb) = 'false'::jsonb
                    AND COALESCE(job.args->'finalize_only', 'false'::jsonb) = 'false'::jsonb
                    AND COALESCE(job.args->'cleanup', 'false'::jsonb) = 'false'::jsonb
            )));

-- name: FindLatestPipelineRunByPipelineSlug :one
-- Historical reads intentionally do not filter environments.deleted_at.
-- Deleting an environment catalog row must not hide persisted run/audit history.
SELECT
    sqlc.embed(pr),
    (
        SELECT jsonb_build_object(
            'trigger_slug', pt.slug,
            'trigger_revision', pwd.trigger_revision,
            'delivery_id', pwd.delivery_id,
            'payload_digest', pwd.payload_digest,
            'payload_size_bytes', pwd.payload_size_bytes,
            'received_at', pwd.received_at,
            'verification_status', 'verified'
        )
        FROM pipeline_webhook_deliveries pwd
        JOIN pipeline_triggers pt ON pt.id = pwd.pipeline_trigger_id
            AND pt.project_id = pwd.project_id
        WHERE pwd.id = pr.source_webhook_delivery_id
            AND pwd.project_environment_id = pr.project_environment_id
            AND pwd.pipeline_slug = pr.pipeline_slug
    ) AS source_webhook
FROM
    pipeline_runs pr
    JOIN project_environments pe ON pr.project_environment_id = pe.id
    JOIN projects p ON pe.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    JOIN environments e ON pe.environment_id = e.id
    JOIN pipeline_specs ps ON ps.project_id = pe.project_id
        AND ps.slug = pr.pipeline_slug
        AND ps.deleted_at IS NULL
WHERE
    o.slug = sqlc.arg ('org_slug')
    AND p.slug = sqlc.arg ('project_slug')
    AND e.slug = sqlc.arg ('environment_slug')
    AND pr.pipeline_slug = sqlc.arg ('pipeline_slug')
ORDER BY pr.created_at DESC
LIMIT 1;

-- name: SaveCheckpoint :one
-- Checkpoint writes are active runtime operations, so they require an active
-- environment catalog row and active project-environment enablement.
WITH project_environment_row AS (
    SELECT pe.id AS project_environment_id
    FROM project_environments pe
    JOIN projects p ON pe.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    JOIN environments e ON pe.environment_id = e.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
),
run_row AS (
    SELECT pr.project_environment_id
    FROM pipeline_runs pr
    JOIN project_environment_row pe ON pr.project_environment_id = pe.project_environment_id
    WHERE pr.run_slug = sqlc.arg('run_slug')
)
INSERT INTO pipeline_checkpoint (
    project_environment_id,
    run_slug,
    step_slug,
    pipeline_spec,
    step_results,
    incremental_source_windows,
    compiled_plan,
    compiled_plan_digest,
    deployment_plan,
    deployment_resolution_digest
)
SELECT
    (SELECT project_environment_id FROM run_row),
    sqlc.arg('run_slug'),
    sqlc.arg('step_slug'),
    sqlc.arg('pipeline_spec')::jsonb,
    sqlc.arg('step_results')::jsonb,
    sqlc.arg('incremental_source_windows')::jsonb,
    sqlc.narg('compiled_plan'),
    sqlc.narg('compiled_plan_digest'),
    sqlc.narg('deployment_plan'),
    sqlc.narg('deployment_resolution_digest')
WHERE EXISTS (SELECT 1 FROM run_row)
ON CONFLICT (project_environment_id, run_slug) DO UPDATE
    SET step_slug = sqlc.arg('step_slug'),
        pipeline_spec = sqlc.arg('pipeline_spec')::jsonb,
        step_results = sqlc.arg('step_results')::jsonb,
        incremental_source_windows = sqlc.arg('incremental_source_windows')::jsonb,
        compiled_plan = sqlc.narg('compiled_plan'),
        compiled_plan_digest = sqlc.narg('compiled_plan_digest'),
        deployment_plan = sqlc.narg('deployment_plan'),
        deployment_resolution_digest = sqlc.narg('deployment_resolution_digest'),
        updated_at = CURRENT_TIMESTAMP
RETURNING *;

-- name: GetCheckpoint :one
-- Historical reads intentionally do not filter environments.deleted_at.
-- Deleting an environment catalog row must not hide persisted replay history.
SELECT pc.*
FROM pipeline_checkpoint pc
JOIN project_environments pe ON pc.project_environment_id = pe.id
JOIN projects p ON pe.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
JOIN environments e ON pe.environment_id = e.id
JOIN pipeline_runs pr ON pr.project_environment_id = pc.project_environment_id
    AND pr.run_slug = pc.run_slug
JOIN pipeline_specs ps ON ps.project_id = pe.project_id
    AND ps.slug = pr.pipeline_slug
    AND ps.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND pc.run_slug = sqlc.arg('run_slug');

-- name: DeleteExpiredOrganizationReplayCheckpoints :execrows
DELETE FROM pipeline_checkpoint pc
USING project_environments pe, projects p, organizations o
WHERE pc.project_environment_id = pe.id
    AND pe.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND pc.created_at < sqlc.arg('cutoff');

-- name: DeleteExpiredOrganizationPipelineRuns :execrows
DELETE FROM pipeline_runs pr
USING project_environments pe, projects p, organizations o
WHERE pr.project_environment_id = pe.id
    AND pe.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND pr.ended_at IS NOT NULL
    AND pr.ended_at < sqlc.arg('cutoff')
    AND NOT EXISTS (SELECT 1 FROM pipeline_completion_snapshots snapshot
        WHERE snapshot.project_environment_id = pr.project_environment_id
            AND snapshot.root_run_slug = COALESCE(NULLIF(pr.source_root_run_slug, ''), pr.run_slug)
            AND snapshot.completed_at IS NULL)
    AND NOT EXISTS (
        SELECT 1 FROM pipeline_completion_snapshots snapshot
        JOIN pipeline_artifact_deliveries receipt
            ON (receipt.organization_id, receipt.project_environment_id, receipt.id) =
               (snapshot.organization_id, snapshot.project_environment_id, snapshot.artifact_delivery_id)
        WHERE receipt.organization_id = o.id
            AND receipt.project_environment_id = pr.project_environment_id
            AND receipt.producer_attempt_slug = pr.run_slug
    )
    AND NOT EXISTS (
        SELECT 1
        FROM pipeline_run_terminal_obligations obligation
        LEFT JOIN pipeline_run_logical_closures closure
            ON closure.project_environment_id = obligation.project_environment_id
            AND closure.root_run_slug = obligation.root_run_slug
        WHERE obligation.project_environment_id = pr.project_environment_id
            AND obligation.root_run_slug = COALESCE(NULLIF(pr.source_root_run_slug, ''), pr.run_slug)
            AND NOT obligation.excluded
            AND closure.id IS NULL
    );


-- name: ListPendingRunFinalizationsForSystem :many
WITH owners AS (
    SELECT project_environment_id, pipeline_trigger_id, pipeline_slug, fire_slug AS run_slug,
        trigger_revision, scheduled_fire_at AS scheduled_at, ''::text AS retry_attempt_slug,
        ''::text AS receiver_id, ''::text AS delivery_id, 0::integer AS attempt_number,
        false AS delegated_replay,
        EXISTS (
            SELECT 1 FROM pipeline_trigger_delegations standing
            WHERE (standing.pipeline_trigger_id, standing.trigger_revision) =
                (fire.pipeline_trigger_id, fire.trigger_revision)
        ) AS standing_schedule,
        false AS standing_webhook
    FROM pipeline_schedule_fires fire WHERE fire.status = 'running'
    UNION ALL
    SELECT project_environment_id, pipeline_trigger_id, pipeline_slug, run_slug,
        trigger_revision, scheduled_at, attempt_slug, '', '', 0, false,
        retry.source_type = 'schedule' AND EXISTS (
            SELECT 1 FROM pipeline_trigger_delegations standing
            WHERE (standing.pipeline_trigger_id, standing.trigger_revision) =
                (retry.pipeline_trigger_id, retry.trigger_revision)
        ), false
    FROM pipeline_trigger_retry_attempts retry WHERE status = 'running' AND source_type <> 'completion'
    UNION ALL
    SELECT delivery.project_environment_id, delivery.pipeline_trigger_id, delivery.pipeline_slug,
        CASE WHEN delivery.attempt_number = 1 THEN delivery.run_slug
            ELSE delivery.run_slug || '-retry-' || delivery.attempt_number::text END,
        delivery.trigger_revision, COALESCE(delivery.next_retry_at, delivery.received_at), '',
        delivery.receiver_id, delivery.delivery_id, delivery.attempt_number,
        delivery.delegated_replay_job_id IS NOT NULL, false, origin.pipeline_trigger_id IS NOT NULL
    FROM pipeline_webhook_deliveries delivery
    LEFT JOIN pipeline_trigger_delegations origin ON (origin.pipeline_trigger_id, origin.trigger_revision) =
        (delivery.pipeline_trigger_id, delivery.trigger_revision)
    WHERE delivery.encrypted_envelope IS NOT NULL
        AND ((origin.pipeline_trigger_id IS NULL AND delivery.status = 'running' AND delivery.envelope_expires_at > NOW()) OR
            (origin.pipeline_trigger_id IS NOT NULL AND delivery.delegated_replay_job_id IS NULL
                AND delivery.status IN ('accepted', 'running')
                AND NOT EXISTS (
                    SELECT 1 FROM river_job active WHERE active.id = delivery.delegated_finalization_job_id
                        AND active.state NOT IN ('completed', 'cancelled', 'discarded')
                ) AND EXISTS (
                    SELECT 1 FROM pipeline_runs run
                    JOIN river_job job ON job.id = run.worker_job_id
                    WHERE (run.source_webhook_delivery_id, run.project_environment_id, run.project_id, run.pipeline_slug) =
                        (delivery.id, delivery.project_environment_id, delivery.project_id, delivery.pipeline_slug)
                        AND (run.source_root_run_slug, run.source_attempt_number) = (delivery.run_slug, delivery.attempt_number)
                        AND run.source_type = 'webhook' AND run.status IN ('succeeded', 'failed', 'canceled')
                        AND job.kind = 'pipeline_webhook_delivery' AND job.queue = 'pipeline_webhook_standing'
                        AND job.state IN ('completed', 'cancelled', 'discarded')
                        AND job.args @> jsonb_build_object('receiver_id', delivery.receiver_id,
                            'delivery_id', delivery.delivery_id, 'run_attempt', delivery.attempt_number, 'standing', true)
                        AND COALESCE(job.args->'delegated', 'false'::jsonb) = 'false'::jsonb
                        AND COALESCE(job.args->'finalize_only', 'false'::jsonb) = 'false'::jsonb
                        AND COALESCE(job.args->'cleanup', 'false'::jsonb) = 'false'::jsonb
                ))
        )
)
SELECT o.slug AS org_slug, p.slug AS project_slug, e.slug AS environment_slug,
    pt.slug AS trigger_slug, owners.trigger_revision, owners.scheduled_at,
    owners.retry_attempt_slug, owners.receiver_id, owners.delivery_id, owners.attempt_number, owners.delegated_replay,
    owners.standing_webhook
FROM owners
JOIN pipeline_run_terminal_obligations obligation
    ON obligation.project_environment_id = owners.project_environment_id
    AND obligation.attempt_run_slug = owners.run_slug
JOIN project_environments pe ON pe.id = owners.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id AND o.id = obligation.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_triggers pt ON pt.id = owners.pipeline_trigger_id AND pt.project_environment_id = pe.id
JOIN pipeline_specs ps ON ps.project_id = p.id AND ps.slug = owners.pipeline_slug
    AND (ps.deleted_at IS NULL OR owners.standing_webhook)
WHERE ((pe.deleted_at IS NULL AND e.deleted_at IS NULL) OR owners.standing_webhook)
    AND (
        (NOT obligation.outcome_uncertain AND (NOT obligation.excluded OR obligation.exclusion_reason = 'canceled'))
        OR (((owners.standing_schedule AND obligation.source_type = 'schedule')
            OR (owners.standing_webhook AND obligation.source_type = 'webhook')) AND obligation.outcome_uncertain
            AND ((obligation.attempt_status = 'failed' AND NOT obligation.excluded)
                OR (obligation.attempt_status = 'canceled' AND obligation.excluded AND obligation.exclusion_reason = 'canceled')))
    )
ORDER BY obligation.id
LIMIT 100;

-- name: ReconcilePipelineRunFinalizationsForSystem :exec
WITH eligible AS (
    SELECT obligation.*,
        COALESCE(retry.decision_reason, delivery.decision_reason) AS reason
    FROM pipeline_run_terminal_obligations obligation
    LEFT JOIN pipeline_trigger_retry_attempts retry
        ON retry.project_environment_id = obligation.project_environment_id
        AND retry.root_run_slug = obligation.root_run_slug
        AND retry.retry_of_run_slug = obligation.attempt_run_slug
        AND retry.status IN ('skipped', 'exhausted')
    LEFT JOIN pipeline_runs run
        ON run.project_environment_id = obligation.project_environment_id
        AND run.run_slug = obligation.attempt_run_slug
    LEFT JOIN pipeline_webhook_deliveries delivery
        ON delivery.id = run.source_webhook_delivery_id
        AND delivery.project_environment_id = obligation.project_environment_id
        -- An old queue entry can outlive its intake. Only that specific
        -- refusal closes the previous admitted attempt of the same delivery.
        AND CASE WHEN delivery.decision_reason = 'queued_run_slug_reserved' THEN
                delivery.attempt_number > 1
                AND delivery.attempt_number - 1 = run.source_attempt_number
                AND delivery.run_slug = obligation.root_run_slug
                AND run.source_type = 'webhook'
                AND run.pipeline_slug = delivery.pipeline_slug
            ELSE delivery.attempt_number = run.source_attempt_number END
        AND delivery.status = 'failed'
        AND delivery.decision_reason IS DISTINCT FROM 'retryable_failure_kind'
    WHERE obligation.resolved_at IS NULL AND NOT obligation.excluded AND NOT obligation.outcome_uncertain
        AND obligation.next_evaluation_at <= clock_timestamp()
        AND (obligation.attempt_status = 'succeeded'
            OR (obligation.attempt_status = 'failed' AND
                (obligation.source_type IN ('manual', 'api') OR retry.id IS NOT NULL OR delivery.id IS NOT NULL)))
        AND NOT EXISTS (
            SELECT 1 FROM pipeline_run_logical_closures closure
            WHERE closure.project_environment_id = obligation.project_environment_id
                AND closure.root_run_slug = obligation.root_run_slug
        )
    ORDER BY obligation.next_evaluation_at, obligation.id
    LIMIT 100
), locked AS MATERIALIZED (
    SELECT eligible.*, pg_advisory_xact_lock(hashtextextended(
        project_environment_id::text || ':' || root_run_slug, 0))
    FROM eligible
)
INSERT INTO pipeline_run_logical_closures (
    organization_id, project_environment_id, root_run_slug,
    final_attempt_run_slug, status, decision_reason
)
SELECT organization_id, project_environment_id, root_run_slug,
    attempt_run_slug, attempt_status, COALESCE(reason,
        CASE WHEN attempt_status = 'succeeded' THEN 'succeeded'
            WHEN source_type IN ('manual', 'api') THEN 'no_automatic_retry' ELSE 'final_retry_decision' END)
FROM locked
ON CONFLICT (project_environment_id, root_run_slug) DO NOTHING;

-- name: GetCurrentIncrementalCheckpoint :one
SELECT pic.*
FROM pipeline_incremental_checkpoints pic
JOIN projects p ON p.id = pic.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN project_environments pe ON pe.id = pic.project_environment_id
    AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id
JOIN pipeline_specs ps ON ps.project_id = pic.project_id
    AND ps.slug = pic.pipeline_slug
    AND ps.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pic.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pic.source_step_slug = sqlc.arg('source_step_slug')
    AND pic.checkpoint_namespace = sqlc.arg('checkpoint_namespace')
    AND pic.operation_identity = sqlc.arg('operation_identity')
    AND pic.commit_status = 'committed'
    AND pic.superseded_at IS NULL
    AND pic.expired_at IS NULL
ORDER BY pic.committed_at DESC, pic.created_at DESC, pic.id DESC
LIMIT 1;

-- name: EnsureIncrementalCheckpointCommitLock :exec
WITH target AS (
    SELECT
        p.id AS project_id,
        pe.id AS project_environment_id
    FROM projects p
    JOIN organizations o ON o.id = p.organization_id
    JOIN project_environments pe ON pe.project_id = p.id
    JOIN environments e ON e.id = pe.environment_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
)
INSERT INTO pipeline_incremental_checkpoint_locks (
    project_id,
    project_environment_id,
    pipeline_slug,
    source_step_slug,
    checkpoint_namespace,
    operation_identity
)
SELECT
    target.project_id,
    target.project_environment_id,
    sqlc.arg('pipeline_slug'),
    sqlc.arg('source_step_slug'),
    sqlc.arg('checkpoint_namespace'),
    sqlc.arg('operation_identity')
FROM target
ON CONFLICT (
    project_environment_id,
    pipeline_slug,
    source_step_slug,
    checkpoint_namespace,
    operation_identity
) DO NOTHING;

-- name: LockIncrementalCheckpointCommit :one
SELECT lock_row.id
FROM pipeline_incremental_checkpoint_locks lock_row
JOIN projects p ON p.id = lock_row.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN project_environments pe ON pe.id = lock_row.project_environment_id
    AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id
WHERE lock_row.pipeline_slug = sqlc.arg('pipeline_slug')
    AND lock_row.source_step_slug = sqlc.arg('source_step_slug')
    AND lock_row.checkpoint_namespace = sqlc.arg('checkpoint_namespace')
    AND lock_row.operation_identity = sqlc.arg('operation_identity')
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
FOR UPDATE OF lock_row;

-- name: SupersedeCurrentIncrementalCheckpoint :exec
UPDATE pipeline_incremental_checkpoints pic
SET commit_status = 'superseded',
    superseded_at = sqlc.arg('superseded_at')
FROM projects p, organizations o, project_environments pe, environments e, pipeline_specs ps
WHERE pic.project_id = p.id
    AND p.organization_id = o.id
    AND pic.project_environment_id = pe.id
    AND pe.project_id = p.id
    AND pe.environment_id = e.id
    AND ps.project_id = pic.project_id
    AND ps.slug = pic.pipeline_slug
    AND ps.deleted_at IS NULL
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pic.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pic.source_step_slug = sqlc.arg('source_step_slug')
    AND pic.checkpoint_namespace = sqlc.arg('checkpoint_namespace')
    AND pic.operation_identity = sqlc.arg('operation_identity')
    AND pic.commit_status = 'committed'
    AND pic.superseded_at IS NULL
    AND pic.expired_at IS NULL;

-- name: InsertCommittedIncrementalCheckpoint :one
WITH target AS (
    SELECT
        p.id AS project_id,
        pe.id AS project_environment_id
    FROM projects p
    JOIN organizations o ON p.organization_id = o.id
    JOIN project_environments pe ON pe.project_id = p.id
    JOIN environments e ON e.id = pe.environment_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
),
version_row AS (
    SELECT pv.id AS pipeline_version_id
    FROM pipeline_versions pv
    JOIN target ON target.project_id = pv.project_id
    JOIN pipeline_specs ps ON ps.project_id = pv.project_id
        AND ps.slug = pv.pipeline_slug
        AND ps.deleted_at IS NULL
    WHERE pv.id = sqlc.arg('pipeline_version_id')
        AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
)
INSERT INTO pipeline_incremental_checkpoints (
    project_id,
    project_environment_id,
    pipeline_slug,
    pipeline_version_id,
    source_step_slug,
    checkpoint_namespace,
    checkpoint_kind,
    data_source_slug,
    operation_type,
    operation_ref,
    operation_inline_hash,
    operation_identity,
    observed_lower_bound,
    observed_upper_bound,
    display_metadata,
    commit_status,
    observed_run_slug,
    committing_run_slug,
    observed_at,
    committed_at
)
SELECT
    target.project_id,
    target.project_environment_id,
    sqlc.arg('pipeline_slug'),
    version_row.pipeline_version_id,
    sqlc.arg('source_step_slug'),
    sqlc.arg('checkpoint_namespace'),
    sqlc.arg('checkpoint_kind'),
    sqlc.arg('data_source_slug'),
    sqlc.arg('operation_type'),
    sqlc.narg('operation_ref'),
    sqlc.narg('operation_inline_hash'),
    sqlc.arg('operation_identity'),
    sqlc.arg('observed_lower_bound')::jsonb,
    sqlc.arg('observed_upper_bound')::jsonb,
    sqlc.arg('display_metadata')::jsonb,
    'committed',
    sqlc.arg('observed_run_slug'),
    sqlc.arg('committing_run_slug'),
    sqlc.arg('observed_at'),
    sqlc.arg('committed_at')
FROM target, version_row
RETURNING *;

-- name: BootstrapIncrementalCheckpoint :one
WITH target AS (
    SELECT
        p.id AS project_id,
        pe.id AS project_environment_id
    FROM projects p
    JOIN organizations o ON p.organization_id = o.id
    JOIN project_environments pe ON pe.project_id = p.id
    JOIN environments e ON e.id = pe.environment_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
),
version_row AS (
    SELECT pv.id AS pipeline_version_id
    FROM pipeline_versions pv
    JOIN target ON target.project_id = pv.project_id
    JOIN pipeline_specs ps ON ps.project_id = pv.project_id
        AND ps.slug = pv.pipeline_slug
        AND ps.deleted_at IS NULL
    WHERE pv.id = sqlc.arg('pipeline_version_id')
        AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
)
INSERT INTO pipeline_incremental_checkpoints (
    project_id,
    project_environment_id,
    pipeline_slug,
    pipeline_version_id,
    source_step_slug,
    checkpoint_namespace,
    checkpoint_kind,
    data_source_slug,
    operation_type,
    operation_ref,
    operation_inline_hash,
    operation_identity,
    observed_lower_bound,
    observed_upper_bound,
    display_metadata,
    commit_status,
    observed_run_slug,
    committing_run_slug,
    observed_at,
    committed_at
)
SELECT
    target.project_id,
    target.project_environment_id,
    sqlc.arg('pipeline_slug'),
    version_row.pipeline_version_id,
    sqlc.arg('source_step_slug'),
    sqlc.arg('checkpoint_namespace'),
    sqlc.arg('checkpoint_kind'),
    sqlc.arg('data_source_slug'),
    sqlc.arg('operation_type'),
    sqlc.narg('operation_ref'),
    sqlc.narg('operation_inline_hash'),
    sqlc.arg('operation_identity'),
    sqlc.arg('observed_lower_bound')::jsonb,
    sqlc.arg('observed_upper_bound')::jsonb,
    sqlc.arg('display_metadata')::jsonb,
    'committed',
    sqlc.arg('observed_run_slug'),
    sqlc.arg('committing_run_slug'),
    sqlc.arg('observed_at'),
    sqlc.arg('committed_at')
FROM target, version_row
ON CONFLICT (
    project_environment_id,
    pipeline_slug,
    source_step_slug,
    checkpoint_namespace,
    operation_identity
) WHERE commit_status = 'committed'
    AND superseded_at IS NULL
    AND expired_at IS NULL
DO NOTHING
RETURNING *;

-- name: InsertBlockedIncrementalCheckpoint :one
WITH target AS (
    SELECT
        p.id AS project_id,
        pe.id AS project_environment_id
    FROM projects p
    JOIN organizations o ON p.organization_id = o.id
    JOIN project_environments pe ON pe.project_id = p.id
    JOIN environments e ON e.id = pe.environment_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
),
version_row AS (
    SELECT pv.id AS pipeline_version_id
    FROM pipeline_versions pv
    JOIN target ON target.project_id = pv.project_id
    JOIN pipeline_specs ps ON ps.project_id = pv.project_id
        AND ps.slug = pv.pipeline_slug
        AND ps.deleted_at IS NULL
    WHERE pv.id = sqlc.arg('pipeline_version_id')
        AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
)
INSERT INTO pipeline_incremental_checkpoints (
    project_id,
    project_environment_id,
    pipeline_slug,
    pipeline_version_id,
    source_step_slug,
    checkpoint_namespace,
    checkpoint_kind,
    data_source_slug,
    operation_type,
    operation_ref,
    operation_inline_hash,
    operation_identity,
    observed_lower_bound,
    observed_upper_bound,
    display_metadata,
    commit_status,
    observed_run_slug,
    blocked_reason,
    observed_at,
    blocked_at
)
SELECT
    target.project_id,
    target.project_environment_id,
    sqlc.arg('pipeline_slug'),
    version_row.pipeline_version_id,
    sqlc.arg('source_step_slug'),
    sqlc.arg('checkpoint_namespace'),
    sqlc.arg('checkpoint_kind'),
    sqlc.arg('data_source_slug'),
    sqlc.arg('operation_type'),
    sqlc.narg('operation_ref'),
    sqlc.narg('operation_inline_hash'),
    sqlc.arg('operation_identity'),
    sqlc.arg('observed_lower_bound')::jsonb,
    sqlc.arg('observed_upper_bound')::jsonb,
    sqlc.arg('display_metadata')::jsonb,
    'blocked',
    sqlc.arg('observed_run_slug'),
    sqlc.arg('blocked_reason'),
    sqlc.arg('observed_at'),
    sqlc.arg('blocked_at')
FROM target, version_row
RETURNING *;

-- name: GetRunTimeline :one
-- Historical reads intentionally do not filter environments.deleted_at.
-- Deleting an environment catalog row must not hide persisted diagnostics.
SELECT timeline
FROM pipeline_runs pr
JOIN project_environments pe ON pr.project_environment_id = pe.id
JOIN projects p ON pe.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
JOIN environments e ON pe.environment_id = e.id
JOIN pipeline_specs ps ON ps.project_id = pe.project_id
    AND ps.slug = pr.pipeline_slug
    AND ps.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND pr.run_slug = sqlc.arg('run_slug')
LIMIT 1;
-- name: UpsertPipelineReference :one
WITH project_row AS (
    SELECT p.id AS project_id
    FROM projects p
    JOIN organizations o ON p.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
)
INSERT INTO pipeline_references (
    project_id,
    slug,
    name,
    updated_at
)
SELECT
    project_id,
    sqlc.arg('slug'),
    sqlc.arg('name'),
    NOW()
FROM project_row
ON CONFLICT (project_id, slug)
DO UPDATE SET
    name = EXCLUDED.name,
    updated_at = NOW()
RETURNING *;

-- name: FindPipelineReferenceBySlug :one
SELECT pr.*
FROM pipeline_references pr
JOIN projects p ON pr.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pr.slug = sqlc.arg('slug');

-- name: ListPipelineReferencesByProject :many
SELECT pr.*
FROM pipeline_references pr
JOIN projects p ON pr.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
ORDER BY pr.created_at DESC;

-- name: DeletePipelineReference :execresult
DELETE FROM pipeline_references pr
USING projects p, organizations o
WHERE pr.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pr.slug = sqlc.arg('slug');

-- name: SetPipelineReferenceHasDraft :execresult
UPDATE pipeline_references pr
SET has_draft = sqlc.arg('has_draft')
FROM projects p, organizations o
WHERE pr.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pr.slug = sqlc.arg('pipeline_slug');

-- name: UpsertPipelineDraft :one
WITH project_row AS (
    SELECT p.id AS project_id, p.organization_id
    FROM projects p
    JOIN organizations o ON p.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
),
version_row AS (
    SELECT pv.id
    FROM pipeline_versions pv
    JOIN project_row p ON pv.project_id = p.project_id
    WHERE pv.id = sqlc.narg('based_on_version_id')
        AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
)
INSERT INTO pipeline_drafts (
    organization_id,
    project_id,
    pipeline_slug,
    member_id,
    based_on_version_id,
    spec_jsonb,
    draft_state,
    updated_at
)
SELECT
    p.organization_id,
    p.project_id,
    sqlc.arg('pipeline_slug'),
    (
        SELECT om.id
        FROM organization_members om
        JOIN users u ON om.user_id = u.id
        WHERE om.organization_id = p.organization_id
            AND u.slug = sqlc.arg('member_slug')
    ),
    CASE
        WHEN sqlc.narg('based_on_version_id')::bigint IS NULL THEN NULL
        ELSE (SELECT id FROM version_row)
    END,
    sqlc.arg('spec_jsonb'),
    sqlc.arg('draft_state'),
    NOW()
FROM project_row p
JOIN pipeline_specs ps ON ps.project_id = p.project_id
    AND ps.slug = sqlc.arg('pipeline_slug')
    AND ps.deleted_at IS NULL
WHERE sqlc.narg('based_on_version_id')::bigint IS NULL
    OR EXISTS (SELECT 1 FROM version_row)
ON CONFLICT (project_id, pipeline_slug, member_id)
DO UPDATE SET
    based_on_version_id = EXCLUDED.based_on_version_id,
    spec_jsonb = EXCLUDED.spec_jsonb,
    draft_state = EXCLUDED.draft_state,
    failed_at = NULL,
    failure_code = NULL,
    failure_message = NULL,
    updated_at = NOW()
RETURNING *;

-- name: FindPipelineDraftBySlug :one
SELECT pd.*, pv.spec_hash AS based_on_spec_hash, ps.current_version_id
FROM pipeline_drafts pd
JOIN projects p ON pd.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
JOIN pipeline_specs ps ON ps.slug = pd.pipeline_slug
    AND ps.project_id = pd.project_id
    AND ps.deleted_at IS NULL
LEFT JOIN pipeline_versions pv ON pv.id = pd.based_on_version_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pd.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pd.member_id = (
        SELECT om.id
        FROM organization_members om
        JOIN users u ON om.user_id = u.id
        WHERE om.organization_id = p.organization_id
            AND u.slug = sqlc.arg('member_slug')
    );

-- name: FindAnyPipelineDraftBySlug :one
SELECT pd.*, pv.spec_hash AS based_on_spec_hash, ps.current_version_id
FROM pipeline_drafts pd
JOIN projects p ON pd.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
JOIN pipeline_specs ps ON ps.slug = pd.pipeline_slug
    AND ps.project_id = pd.project_id
    AND ps.deleted_at IS NULL
LEFT JOIN pipeline_versions pv ON pv.id = pd.based_on_version_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pd.pipeline_slug = sqlc.arg('pipeline_slug')
ORDER BY pd.updated_at DESC
LIMIT 1;

-- name: FindPipelineProposalAuthority :one
SELECT id, publication_mode, provider_host, provider_account_id, provider_repository_id, provider_credential_id,
    executing_principal_id, executing_principal_display, authority_source, git_configuration,
    git_repository, git_base_branch, git_data_source_slug, git_credential_slug, git_credential_updated_at,
    encode(proposal_authority_digest(a), 'hex')::text AS authority_digest
FROM active_pipeline_proposal_authorities a
WHERE org_slug = sqlc.arg('org_slug') AND project_slug = sqlc.arg('project_slug');

-- name: QueuePipelineDraftPublish :execresult
UPDATE pipeline_drafts pd
SET
    draft_state = sqlc.arg('draft_state'),
    base_ref = sqlc.narg('base_ref'),
    base_commit_sha = sqlc.narg('base_commit_sha'),
    branch_name = sqlc.arg('branch_name'),
    publish_attempt_id = sqlc.arg('publish_attempt_id'),
    proposal_authority_id = sqlc.arg('proposal_authority_id'),
    publication_mode = sqlc.arg('publication_mode'),
    provider_host = sqlc.arg('provider_host'),
    provider_account_id = sqlc.arg('provider_account_id'),
    provider_repository_id = sqlc.arg('provider_repository_id'),
    provider_credential_id = sqlc.arg('provider_credential_id'),
    executing_principal_id = sqlc.arg('executing_principal_id'),
    executing_principal_display = sqlc.arg('executing_principal_display'),
    authority_source = sqlc.arg('authority_source'),
    queued_at = NOW(),
    failed_at = NULL,
    failure_code = NULL,
    failure_message = NULL,
    updated_at = NOW()
FROM projects p, organizations o
WHERE pd.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pd.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pd.member_id = (
        SELECT om.id
        FROM organization_members om
        JOIN users u ON om.user_id = u.id
        WHERE om.organization_id = p.organization_id
            AND u.slug = sqlc.arg('member_slug')
    );

-- name: CompletePipelineDraftPublish :one
WITH target AS (
    SELECT pd.id, pd.publish_attempt_id
    FROM pipeline_drafts pd
    JOIN projects p ON pd.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND pd.pipeline_slug = sqlc.arg('pipeline_slug')
        AND pd.member_id = (
            SELECT om.id
            FROM organization_members om
            JOIN users u ON om.user_id = u.id
            WHERE om.organization_id = p.organization_id
                AND u.slug = sqlc.arg('member_slug')
        )
), updated AS (
UPDATE pipeline_drafts pd
SET
    draft_state = sqlc.arg('draft_state'),
    branch_name = sqlc.arg('branch_name'),
    branch_head_sha = sqlc.narg('branch_head_sha'),
    proposal_provider = sqlc.arg('proposal_provider'),
    proposal_id = sqlc.arg('proposal_id'),
    proposal_url = sqlc.arg('proposal_url'),
    proposal_state = sqlc.arg('proposal_state'),
    last_proposed_draft_hash = sqlc.arg('last_proposed_draft_hash'),
    proposal_updated_at = NOW(),
    failed_at = NULL,
    failure_code = NULL,
    failure_message = NULL,
    updated_at = NOW()
FROM target
WHERE pd.id = target.id
    AND target.publish_attempt_id = sqlc.arg('publish_attempt_id')
RETURNING pd.id
)
SELECT EXISTS(SELECT 1 FROM target) AS draft_exists,
       EXISTS(SELECT 1 FROM updated) AS updated;

-- name: FailPipelineDraftPublish :execresult
UPDATE pipeline_drafts pd
SET
    draft_state = sqlc.arg('draft_state'),
    failure_code = sqlc.narg('failure_code'),
    failure_message = sqlc.narg('failure_message'),
    failed_at = NOW(),
    updated_at = NOW()
FROM projects p, organizations o
WHERE pd.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pd.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pd.publish_attempt_id = sqlc.arg('publish_attempt_id')
    AND pd.draft_state = 'publish_queued'
    AND pd.member_id = (
        SELECT om.id
        FROM organization_members om
        JOIN users u ON om.user_id = u.id
        WHERE om.organization_id = p.organization_id
            AND u.slug = sqlc.arg('member_slug')
    );

-- name: QueuePipelineDraftProposalRefresh :execresult
UPDATE pipeline_drafts pd
SET refresh_attempt_id = sqlc.arg('refresh_attempt_id'),
    failure_code = NULL,
    failure_message = NULL,
    failed_at = NULL,
    updated_at = NOW()
FROM projects p, organizations o
WHERE pd.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pd.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pd.proposal_id = sqlc.arg('proposal_id')
    AND pd.member_id = (
        SELECT om.id
        FROM organization_members om
        JOIN users u ON om.user_id = u.id
        WHERE om.organization_id = p.organization_id
            AND u.slug = sqlc.arg('member_slug')
    );

-- name: RefreshPipelineDraftProposal :one
WITH target AS (
    SELECT pd.id
    FROM pipeline_drafts pd
    JOIN projects p ON pd.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND pd.pipeline_slug = sqlc.arg('pipeline_slug')
        AND pd.member_id = (
            SELECT om.id
            FROM organization_members om
            JOIN users u ON om.user_id = u.id
            WHERE om.organization_id = p.organization_id
                AND u.slug = sqlc.arg('member_slug')
        )
), updated AS (
UPDATE pipeline_drafts pd
SET
    draft_state = sqlc.arg('draft_state'),
    refresh_attempt_id = CASE WHEN sqlc.arg('consume_attempt')::boolean THEN NULL ELSE pd.refresh_attempt_id END,
    failed_at = NULL,
    failure_code = NULL,
    failure_message = NULL,
    branch_name = sqlc.arg('branch_name'),
    branch_head_sha = sqlc.narg('branch_head_sha'),
    proposal_provider = sqlc.arg('proposal_provider'),
    proposal_url = sqlc.arg('proposal_url'),
    proposal_state = sqlc.arg('proposal_state'),
    proposal_updated_at = NOW(),
    updated_at = NOW()
FROM target
WHERE pd.id = target.id
    AND pd.proposal_id = sqlc.arg('proposal_id')
    AND pd.refresh_attempt_id = sqlc.arg('refresh_attempt_id')
RETURNING pd.id
)
SELECT EXISTS(SELECT 1 FROM target) AS draft_exists,
       EXISTS(SELECT 1 FROM updated) AS updated;

-- name: FailPipelineDraftProposalRefresh :one
WITH target AS (
    SELECT pd.id
    FROM pipeline_drafts pd
    JOIN projects p ON pd.project_id = p.id
    JOIN organizations o ON p.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND pd.pipeline_slug = sqlc.arg('pipeline_slug')
        AND pd.member_id = (
            SELECT om.id
            FROM organization_members om
            JOIN users u ON om.user_id = u.id
            WHERE om.organization_id = p.organization_id
                AND u.slug = sqlc.arg('member_slug')
        )
), updated AS (
UPDATE pipeline_drafts pd
SET refresh_attempt_id = CASE WHEN sqlc.arg('consume_attempt')::boolean THEN NULL ELSE pd.refresh_attempt_id END,
    failure_code = sqlc.arg('failure_code'),
    failure_message = sqlc.arg('failure_message'),
    failed_at = NOW(),
    updated_at = NOW()
FROM target
WHERE pd.id = target.id
    AND pd.proposal_id = sqlc.arg('proposal_id')
    AND pd.refresh_attempt_id = sqlc.arg('refresh_attempt_id')
RETURNING pd.id
)
SELECT EXISTS(SELECT 1 FROM target) AS draft_exists,
       EXISTS(SELECT 1 FROM updated) AS updated;

-- name: DeletePipelineDraft :execresult
DELETE FROM pipeline_drafts pd
USING projects p, organizations o
WHERE pd.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pd.pipeline_slug = sqlc.arg('pipeline_slug')
    AND EXISTS (
        SELECT 1
        FROM pipeline_specs ps
        WHERE ps.project_id = pd.project_id
            AND ps.slug = pd.pipeline_slug
            AND ps.deleted_at IS NULL
    )
    AND pd.member_id = (
        SELECT om.id
        FROM organization_members om
        JOIN users u ON om.user_id = u.id
        WHERE om.organization_id = p.organization_id
            AND u.slug = sqlc.arg('member_slug')
    );

-- name: UpsertPipelineSpec :one
WITH project_row AS (
    SELECT p.id AS project_id, p.organization_id
    FROM projects p
    JOIN organizations o ON p.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
),
upserted AS (
    INSERT INTO pipeline_specs (
        project_id,
        slug,
        name,
        spec_jsonb,
        spec_hash,
        sync_status,
        source_path,
        source_ref,
        last_applied_commit,
        updated_at
    )
    SELECT
        project_row.project_id,
        sqlc.arg('slug'),
        sqlc.arg('name'),
        sqlc.arg('spec_jsonb'),
        sqlc.arg('spec_hash'),
        sqlc.arg('sync_status'),
        sqlc.arg('source_path'),
        sqlc.arg('source_ref'),
        sqlc.arg('last_applied_commit'),
        NOW()
    FROM project_row
    ON CONFLICT (project_id, slug)
    DO UPDATE SET
        name = EXCLUDED.name,
        spec_jsonb = EXCLUDED.spec_jsonb,
        spec_hash = EXCLUDED.spec_hash,
        sync_status = EXCLUDED.sync_status,
        source_path = EXCLUDED.source_path,
        source_ref = EXCLUDED.source_ref,
        last_applied_commit = EXCLUDED.last_applied_commit,
        updated_at = NOW()
    WHERE pipeline_specs.deleted_at IS NULL
    RETURNING *
)
SELECT * FROM upserted;

-- name: FindPipelineSpecBySlug :one
SELECT ps.*, pv.spec_hash AS current_version_spec_hash,
    EXISTS (SELECT 1 FROM pipeline_drafts pd
            WHERE pd.project_id = ps.project_id AND pd.pipeline_slug = ps.slug) AS has_pending_spec
FROM pipeline_specs ps
JOIN projects p ON ps.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
LEFT JOIN pipeline_versions pv ON pv.id = ps.current_version_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND ps.slug = sqlc.arg('slug')
    AND ps.deleted_at IS NULL;

-- name: FindPipelineSpecBySlugForUpdate :one
SELECT ps.*, pv.spec_hash AS current_version_spec_hash,
    EXISTS (SELECT 1 FROM pipeline_drafts pd
            WHERE pd.project_id = ps.project_id AND pd.pipeline_slug = ps.slug) AS has_pending_spec
FROM pipeline_specs ps
JOIN projects p ON ps.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
LEFT JOIN pipeline_versions pv ON pv.id = ps.current_version_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND ps.slug = sqlc.arg('slug')
    AND ps.deleted_at IS NULL
FOR UPDATE OF ps;

-- name: ListPipelineSpecsByProject :many
SELECT ps.*, pv.spec_hash AS current_version_spec_hash
FROM pipeline_specs ps
JOIN projects p ON ps.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
LEFT JOIN pipeline_versions pv ON pv.id = ps.current_version_id
WHERE
    o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND ps.deleted_at IS NULL
    AND (
        sqlc.narg('cursor_slug')::text IS NULL
        OR (
            (
                COALESCE(NULLIF(sqlc.arg('order_dir')::text, ''), 'desc') = 'asc'
                AND (ps.created_at, ps.slug) > (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
            OR (
                COALESCE(NULLIF(sqlc.arg('order_dir')::text, ''), 'desc') = 'desc'
                AND (ps.created_at, ps.slug) < (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN COALESCE(NULLIF(sqlc.arg('order_dir')::text, ''), 'desc') = 'asc' THEN ps.created_at
    END ASC,
    CASE
        WHEN COALESCE(NULLIF(sqlc.arg('order_dir')::text, ''), 'desc') = 'desc' THEN ps.created_at
    END DESC,
    CASE
        WHEN COALESCE(NULLIF(sqlc.arg('order_dir')::text, ''), 'desc') = 'asc' THEN ps.slug
    END ASC,
    CASE
        WHEN COALESCE(NULLIF(sqlc.arg('order_dir')::text, ''), 'desc') = 'desc' THEN ps.slug
    END DESC
LIMIT CASE
    WHEN sqlc.arg('limit_count')::bigint > 0 THEN sqlc.arg('limit_count')::bigint
    ELSE NULL
END;

-- name: DeletePipelineSpec :execresult
UPDATE pipeline_specs ps
SET
    deleted_at = NOW(),
    deleted_by = (
        SELECT om.id
        FROM organization_members om
        JOIN users u ON om.user_id = u.id
        WHERE om.organization_id = p.organization_id
            AND u.slug = sqlc.arg('deleted_by_slug')
    ),
    delete_reason = sqlc.narg('delete_reason'),
    updated_at = NOW()
FROM projects p, organizations o
WHERE ps.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND ps.slug = sqlc.arg('slug')
    AND ps.deleted_at IS NULL;

-- name: RestorePipelineSpec :execresult
UPDATE pipeline_specs ps
SET
    deleted_at = NULL,
    deleted_by = NULL,
    delete_reason = NULL,
    updated_at = NOW()
FROM projects p, organizations o
WHERE ps.project_id = p.id
    AND p.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND ps.slug = sqlc.arg('slug');

-- name: FindPipelineSpecDeletedAtForUpdate :one
SELECT ps.deleted_at
FROM pipeline_specs ps
JOIN projects p ON ps.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND ps.slug = sqlc.arg('slug')
FOR UPDATE OF ps;

-- name: CreatePipelineVersion :one
WITH project_row AS (
    SELECT p.id AS project_id
    FROM projects p
    JOIN organizations o ON p.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
)
INSERT INTO pipeline_versions (
    project_id,
    pipeline_slug,
    git_commit_sha,
    source_path,
    spec_jsonb,
    spec_hash,
    resolved_contracts
)
SELECT
    project_id,
    sqlc.arg('pipeline_slug'),
    sqlc.narg('git_commit_sha'),
    sqlc.narg('source_path'),
    sqlc.arg('spec_jsonb'),
    sqlc.arg('spec_hash'),
    sqlc.arg('resolved_contracts')
FROM project_row
RETURNING *;

-- name: FindPipelineVersionByCommitSHA :one
SELECT pv.*
FROM pipeline_versions pv
JOIN projects p ON pv.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = pv.project_id
    AND ps.slug = pv.pipeline_slug
    AND ps.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pv.git_commit_sha = sqlc.arg('git_commit_sha');

-- name: FindPipelineVersionBySpecHash :one
SELECT pv.*
FROM pipeline_versions pv
JOIN projects p ON pv.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = pv.project_id
    AND ps.slug = pv.pipeline_slug
    AND ps.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pv.spec_hash = sqlc.arg('spec_hash');

-- name: FindPipelineVersionsBySpecHashPrefix :many
SELECT pv.*
FROM pipeline_versions pv
JOIN projects p ON pv.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = pv.project_id
    AND ps.slug = pv.pipeline_slug
    AND ps.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
    AND left(pv.spec_hash, length(sqlc.arg('spec_hash_prefix'))) = sqlc.arg('spec_hash_prefix')
ORDER BY pv.created_at DESC, pv.id DESC
LIMIT 2;

-- name: ListPipelineVersionsByPipeline :many
SELECT pv.*
FROM pipeline_versions pv
JOIN projects p ON pv.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = pv.project_id
    AND ps.slug = pv.pipeline_slug
    AND ps.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
    AND (
        sqlc.narg('cursor_created_at')::timestamptz IS NULL
        OR (NOT sqlc.arg('backward')::boolean AND (pv.created_at, pv.id) <
            (sqlc.narg('cursor_created_at')::timestamptz, sqlc.narg('cursor_version_id')::bigint))
        OR (sqlc.arg('backward')::boolean AND (pv.created_at, pv.id) >
            (sqlc.narg('cursor_created_at')::timestamptz, sqlc.narg('cursor_version_id')::bigint))
    )
ORDER BY
    CASE WHEN NOT sqlc.arg('backward')::boolean THEN pv.created_at END DESC,
    CASE WHEN NOT sqlc.arg('backward')::boolean THEN pv.id END DESC,
    CASE WHEN sqlc.arg('backward')::boolean THEN pv.created_at END ASC,
    CASE WHEN sqlc.arg('backward')::boolean THEN pv.id END ASC
LIMIT sqlc.narg('page_limit')::bigint;

-- name: FindPipelineVersionByID :one
SELECT pv.*
FROM pipeline_versions pv
JOIN projects p ON pv.project_id = p.id
JOIN organizations o ON p.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = pv.project_id
    AND ps.slug = pv.pipeline_slug
    AND ps.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pv.id = sqlc.arg('version_id');

-- name: SetCurrentPipelineVersion :execresult
WITH project_row AS (
    SELECT p.id AS project_id
    FROM projects p
    JOIN organizations o ON p.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
),
version_row AS (
    SELECT pv.id
    FROM pipeline_versions pv
    JOIN project_row p ON pv.project_id = p.project_id
    WHERE pv.id = sqlc.arg('version_id')
        AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
),
ref_update AS (
    UPDATE pipeline_references
    SET current_version_id = (SELECT id FROM version_row)
    WHERE project_id = (SELECT project_id FROM project_row)
        AND slug = sqlc.arg('pipeline_slug')
        AND EXISTS (SELECT 1 FROM version_row)
    RETURNING 1
)
UPDATE pipeline_specs
SET current_version_id = (SELECT id FROM version_row)
WHERE project_id = (SELECT project_id FROM project_row)
    AND slug = sqlc.arg('pipeline_slug')
    AND EXISTS (SELECT 1 FROM version_row);

-- name: UpsertPipelineDeployment :one
WITH target_project_environment AS (
    SELECT
        pe.id AS project_environment_id,
        p.id AS project_id,
        p.slug AS project_slug,
        e.slug AS environment_slug
    FROM project_environments pe
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
        AND p.slug = sqlc.arg('project_slug')
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
    WHERE o.slug = sqlc.arg('org_slug')
        AND pe.deleted_at IS NULL
),
existing_deployment AS (
    SELECT current_version.spec_hash AS current_version_spec_hash
    FROM pipeline_deployments pd
    JOIN target_project_environment tpe
        ON tpe.project_environment_id = pd.project_environment_id
    JOIN pipeline_versions current_version ON current_version.id = pd.current_version_id
    WHERE pd.pipeline_slug = sqlc.arg('pipeline_slug')
    FOR UPDATE OF pd
),
version_row AS (
    SELECT pv.id, pv.spec_hash
    FROM pipeline_versions pv
    JOIN target_project_environment tpe ON tpe.project_id = pv.project_id
    JOIN pipeline_specs ps ON ps.project_id = pv.project_id
        AND ps.slug = pv.pipeline_slug
        AND ps.deleted_at IS NULL
    WHERE pv.id = sqlc.arg('version_id')
        AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
),
upserted AS (
    INSERT INTO pipeline_deployments (
        project_id,
        project_environment_id,
        pipeline_slug,
        current_version_id,
        previous_version_id,
        current_resolution_digest,
        deployed_by_actor_type,
        deployed_by_actor_slug,
        deployed_at,
        updated_at
    )
    SELECT
        tpe.project_id,
        tpe.project_environment_id,
        sqlc.arg('pipeline_slug'),
        vr.id,
        NULL,
        sqlc.narg('resolution_digest'),
        sqlc.arg('deployed_by_actor_type'),
        sqlc.narg('deployed_by_actor_slug'),
        NOW(),
        NOW()
    FROM target_project_environment tpe
    JOIN version_row vr ON true
    WHERE (sqlc.narg('expected_current_spec_hash')::text IS NULL
        OR EXISTS (
            SELECT 1
            FROM existing_deployment ed
            WHERE ed.current_version_spec_hash = sqlc.narg('expected_current_spec_hash')
        )
    ) AND (sqlc.narg('expected_revision')::bigint IS NULL
        OR sqlc.narg('expected_revision') = 0
        OR EXISTS (SELECT 1 FROM pipeline_deployments pd
            JOIN target_project_environment tpe ON tpe.project_environment_id = pd.project_environment_id
            WHERE pd.pipeline_slug = sqlc.arg('pipeline_slug') AND pd.revision = sqlc.narg('expected_revision')))
    ON CONFLICT (project_environment_id, pipeline_slug)
    DO UPDATE SET
        previous_version_id = CASE
            WHEN pipeline_deployments.current_version_id <> EXCLUDED.current_version_id
                THEN pipeline_deployments.current_version_id
            ELSE pipeline_deployments.previous_version_id
        END,
        previous_resolution_digest = pipeline_deployments.current_resolution_digest,
        current_resolution_digest = EXCLUDED.current_resolution_digest,
        revision = pipeline_deployments.revision + 1,
        current_version_id = EXCLUDED.current_version_id,
        deployed_by_actor_type = EXCLUDED.deployed_by_actor_type,
        deployed_by_actor_slug = EXCLUDED.deployed_by_actor_slug,
        deployed_at = NOW(),
        updated_at = NOW()
    WHERE (sqlc.narg('expected_current_spec_hash')::text IS NULL
        OR EXISTS (
            SELECT 1
            FROM pipeline_versions expected_current
            WHERE expected_current.id = pipeline_deployments.current_version_id
                AND expected_current.spec_hash = sqlc.narg('expected_current_spec_hash')
        )
    ) AND (sqlc.narg('expected_revision')::bigint IS NULL
        OR pipeline_deployments.revision = sqlc.narg('expected_revision'))
        AND (pipeline_deployments.current_resolution_digest IS NULL
            OR EXCLUDED.current_resolution_digest IS NOT NULL
            OR pipeline_deployments.current_version_id <> EXCLUDED.current_version_id)
    RETURNING *
)
SELECT
    upserted.*,
    tpe.project_slug,
    tpe.environment_slug,
    current_version.spec_hash AS current_version_spec_hash,
    previous_version.spec_hash AS previous_version_spec_hash
FROM upserted
JOIN target_project_environment tpe ON tpe.project_environment_id = upserted.project_environment_id
JOIN pipeline_versions current_version ON current_version.id = upserted.current_version_id
LEFT JOIN pipeline_versions previous_version ON previous_version.id = upserted.previous_version_id;

-- name: FindPipelineDeployment :one
SELECT
    pd.*,
    p.slug AS project_slug,
    e.slug AS environment_slug,
    COALESCE(current_version.source_path, '')::text AS pipeline_source_path,
    current_version.spec_hash AS current_version_spec_hash,
    previous_version.spec_hash AS previous_version_spec_hash
FROM pipeline_deployments pd
JOIN project_environments pe ON pe.id = pd.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = p.id
    AND ps.slug = pd.pipeline_slug
    AND ps.deleted_at IS NULL
JOIN pipeline_versions current_version ON current_version.id = pd.current_version_id
LEFT JOIN pipeline_versions previous_version ON previous_version.id = pd.previous_version_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pd.pipeline_slug = sqlc.arg('pipeline_slug');

-- name: LockCheckpointBootstrapDeployment :one
SELECT pd.id, pd.revision, pd.current_version_id, pd.current_resolution_digest, e.protected
FROM pipeline_deployments pd
JOIN project_environments pe ON pe.id = pd.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = p.id AND ps.slug = pd.pipeline_slug
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND pd.pipeline_slug = sqlc.arg('pipeline_slug')
    AND ps.deleted_at IS NULL
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
FOR SHARE OF pd, pe, e, ps;

-- name: ListPipelineDeployments :many
SELECT
    pd.*,
    p.slug AS project_slug,
    e.slug AS environment_slug,
    current_version.spec_hash AS current_version_spec_hash,
    previous_version.spec_hash AS previous_version_spec_hash
FROM pipeline_deployments pd
JOIN project_environments pe ON pe.id = pd.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = p.id
    AND ps.slug = pd.pipeline_slug
    AND ps.deleted_at IS NULL
JOIN pipeline_versions current_version ON current_version.id = pd.current_version_id
LEFT JOIN pipeline_versions previous_version ON previous_version.id = pd.previous_version_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND (
        sqlc.narg('cursor_updated_at')::timestamptz IS NULL
        OR (NOT sqlc.arg('backward')::boolean AND (
            pd.updated_at < sqlc.narg('cursor_updated_at')::timestamptz
            OR (pd.updated_at = sqlc.narg('cursor_updated_at')::timestamptz
                AND pd.pipeline_slug > sqlc.narg('cursor_pipeline_slug')::text)
        ))
        OR (sqlc.arg('backward')::boolean AND (
            pd.updated_at > sqlc.narg('cursor_updated_at')::timestamptz
            OR (pd.updated_at = sqlc.narg('cursor_updated_at')::timestamptz
                AND pd.pipeline_slug < sqlc.narg('cursor_pipeline_slug')::text)
        ))
    )
ORDER BY
    CASE WHEN NOT sqlc.arg('backward')::boolean THEN pd.updated_at END DESC,
    CASE WHEN NOT sqlc.arg('backward')::boolean THEN pd.pipeline_slug END ASC,
    CASE WHEN sqlc.arg('backward')::boolean THEN pd.updated_at END ASC,
    CASE WHEN sqlc.arg('backward')::boolean THEN pd.pipeline_slug END DESC
LIMIT sqlc.narg('page_limit')::bigint;

-- =====================
-- Pipeline Triggers
-- =====================

-- name: PipelineTriggerProjectEnvironmentEnabled :one
SELECT EXISTS (
    SELECT 1
    FROM project_environments pe
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
);

-- name: PipelineTriggerPipelineExists :one
SELECT EXISTS (
    SELECT 1
    FROM pipeline_specs ps
    JOIN projects p ON p.id = ps.project_id
    JOIN organizations o ON o.id = p.organization_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND ps.slug = sqlc.arg('pipeline_slug')
        AND ps.deleted_at IS NULL
);

-- name: PipelineTriggerPinnedVersionsByHashPrefix :many
SELECT pv.spec_hash
FROM pipeline_versions pv
JOIN pipeline_specs ps ON ps.project_id = pv.project_id
    AND ps.slug = pv.pipeline_slug
    AND ps.deleted_at IS NULL
JOIN projects p ON p.id = pv.project_id
JOIN organizations o ON o.id = p.organization_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND pv.pipeline_slug = sqlc.arg('pipeline_slug')
    AND left(pv.spec_hash, length(sqlc.arg('pinned_version_hash'))) = sqlc.arg('pinned_version_hash')
ORDER BY pv.created_at DESC, pv.id DESC
LIMIT 2;

-- name: PipelineTriggerDeploymentExists :one
SELECT EXISTS (
    SELECT 1
    FROM pipeline_deployments pd
    JOIN project_environments pe ON pe.id = pd.project_environment_id
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
    JOIN pipeline_specs ps ON ps.project_id = p.id
        AND ps.slug = pd.pipeline_slug
        AND ps.deleted_at IS NULL
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
        AND pd.pipeline_slug = sqlc.arg('pipeline_slug')
);

-- name: CreatePipelineTrigger :one
WITH target AS (
    SELECT
        p.id AS project_id,
        pe.id AS project_environment_id,
        ps.id AS pipeline_id,
        ps.slug AS pipeline_slug,
        pinned.id AS pinned_pipeline_version_id
    FROM organizations o
    JOIN projects p ON p.organization_id = o.id
        AND p.slug = sqlc.arg('project_slug')
    JOIN environments e ON e.organization_id = o.id
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
    JOIN project_environments pe ON pe.project_id = p.id
        AND pe.environment_id = e.id
        AND pe.deleted_at IS NULL
    JOIN pipeline_specs ps ON ps.project_id = p.id
        AND ps.slug = sqlc.arg('pipeline_slug')
        AND ps.deleted_at IS NULL
    LEFT JOIN pipeline_versions pinned ON pinned.project_id = p.id
        AND pinned.pipeline_slug = ps.slug
        AND pinned.spec_hash = sqlc.narg('pinned_version_hash')::text
    WHERE o.slug = sqlc.arg('org_slug')
),
inserted AS (
    INSERT INTO pipeline_triggers (
        project_id,
        project_environment_id,
        pipeline_id,
        pipeline_slug,
        pinned_pipeline_version_id,
        slug,
        name,
        trigger_type,
        enabled,
        version_policy,
        runtime_input_keys,
        retry_enabled,
        retry_max_attempts,
        retry_backoff_strategy,
        retry_initial_delay_seconds,
        retry_max_delay_seconds,
        retry_jitter,
        retryable_failure_kinds,
        retry_max_elapsed_seconds,
        schedule_cron,
        schedule_timezone,
        schedule_misfire_policy,
        schedule_preflight_lead_minutes,
        receiver_id,
        webhook_verification_strategy,
        webhook_input_mappings,
        completion_config,
        created_by_actor_type,
        created_by_actor_slug,
        updated_by_actor_type,
        updated_by_actor_slug,
        disabled_at
    )
    SELECT
        target.project_id,
        target.project_environment_id,
        target.pipeline_id,
        target.pipeline_slug,
        CASE
            WHEN sqlc.arg('version_policy') = 'pinned' THEN target.pinned_pipeline_version_id
            ELSE NULL
        END,
        sqlc.arg('trigger_slug'),
        sqlc.arg('name'),
        sqlc.arg('trigger_type'),
        sqlc.arg('enabled'),
        sqlc.arg('version_policy'),
        sqlc.arg('runtime_input_keys')::text[],
        sqlc.arg('retry_enabled'),
        sqlc.arg('retry_max_attempts'),
        sqlc.arg('retry_backoff_strategy'),
        sqlc.arg('retry_initial_delay_seconds'),
        sqlc.arg('retry_max_delay_seconds'),
        sqlc.arg('retry_jitter'),
        sqlc.arg('retryable_failure_kinds')::text[],
        sqlc.narg('retry_max_elapsed_seconds')::integer,
        sqlc.narg('schedule_cron')::text,
        sqlc.narg('schedule_timezone')::text,
        sqlc.narg('schedule_misfire_policy')::text,
        sqlc.narg('schedule_preflight_lead_minutes')::integer,
        sqlc.narg('receiver_id')::text,
        sqlc.narg('webhook_verification_strategy')::text,
        sqlc.narg('webhook_input_mappings')::jsonb,
        sqlc.narg('completion_config')::jsonb,
        sqlc.arg('created_by_actor_type'),
        sqlc.narg('created_by_actor_slug')::text,
        sqlc.arg('updated_by_actor_type'),
        sqlc.narg('updated_by_actor_slug')::text,
        CASE WHEN sqlc.arg('enabled') THEN NULL ELSE NOW() END
    FROM target
    WHERE sqlc.arg('version_policy') <> 'pinned'
        OR target.pinned_pipeline_version_id IS NOT NULL
    RETURNING *
)
SELECT
    inserted.*,
    e.slug AS environment_slug,
    ps.slug AS pipeline_slug,
    pinned.spec_hash AS pinned_version_hash,
    ARRAY(SELECT pws.key_version FROM pipeline_webhook_secret_versions pws WHERE pws.pipeline_trigger_id = inserted.id AND pws.enabled ORDER BY pws.key_version) AS enabled_key_versions
FROM inserted
JOIN project_environments pe ON pe.id = inserted.project_environment_id
JOIN environments e ON e.id = pe.environment_id
JOIN pipeline_specs ps ON ps.id = inserted.pipeline_id
LEFT JOIN pipeline_versions pinned ON pinned.id = inserted.pinned_pipeline_version_id;

-- name: FindPipelineTriggerBySlug :one
SELECT
    pt.*,
    e.slug AS environment_slug,
    ps.slug AS pipeline_slug,
    pinned.spec_hash AS pinned_version_hash,
    ARRAY(SELECT pws.key_version FROM pipeline_webhook_secret_versions pws WHERE pws.pipeline_trigger_id = pt.id AND pws.enabled ORDER BY pws.key_version) AS enabled_key_versions
FROM pipeline_triggers pt
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.id = pt.pipeline_id
    AND ps.project_id = p.id
    AND ps.deleted_at IS NULL
LEFT JOIN pipeline_versions pinned ON pinned.id = pt.pinned_pipeline_version_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug');

-- name: ListPipelineTriggers :many
SELECT
    pt.*,
    e.slug AS environment_slug,
    ps.slug AS pipeline_slug,
    pinned.spec_hash AS pinned_version_hash,
    ARRAY(SELECT pws.key_version FROM pipeline_webhook_secret_versions pws WHERE pws.pipeline_trigger_id = pt.id AND pws.enabled ORDER BY pws.key_version) AS enabled_key_versions
FROM pipeline_triggers pt
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.id = pt.pipeline_id
    AND ps.project_id = p.id
    AND ps.deleted_at IS NULL
LEFT JOIN pipeline_versions pinned ON pinned.id = pt.pinned_pipeline_version_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND (sqlc.narg('filter_pipeline_slug')::text IS NULL OR ps.slug = sqlc.narg('filter_pipeline_slug')::text)
    AND (sqlc.narg('filter_enabled')::boolean IS NULL OR pt.enabled = sqlc.narg('filter_enabled')::boolean)
    AND (
        sqlc.narg('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg('order_dir') = 'asc'
                AND (pt.created_at, pt.slug) > (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
            OR (
                sqlc.arg('order_dir') = 'desc'
                AND (pt.created_at, pt.slug) < (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN pt.created_at
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN pt.created_at
    END DESC,
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN pt.slug
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN pt.slug
    END DESC
LIMIT sqlc.arg('limit_count');

-- name: UpdatePipelineTrigger :one
WITH target AS (
    SELECT
        pt.id AS trigger_id,
        ps.id AS pipeline_id,
        ps.slug AS pipeline_slug,
        pinned.id AS pinned_pipeline_version_id
    FROM pipeline_triggers pt
    JOIN project_environments pe ON pe.id = pt.project_environment_id
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
    JOIN pipeline_specs current_ps ON current_ps.id = pt.pipeline_id
        AND current_ps.project_id = p.id
        AND current_ps.deleted_at IS NULL
    JOIN pipeline_specs ps ON ps.project_id = p.id
        AND ps.slug = sqlc.arg('pipeline_slug')
        AND ps.deleted_at IS NULL
    LEFT JOIN pipeline_versions pinned ON pinned.project_id = p.id
        AND pinned.pipeline_slug = ps.slug
        AND pinned.spec_hash = sqlc.narg('pinned_version_hash')::text
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
        AND pt.slug = sqlc.arg('trigger_slug')
        AND (
            sqlc.arg('version_policy') <> 'pinned'
            OR pinned.id IS NOT NULL
        )
),
updated AS (
    UPDATE pipeline_triggers pt
    SET
        pipeline_id = target.pipeline_id,
        pipeline_slug = target.pipeline_slug,
        pinned_pipeline_version_id = CASE
            WHEN sqlc.arg('version_policy') = 'pinned' THEN target.pinned_pipeline_version_id
            ELSE NULL
        END,
        completion_config = sqlc.narg('completion_config')::jsonb,
        name = sqlc.arg('name'),
        trigger_type = sqlc.arg('trigger_type'),
        enabled = sqlc.arg('enabled'),
        revision = pt.revision + 1,
        version_policy = sqlc.arg('version_policy'),
        runtime_input_keys = sqlc.arg('runtime_input_keys')::text[],
        retry_enabled = sqlc.arg('retry_enabled'),
        retry_max_attempts = sqlc.arg('retry_max_attempts'),
        retry_backoff_strategy = sqlc.arg('retry_backoff_strategy'),
        retry_initial_delay_seconds = sqlc.arg('retry_initial_delay_seconds'),
        retry_max_delay_seconds = sqlc.arg('retry_max_delay_seconds'),
        retry_jitter = sqlc.arg('retry_jitter'),
        retryable_failure_kinds = sqlc.arg('retryable_failure_kinds')::text[],
        retry_max_elapsed_seconds = sqlc.narg('retry_max_elapsed_seconds')::integer,
        schedule_cron = CASE
            WHEN sqlc.arg('trigger_type') = 'schedule' THEN sqlc.narg('schedule_cron')::text
            ELSE NULL
        END,
        schedule_timezone = CASE
            WHEN sqlc.arg('trigger_type') = 'schedule' THEN sqlc.narg('schedule_timezone')::text
            ELSE NULL
        END,
        schedule_misfire_policy = CASE
            WHEN sqlc.arg('trigger_type') = 'schedule' THEN sqlc.narg('schedule_misfire_policy')::text
            ELSE NULL
        END,
        schedule_preflight_lead_minutes = CASE
            WHEN sqlc.arg('trigger_type') = 'schedule' THEN sqlc.narg('schedule_preflight_lead_minutes')::integer
            ELSE NULL
        END,
        receiver_id = CASE
            WHEN sqlc.arg('trigger_type') = 'webhook' THEN sqlc.narg('receiver_id')::text
            ELSE NULL
        END,
        webhook_verification_strategy = CASE
            WHEN sqlc.arg('trigger_type') = 'webhook' THEN sqlc.narg('webhook_verification_strategy')::text
            ELSE NULL
        END,
        webhook_input_mappings = CASE
            WHEN sqlc.arg('trigger_type') = 'webhook' THEN sqlc.narg('webhook_input_mappings')::jsonb
            ELSE NULL
        END,
        updated_by_actor_type = sqlc.arg('updated_by_actor_type'),
        updated_by_actor_slug = sqlc.narg('updated_by_actor_slug')::text,
        disabled_at = CASE
            WHEN pt.enabled AND NOT sqlc.arg('enabled') THEN NOW()
            WHEN sqlc.arg('enabled') THEN NULL
            ELSE pt.disabled_at
        END,
        updated_at = NOW()
    FROM target
    WHERE pt.id = target.trigger_id
    RETURNING pt.*
)
SELECT
    updated.*,
    e.slug AS environment_slug,
    ps.slug AS pipeline_slug,
    pinned.spec_hash AS pinned_version_hash,
    ARRAY(SELECT pws.key_version FROM pipeline_webhook_secret_versions pws WHERE pws.pipeline_trigger_id = updated.id AND pws.enabled ORDER BY pws.key_version) AS enabled_key_versions
FROM updated
JOIN project_environments pe ON pe.id = updated.project_environment_id
JOIN environments e ON e.id = pe.environment_id
JOIN pipeline_specs ps ON ps.id = updated.pipeline_id
LEFT JOIN pipeline_versions pinned ON pinned.id = updated.pinned_pipeline_version_id;

-- name: DeletePipelineTrigger :execrows
DELETE FROM pipeline_triggers pt
USING organizations o, projects p, project_environments pe, environments e
WHERE pt.project_environment_id = pe.id
    AND pe.project_id = p.id
    AND p.organization_id = o.id
    AND pe.environment_id = e.id
    AND e.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug');

-- Pre-tenant lookup: the public receiver presents only an opaque receiver ID.
-- Tenant identity is derived from the trigger and scopes every downstream call.
-- name: ResolvePipelineWebhookReceiver :one
SELECT
    o.slug AS org_slug,
    p.slug AS project_slug,
    e.slug AS environment_slug,
    pt.slug AS trigger_slug,
    pt.revision AS trigger_revision,
    EXISTS (
        SELECT 1 FROM pipeline_trigger_delegations origin
        WHERE (origin.pipeline_trigger_id, origin.trigger_revision) = (pt.id, pt.revision)
    ) AS standing_delegated,
    ps.slug AS pipeline_slug,
    pt.version_policy,
    pinned.spec_hash AS pinned_version_hash,
    pt.runtime_input_keys,
    pt.webhook_input_mappings,
    pt.retry_enabled,
    pt.retry_max_attempts,
    pt.retry_backoff_strategy,
    pt.retry_initial_delay_seconds,
    pt.retry_max_delay_seconds,
    pt.retry_jitter,
    pt.retryable_failure_kinds,
    pt.retry_max_elapsed_seconds
FROM pipeline_triggers pt
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.id = pt.pipeline_id
    AND ps.project_id = p.id
    AND ps.deleted_at IS NULL
LEFT JOIN pipeline_versions pinned ON pinned.id = pt.pinned_pipeline_version_id
WHERE pt.receiver_id = sqlc.arg('receiver_id')
    AND pt.trigger_type = 'webhook'
    AND pt.enabled
    AND pt.disabled_at IS NULL
    AND pe.deleted_at IS NULL
    AND e.deleted_at IS NULL;

-- The intake path locks the project environment before locking the exact receiver.
-- name: LockStandingWebhookIntakeReceiver :one
WITH owner AS MATERIALIZED (
    SELECT pt.id, origin.issuer, origin.audience, origin.user_grant_id, origin.machine_client_id
    FROM pipeline_triggers pt
    JOIN project_environments pe ON (pe.id, pe.project_id) = (pt.project_environment_id, pt.project_id)
    JOIN projects p ON (p.id, p.organization_id) = (pe.project_id, pe.organization_id)
    JOIN organizations o ON o.id = pe.organization_id
    JOIN environments e ON (e.id, e.organization_id) = (pe.environment_id, pe.organization_id)
    JOIN pipeline_trigger_delegations origin ON (origin.pipeline_trigger_id, origin.trigger_revision) = (pt.id, pt.revision)
    JOIN pipeline_webhook_secret_versions pws ON (pws.pipeline_trigger_id, pws.project_id, pws.organization_id) = (pt.id, p.id, o.id)
    JOIN credentials c ON (c.id, c.organization_id) = (pws.credential_id, o.id)
    WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug') AND pt.slug = sqlc.arg('trigger_slug')
        AND pt.receiver_id = sqlc.arg('receiver_id') AND pt.revision = sqlc.arg('trigger_revision')
        AND pt.trigger_type = 'webhook' AND pt.enabled AND pt.disabled_at IS NULL
        AND NOT e.protected AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
        AND pws.key_version = sqlc.arg('key_version') AND pws.enabled AND pws.disabled_at IS NULL
        AND c.kind = 'static_secret' AND c.credential_type = 'pipeline_webhook' AND c.status = 'active' AND c.revoked_at IS NULL
    FOR SHARE OF pt, origin, pws, c
), user_origin AS MATERIALIZED (
    SELECT owner.id FROM owner
    JOIN mcp_oauth_grants g ON (g.grant_id, g.issuer, g.audience) = (owner.user_grant_id, owner.issuer, owner.audience)
    WHERE g.revoked_at IS NULL
    FOR SHARE OF g
), machine_origin AS MATERIALIZED (
    SELECT owner.id FROM owner
    JOIN mcp_oauth_machine_clients m ON (m.client_id, m.issuer, m.audience) = (owner.machine_client_id, owner.issuer, owner.audience)
    JOIN api_keys k ON k.id = m.api_key_id
    WHERE m.revoked_at IS NULL AND k.revoked_at IS NULL
    FOR SHARE OF m, k
)
SELECT id FROM user_origin UNION ALL SELECT id FROM machine_origin;

-- Pre-tenant acceptance: the opaque receiver ID resolves the trigger-owned tenant,
-- and the inserted delivery copies those tenant IDs inside this transaction.
-- name: AcceptPipelineWebhookDelivery :one
WITH target AS (
    SELECT
        o.id AS organization_id,
        p.id AS project_id,
        pe.id AS project_environment_id,
        pt.id AS pipeline_trigger_id
    FROM pipeline_triggers pt
    JOIN project_environments pe ON pe.id = pt.project_environment_id
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
    JOIN pipeline_webhook_secret_versions pws ON pws.pipeline_trigger_id = pt.id
    WHERE pt.receiver_id = sqlc.arg('receiver_id')
        AND pt.trigger_type = 'webhook'
        AND pt.enabled
        AND pt.disabled_at IS NULL
        AND pt.revision = sqlc.arg('trigger_revision')
        AND pws.key_version = sqlc.arg('key_version')
        AND pws.enabled
        AND pws.disabled_at IS NULL
        AND pe.deleted_at IS NULL
        AND e.deleted_at IS NULL
)
INSERT INTO pipeline_webhook_deliveries AS pwd (
    organization_id,
    project_id,
    project_environment_id,
    pipeline_trigger_id,
    receiver_id,
    delivery_id,
    payload_digest,
    payload_size_bytes,
    key_version,
    trigger_revision,
    pipeline_slug,
    version_policy,
    pinned_version_hash,
    runtime_input_keys,
    retry_enabled,
    retry_max_attempts,
    retry_backoff_strategy,
    retry_initial_delay_seconds,
    retry_max_delay_seconds,
    retry_jitter,
    retryable_failure_kinds,
    retry_max_elapsed_seconds,
    run_slug,
    encrypted_envelope,
    envelope_expires_at,
    received_at
)
SELECT
    target.organization_id,
    target.project_id,
    target.project_environment_id,
    target.pipeline_trigger_id,
    sqlc.arg('receiver_id'),
    sqlc.arg('delivery_id'),
    sqlc.arg('payload_digest'),
    sqlc.arg('payload_size_bytes'),
    sqlc.arg('key_version'),
    sqlc.arg('trigger_revision'),
    sqlc.arg('pipeline_slug'),
    sqlc.arg('version_policy'),
    sqlc.narg('pinned_version_hash')::text,
    sqlc.arg('runtime_input_keys')::text[],
    sqlc.arg('retry_enabled'),
    sqlc.arg('retry_max_attempts'),
    sqlc.arg('retry_backoff_strategy'),
    sqlc.arg('retry_initial_delay_seconds'),
    sqlc.arg('retry_max_delay_seconds'),
    sqlc.arg('retry_jitter'),
    sqlc.arg('retryable_failure_kinds')::text[],
    sqlc.narg('retry_max_elapsed_seconds')::integer,
    sqlc.arg('run_slug'),
    sqlc.arg('encrypted_envelope'),
    sqlc.arg('envelope_expires_at'),
    sqlc.arg('received_at')
FROM target
ON CONFLICT (receiver_id, delivery_id) DO UPDATE
SET duplicate_count = pwd.duplicate_count + CASE
        WHEN pwd.payload_digest = EXCLUDED.payload_digest THEN 1
        ELSE 0
    END,
    last_duplicate_at = CASE
        WHEN pwd.payload_digest = EXCLUDED.payload_digest THEN EXCLUDED.received_at
        ELSE pwd.last_duplicate_at
    END,
    updated_at = CASE
        WHEN pwd.payload_digest = EXCLUDED.payload_digest THEN EXCLUDED.received_at
        ELSE pwd.updated_at
    END
RETURNING pwd.payload_digest, pwd.run_slug, pwd.status, pwd.trigger_revision, (xmax = 0)::boolean AS inserted,
    EXISTS (
        SELECT 1 FROM pipeline_trigger_delegations origin
        WHERE (origin.pipeline_trigger_id, origin.trigger_revision) = (pwd.pipeline_trigger_id, pwd.trigger_revision)
    ) AS standing_delegated;

-- A signed duplicate is trusted only after receiver resolution and HMAC verification.
-- The CTE locks an existing identity so concurrent callers cannot both report it as new.
-- name: RecordPipelineWebhookDuplicate :one
WITH existing AS (
    SELECT pwd.id, pwd.payload_digest, pwd.run_slug, pwd.status, pwd.trigger_revision,
        EXISTS (
            SELECT 1 FROM pipeline_trigger_delegations origin
            WHERE (origin.pipeline_trigger_id, origin.trigger_revision) = (pwd.pipeline_trigger_id, pwd.trigger_revision)
        ) AS standing_delegated
    FROM pipeline_webhook_deliveries pwd
    WHERE receiver_id = sqlc.arg('receiver_id')
        AND delivery_id = sqlc.arg('delivery_id')
    FOR UPDATE
), updated AS (
    UPDATE pipeline_webhook_deliveries pwd
    SET duplicate_count = pwd.duplicate_count + 1,
        last_duplicate_at = sqlc.arg('received_at'),
        updated_at = sqlc.arg('received_at')
    FROM existing
    WHERE pwd.id = existing.id
        AND existing.payload_digest = sqlc.arg('payload_digest')
        AND ((sqlc.arg('standing_revision')::bigint = 0 AND NOT existing.standing_delegated)
            OR (existing.standing_delegated AND existing.trigger_revision = sqlc.arg('standing_revision')::bigint))
    RETURNING pwd.id
)
SELECT
    existing.payload_digest,
    existing.run_slug,
    existing.status,
    existing.standing_delegated,
    updated.id IS NOT NULL AS duplicate
FROM existing
LEFT JOIN updated ON updated.id = existing.id;

-- Persist only safe rejection metadata after the request signature has been verified.
-- name: RejectPipelineWebhookDelivery :one
WITH target AS (
    SELECT
        o.id AS organization_id,
        p.id AS project_id,
        pe.id AS project_environment_id,
        pt.id AS pipeline_trigger_id
    FROM pipeline_triggers pt
    JOIN project_environments pe ON pe.id = pt.project_environment_id
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
    WHERE pt.receiver_id = sqlc.arg('receiver_id')
        AND pt.trigger_type = 'webhook'
        AND pt.revision = sqlc.arg('trigger_revision')
        AND pe.deleted_at IS NULL
        AND e.deleted_at IS NULL
)
INSERT INTO pipeline_webhook_deliveries AS pwd (
    organization_id, project_id, project_environment_id, pipeline_trigger_id,
    receiver_id, delivery_id, payload_digest, payload_size_bytes, key_version,
    trigger_revision, pipeline_slug, version_policy, pinned_version_hash,
    runtime_input_keys, retry_enabled, retry_max_attempts,
    retry_backoff_strategy, retry_initial_delay_seconds, retry_max_delay_seconds,
    retry_jitter, retryable_failure_kinds, retry_max_elapsed_seconds,
    run_slug, status, decision_reason, received_at, completed_at
)
SELECT
    target.organization_id, target.project_id, target.project_environment_id,
    target.pipeline_trigger_id, sqlc.arg('receiver_id'), sqlc.arg('delivery_id'),
    sqlc.arg('payload_digest'), sqlc.arg('payload_size_bytes'), sqlc.arg('key_version'),
    sqlc.arg('trigger_revision'), sqlc.arg('pipeline_slug'), sqlc.arg('version_policy'),
    sqlc.narg('pinned_version_hash')::text, sqlc.arg('runtime_input_keys')::text[],
    sqlc.arg('retry_enabled'), sqlc.arg('retry_max_attempts'),
    sqlc.arg('retry_backoff_strategy'), sqlc.arg('retry_initial_delay_seconds'),
    sqlc.arg('retry_max_delay_seconds'), sqlc.arg('retry_jitter'),
    sqlc.arg('retryable_failure_kinds')::text[], sqlc.narg('retry_max_elapsed_seconds')::integer,
    sqlc.arg('run_slug'), 'rejected', sqlc.arg('decision_reason'),
    sqlc.arg('received_at'), sqlc.arg('received_at')
FROM target
ON CONFLICT (receiver_id, delivery_id) DO UPDATE
SET duplicate_count = pwd.duplicate_count + CASE
        WHEN pwd.payload_digest = EXCLUDED.payload_digest THEN 1
        ELSE 0
    END,
    last_duplicate_at = CASE
        WHEN pwd.payload_digest = EXCLUDED.payload_digest THEN EXCLUDED.received_at
        ELSE pwd.last_duplicate_at
    END,
    updated_at = CASE
        WHEN pwd.payload_digest = EXCLUDED.payload_digest THEN EXCLUDED.received_at
        ELSE pwd.updated_at
    END
RETURNING pwd.payload_digest, pwd.run_slug, pwd.status, pwd.trigger_revision, (xmax = 0)::boolean AS inserted,
    EXISTS (
        SELECT 1 FROM pipeline_trigger_delegations origin
        WHERE (origin.pipeline_trigger_id, origin.trigger_revision) = (pwd.pipeline_trigger_id, pwd.trigger_revision)
    ) AS standing_delegated;

-- name: ExpirePipelineWebhookDelivery :execrows
UPDATE pipeline_webhook_deliveries
SET status = CASE
        WHEN status IN ('accepted', 'running') AND delegated_replay_job_id IS NOT NULL THEN 'rejected'
        WHEN status IN ('accepted', 'running') THEN 'failed'
        ELSE status
    END,
    failure_kind = CASE WHEN status IN ('accepted', 'running') THEN 'platform' ELSE failure_kind END,
    decision_reason = CASE WHEN status IN ('accepted', 'running') THEN 'execution_envelope_expired' ELSE decision_reason END,
    next_retry_at = NULL,
    encrypted_envelope = NULL,
    envelope_expires_at = NULL,
    completed_at = CASE WHEN status IN ('accepted', 'running') THEN sqlc.arg('now') ELSE completed_at END,
    updated_at = sqlc.arg('now')
WHERE receiver_id = sqlc.arg('receiver_id')
    AND delivery_id = sqlc.arg('delivery_id')
    AND encrypted_envelope IS NOT NULL
    AND envelope_expires_at <= sqlc.arg('now')
    AND (status NOT IN ('accepted', 'running') OR NOT EXISTS (
        SELECT 1 FROM pipeline_trigger_delegations origin
        WHERE (origin.pipeline_trigger_id, origin.trigger_revision) =
            (pipeline_webhook_deliveries.pipeline_trigger_id, pipeline_webhook_deliveries.trigger_revision)
    ));

-- name: ExpireOwnedStandingWebhookDelivery :execrows
UPDATE pipeline_webhook_deliveries
SET status = 'rejected', failure_kind = 'platform', decision_reason = 'execution_envelope_expired',
    encrypted_envelope = NULL, envelope_expires_at = NULL, next_retry_at = NULL,
    completed_at = sqlc.arg('now'), updated_at = sqlc.arg('now')
WHERE id = sqlc.arg('delivery_record_id')::bigint
    AND organization_id = (SELECT org.id FROM organizations org WHERE org.slug = sqlc.arg('org_slug'))
    AND attempt_number = sqlc.arg('attempt_number') AND status IN ('accepted', 'running')
    AND encrypted_envelope IS NOT NULL AND envelope_expires_at <= sqlc.arg('now');

-- name: LoadPipelineWebhookDelivery :one
SELECT
    pwd.*,
    EXISTS (
        SELECT 1 FROM pipeline_trigger_delegations origin
        WHERE (origin.pipeline_trigger_id, origin.trigger_revision) = (pwd.pipeline_trigger_id, pwd.trigger_revision)
    ) AS standing_delegated,
    o.slug AS org_slug,
    p.slug AS project_slug,
    e.slug AS environment_slug,
    pt.slug AS trigger_slug,
    COALESCE((
        SELECT pr.worker_job_id FROM pipeline_runs pr
        WHERE pr.project_environment_id = pwd.project_environment_id
            AND pr.source_webhook_delivery_id = pwd.id
            AND pr.source_attempt_number = pwd.attempt_number
            AND pr.pipeline_slug = pwd.pipeline_slug
            AND pr.run_slug = CASE WHEN pwd.attempt_number = 1 THEN pwd.run_slug
                ELSE pwd.run_slug || '-retry-' || pwd.attempt_number::text END
    ), 0)::bigint AS replay_worker_job_id
FROM pipeline_webhook_deliveries pwd
JOIN organizations o ON o.id = pwd.organization_id
JOIN projects p ON p.id = pwd.project_id
    AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = pwd.project_environment_id
    AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
JOIN pipeline_triggers pt ON pt.id = pwd.pipeline_trigger_id
    AND pt.project_id = p.id
WHERE pwd.receiver_id = sqlc.arg('receiver_id')
    AND pwd.delivery_id = sqlc.arg('delivery_id')
    AND pwd.attempt_number = sqlc.arg('attempt_number')
    AND pwd.encrypted_envelope IS NOT NULL
    AND pwd.envelope_expires_at > sqlc.arg('now');

-- name: LockPipelineWebhookReplayAttempt :one
SELECT id FROM pipeline_webhook_deliveries
WHERE receiver_id = sqlc.arg('receiver_id') AND delivery_id = sqlc.arg('delivery_id')
    AND attempt_number = sqlc.arg('attempt_number') AND status IN ('accepted', 'running')
    AND delegated_replay_job_id IS NOT NULL
FOR UPDATE;

-- name: FindOwnedStandingWebhookRun :one
-- Keep exact ownership visible when the retained grant has been revoked.
SELECT run.source_actor_type, run.source_actor_slug,
    (pe.deleted_at IS NULL AND env.deleted_at IS NULL AND NOT env.protected
        AND trigger.enabled AND trigger.disabled_at IS NULL
        AND trigger.receiver_id IS NOT DISTINCT FROM delivery.receiver_id
        AND (trigger.revision, trigger.pipeline_slug) = (delivery.trigger_revision, delivery.pipeline_slug)
        AND NOT (job.metadata ? 'cancel_attempted_at'))::boolean AS current_authority,
    COALESCE(CASE WHEN delivery.attempt_number > 1 THEN previous.deployment_id ELSE origin.pinned_deployment_id END, 0)::bigint AS deployment_id,
    COALESCE(CASE WHEN delivery.attempt_number > 1 THEN previous.deployment_revision ELSE origin.pinned_deployment_revision END, 0)::bigint AS deployment_revision,
    COALESCE(CASE WHEN delivery.attempt_number > 1 THEN previous.deployment_resolution_digest ELSE origin.pinned_resolution_digest END, '')::text AS resolution_digest,
    COALESCE(CASE WHEN delivery.attempt_number > 1 THEN delivery.pipeline_version_spec_hash ELSE delivery.pinned_version_hash END, '')::text AS version_hash
FROM pipeline_webhook_deliveries delivery
JOIN pipeline_triggers trigger ON (trigger.id, trigger.project_environment_id, trigger.project_id) =
    (delivery.pipeline_trigger_id, delivery.project_environment_id, delivery.project_id)
JOIN pipeline_trigger_delegations origin ON (origin.pipeline_trigger_id, origin.trigger_revision) =
    (trigger.id, delivery.trigger_revision)
JOIN project_environments pe ON (pe.id, pe.project_id, pe.organization_id) =
    (delivery.project_environment_id, delivery.project_id, delivery.organization_id)
JOIN projects project ON (project.id, project.organization_id) = (pe.project_id, pe.organization_id)
JOIN organizations org ON org.id = pe.organization_id
JOIN environments env ON (env.id, env.organization_id) = (pe.environment_id, org.id)
JOIN pipeline_runs run ON (run.source_webhook_delivery_id, run.project_environment_id, run.project_id, run.pipeline_slug) =
    (delivery.id, delivery.project_environment_id, delivery.project_id, delivery.pipeline_slug)
JOIN river_job original ON original.id = run.worker_job_id
JOIN river_job job ON job.id = CASE WHEN sqlc.arg('finalize_only')::boolean THEN delivery.delegated_finalization_job_id
    ELSE original.id END
LEFT JOIN pipeline_runs previous ON previous.source_webhook_delivery_id = delivery.id
    AND previous.source_type = 'webhook' AND previous.source_attempt_number = delivery.attempt_number - 1
    AND previous.status = 'failed'
    AND delivery.retry_enabled AND delivery.attempt_number <= delivery.retry_max_attempts
    AND (previous.project_id, previous.project_environment_id, previous.pipeline_slug,
        previous.source_root_run_slug, previous.run_slug, previous.pipeline_version_spec_hash) =
        (project.id, pe.id, run.pipeline_slug, delivery.run_slug, run.source_retry_of_run_slug, delivery.pipeline_version_spec_hash)
    AND COALESCE(previous.timeline #> '{failure,outcome_uncertain}', 'false'::jsonb) = 'false'::jsonb
    AND COALESCE(previous.timeline #> '{failure,automatic_retry_prohibited}', 'false'::jsonb) = 'false'::jsonb
WHERE delivery.id = sqlc.arg('delivery_record_id')::bigint
    AND delivery.receiver_id = sqlc.arg('receiver_id') AND delivery.delivery_id = sqlc.arg('delivery_id')
    AND delivery.attempt_number = sqlc.arg('attempt_number') AND delivery.trigger_revision = sqlc.arg('trigger_revision')
    AND delivery.status IN ('accepted', 'running') AND delivery.delegated_replay_job_id IS NULL
    AND delivery.pipeline_slug = sqlc.arg('pipeline_slug') AND trigger.trigger_type = 'webhook'
    AND org.slug = sqlc.arg('org_slug') AND project.slug = sqlc.arg('project_slug')
    AND env.slug = sqlc.arg('environment_slug') AND trigger.slug = sqlc.arg('trigger_slug')
    AND run.source_type = 'webhook' AND run.source_environment_slug = env.slug
    AND ((NOT sqlc.arg('finalize_only')::boolean AND (run.status IN ('queued', 'running') OR
        (delivery.status = 'running' AND run.status IN ('succeeded', 'failed', 'canceled'))))
        OR (sqlc.arg('finalize_only')::boolean AND run.status IN ('succeeded', 'failed', 'canceled')
            AND original.state IN ('completed', 'cancelled', 'discarded')))
    AND (run.source_root_run_slug, run.source_attempt_number) = (delivery.run_slug, delivery.attempt_number)
    AND run.run_slug = sqlc.arg('run_slug') AND run.run_slug = CASE WHEN delivery.attempt_number = 1 THEN delivery.run_slug
        ELSE delivery.run_slug || '-retry-' || delivery.attempt_number::text END
    AND job.id = sqlc.arg('job_id')::bigint
    AND original.kind = 'pipeline_webhook_delivery' AND original.queue = 'pipeline_webhook_standing'
    AND original.args @> jsonb_build_object('receiver_id', delivery.receiver_id, 'delivery_id', delivery.delivery_id,
        'run_attempt', delivery.attempt_number, 'standing', true)
    AND COALESCE(original.args->'delegated', 'false'::jsonb) = 'false'::jsonb
    AND COALESCE(original.args->'finalize_only', 'false'::jsonb) = 'false'::jsonb
    AND COALESCE(original.args->'cleanup', 'false'::jsonb) = 'false'::jsonb
    AND job.kind = 'pipeline_webhook_delivery' AND job.queue = 'pipeline_webhook_standing' AND job.state = 'running'
    AND job.args @> jsonb_build_object('receiver_id', delivery.receiver_id, 'delivery_id', delivery.delivery_id,
        'run_attempt', delivery.attempt_number, 'standing', true)
    AND COALESCE(job.args->'delegated', 'false'::jsonb) = 'false'::jsonb
    AND COALESCE(job.args->'finalize_only', 'false'::jsonb) = to_jsonb(sqlc.arg('finalize_only')::boolean)
    AND COALESCE(job.args->'cleanup', 'false'::jsonb) = 'false'::jsonb;

-- name: MarkPipelineWebhookDeliveryRunning :execrows
UPDATE pipeline_webhook_deliveries
SET status = 'running',
    next_retry_at = NULL,
    started_at = COALESCE(started_at, sqlc.arg('started_at')),
    updated_at = sqlc.arg('started_at')
WHERE receiver_id = sqlc.arg('receiver_id')
    AND delivery_id = sqlc.arg('delivery_id')
    AND attempt_number = sqlc.arg('attempt_number')
    AND status IN ('accepted', 'running')
    AND encrypted_envelope IS NOT NULL;

-- name: ResetPipelineWebhookPreflight :execrows
-- An unadmitted delivery and its run must become claimable together.
WITH target AS (
    SELECT id, project_environment_id, pipeline_slug, attempt_number
    FROM pipeline_webhook_deliveries
    WHERE receiver_id = sqlc.arg('receiver_id') AND delivery_id = sqlc.arg('delivery_id')
        AND attempt_number = sqlc.arg('attempt_number') AND status = 'running'
    FOR UPDATE
), intake AS (
    SELECT pr.id, pr.status
    FROM pipeline_runs pr
    JOIN target t ON pr.source_webhook_delivery_id = t.id
        AND pr.project_environment_id = t.project_environment_id AND pr.pipeline_slug = t.pipeline_slug
        AND pr.source_attempt_number = t.attempt_number
    FOR UPDATE OF pr
), requeued AS (
    UPDATE pipeline_runs pr
    SET status = 'queued',
        timeline = jsonb_set(jsonb_set(pr.timeline, '{status}', '"queued"'), '{events}',
            jsonb_path_query_array(pr.timeline, '$.events[*] ? (@.type != "run_started")'))
    FROM intake i
    WHERE pr.id = i.id AND pr.status = 'running'
        AND COALESCE((pr.timeline->>'revision')::bigint, 0) = 0
        AND NOT (pr.timeline ? 'structural_checks')
    RETURNING pr.id
)
UPDATE pipeline_webhook_deliveries pwd
SET status = 'accepted', started_at = NULL,
    decision_reason = 'execution_preflight_retry', updated_at = NOW()
FROM target t
WHERE pwd.id = t.id AND NOT EXISTS (
    SELECT 1 FROM intake i WHERE i.status <> 'queued'
        AND NOT EXISTS (SELECT 1 FROM requeued r WHERE r.id = i.id)
);

-- name: CompletePipelineWebhookDelivery :execrows
UPDATE pipeline_webhook_deliveries
SET status = sqlc.arg('status'),
    failure_kind = sqlc.narg('failure_kind'),
    decision_reason = sqlc.narg('decision_reason'),
    next_retry_at = NULL,
    encrypted_envelope = CASE
        WHEN sqlc.arg('status') = 'failed' THEN encrypted_envelope
        ELSE NULL
    END,
    envelope_expires_at = CASE
        WHEN sqlc.arg('status') = 'failed' THEN envelope_expires_at
        ELSE NULL
    END,
    completed_at = sqlc.arg('completed_at'),
    updated_at = sqlc.arg('completed_at')
WHERE receiver_id = sqlc.arg('receiver_id')
    AND delivery_id = sqlc.arg('delivery_id')
    AND attempt_number = sqlc.arg('attempt_number')
    AND status = 'running';

-- name: ListPipelineWebhookDeliveriesForTrigger :many
SELECT
    pwd.*,
    EXISTS (
        SELECT 1 FROM pipeline_trigger_delegations origin
        WHERE (origin.pipeline_trigger_id, origin.trigger_revision) = (pwd.pipeline_trigger_id, pwd.trigger_revision)
    ) AS standing_delegated,
    pt.slug AS trigger_slug,
    COALESCE(latest_run.run_slug, '') AS linked_run_slug
FROM pipeline_webhook_deliveries pwd
JOIN pipeline_triggers pt ON pt.id = pwd.pipeline_trigger_id
    AND pt.project_environment_id = pwd.project_environment_id
JOIN project_environments pe ON pe.id = pwd.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
LEFT JOIN LATERAL (
    SELECT pr.run_slug
    FROM pipeline_runs pr
    WHERE pr.source_webhook_delivery_id = pwd.id
    ORDER BY pr.created_at DESC, pr.id DESC
    LIMIT 1
) latest_run ON TRUE
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug')
    AND pt.trigger_type = 'webhook'
    AND (sqlc.arg('include_history')::boolean OR (pwd.trigger_revision, pwd.pipeline_slug) = (pt.revision, pt.pipeline_slug))
    AND (
        sqlc.narg('cursor_slug')::text IS NULL
        OR (
            (sqlc.arg('order_dir') = 'asc' AND (pwd.received_at, pwd.delivery_id) > (sqlc.narg('cursor_timestamp')::timestamptz, sqlc.narg('cursor_slug')::text))
            OR
            (sqlc.arg('order_dir') = 'desc' AND (pwd.received_at, pwd.delivery_id) < (sqlc.narg('cursor_timestamp')::timestamptz, sqlc.narg('cursor_slug')::text))
        )
    )
ORDER BY
    CASE WHEN sqlc.arg('order_dir') = 'asc' THEN pwd.received_at END ASC,
    CASE WHEN sqlc.arg('order_dir') = 'desc' THEN pwd.received_at END DESC,
    CASE WHEN sqlc.arg('order_dir') = 'asc' THEN pwd.delivery_id END ASC,
    CASE WHEN sqlc.arg('order_dir') = 'desc' THEN pwd.delivery_id END DESC
LIMIT sqlc.arg('limit_count');

-- name: GetPipelineWebhookDeliveryForTrigger :one
SELECT
    pwd.*,
    EXISTS (
        SELECT 1 FROM pipeline_trigger_delegations origin
        WHERE (origin.pipeline_trigger_id, origin.trigger_revision) = (pwd.pipeline_trigger_id, pwd.trigger_revision)
    ) AS standing_delegated,
    pt.slug AS trigger_slug,
    COALESCE(latest_run.run_slug, '') AS linked_run_slug
FROM pipeline_webhook_deliveries pwd
JOIN pipeline_triggers pt ON pt.id = pwd.pipeline_trigger_id
    AND pt.project_environment_id = pwd.project_environment_id
JOIN project_environments pe ON pe.id = pwd.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
LEFT JOIN LATERAL (
    SELECT pr.run_slug
    FROM pipeline_runs pr
    WHERE pr.source_webhook_delivery_id = pwd.id
    ORDER BY pr.created_at DESC, pr.id DESC
    LIMIT 1
) latest_run ON TRUE
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug')
    AND pt.trigger_type = 'webhook'
    AND pwd.delivery_id = sqlc.arg('delivery_id');

-- Replay is limited to failures that never created a run; linked runs use the
-- pipeline run replay contract so sink idempotency remains enforced there.
-- name: ReplayPipelineWebhookDelivery :one
UPDATE pipeline_webhook_deliveries pwd
SET status = 'accepted',
    attempt_number = pwd.attempt_number + 1,
    failure_kind = NULL,
    decision_reason = 'operator_replay',
    next_retry_at = NULL,
    started_at = NULL,
    completed_at = NULL,
    delegated_replay_job_id = NULL,
    delegated_replay_actor = NULL,
    delegated_finalization_job_id = NULL,
    updated_at = sqlc.arg('replayed_at')
FROM pipeline_triggers pt, project_environments pe, projects p, organizations o, environments e
WHERE pt.id = pwd.pipeline_trigger_id
    AND pt.project_environment_id = pwd.project_environment_id
    AND pe.id = pwd.project_environment_id
    AND p.id = pe.project_id
    AND o.id = p.organization_id
    AND e.id = pe.environment_id
    AND e.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug')
    AND pt.trigger_type = 'webhook'
    AND pwd.delivery_id = sqlc.arg('delivery_id')
    AND pwd.status = 'failed'
    AND pwd.encrypted_envelope IS NOT NULL
    AND pwd.envelope_expires_at > sqlc.arg('replayed_at')
    AND pwd.attempt_number < 10
    AND NOT EXISTS (
        SELECT 1 FROM pipeline_trigger_delegations origin
        WHERE (origin.pipeline_trigger_id, origin.trigger_revision) = (pwd.pipeline_trigger_id, pwd.trigger_revision)
    )
    AND NOT EXISTS (
        SELECT 1 FROM pipeline_runs pr WHERE pr.source_webhook_delivery_id = pwd.id
    )
RETURNING pwd.receiver_id, pwd.delivery_id, pwd.attempt_number;

-- name: BindPipelineWebhookReplay :execrows
UPDATE pipeline_webhook_deliveries
SET delegated_replay_job_id = sqlc.arg('job_id'), delegated_replay_actor = sqlc.arg('actor')
WHERE receiver_id = sqlc.arg('receiver_id') AND delivery_id = sqlc.arg('delivery_id')
    AND attempt_number = sqlc.arg('attempt_number') AND status = 'accepted'
    AND delegated_replay_job_id IS NULL;

-- name: BindPipelineWebhookFinalization :execrows
UPDATE pipeline_webhook_deliveries
SET delegated_finalization_job_id = sqlc.arg('job_id')
WHERE receiver_id = sqlc.arg('receiver_id') AND delivery_id = sqlc.arg('delivery_id')
    AND attempt_number = sqlc.arg('attempt_number') AND status = 'running'
    AND delegated_replay_job_id IS NOT NULL;

-- name: LockStandingWebhookFinalization :one
SELECT delivery.id
FROM pipeline_webhook_deliveries delivery
JOIN organizations org ON org.id = delivery.organization_id
JOIN pipeline_trigger_delegations origin ON (origin.pipeline_trigger_id, origin.trigger_revision) =
    (delivery.pipeline_trigger_id, delivery.trigger_revision)
WHERE org.slug = sqlc.arg('org_slug')
    AND delivery.receiver_id = sqlc.arg('receiver_id') AND delivery.delivery_id = sqlc.arg('delivery_id')
    AND delivery.attempt_number = sqlc.arg('attempt_number') AND delivery.status IN ('accepted', 'running')
    AND delivery.encrypted_envelope IS NOT NULL AND delivery.delegated_replay_job_id IS NULL
    AND NOT EXISTS (
        SELECT 1 FROM river_job active WHERE active.id = delivery.delegated_finalization_job_id
            AND active.state NOT IN ('completed', 'cancelled', 'discarded')
    )
FOR UPDATE OF delivery;

-- name: BindStandingWebhookFinalization :execrows
UPDATE pipeline_webhook_deliveries delivery
SET delegated_finalization_job_id = job.id
FROM river_job job, organizations org
WHERE org.id = delivery.organization_id AND org.slug = sqlc.arg('org_slug')
    AND delivery.receiver_id = sqlc.arg('receiver_id') AND delivery.delivery_id = sqlc.arg('delivery_id')
    AND delivery.attempt_number = sqlc.arg('attempt_number') AND delivery.status IN ('accepted', 'running')
    AND delivery.encrypted_envelope IS NOT NULL AND delivery.delegated_replay_job_id IS NULL
    AND (delivery.delegated_finalization_job_id = job.id OR NOT EXISTS (
        SELECT 1 FROM river_job active WHERE active.id = delivery.delegated_finalization_job_id
            AND active.state NOT IN ('completed', 'cancelled', 'discarded')
    ))
    AND EXISTS (
        SELECT 1 FROM pipeline_trigger_delegations origin
        WHERE (origin.pipeline_trigger_id, origin.trigger_revision) = (delivery.pipeline_trigger_id, delivery.trigger_revision)
    )
    AND job.id = sqlc.arg('job_id')::bigint
    AND job.kind = 'pipeline_webhook_delivery' AND job.queue = 'pipeline_webhook_standing'
    AND job.args @> jsonb_build_object('receiver_id', delivery.receiver_id, 'delivery_id', delivery.delivery_id,
        'run_attempt', delivery.attempt_number, 'standing', true, 'finalize_only', true)
    AND COALESCE(job.args->'delegated', 'false'::jsonb) = 'false'::jsonb
    AND COALESCE(job.args->'cleanup', 'false'::jsonb) = 'false'::jsonb;

-- name: SaveWebhookReplayProviderAuthority :execrows
INSERT INTO queued_webhook_replay_provider_authorities (job_id, pipeline_id, delivery_digest)
SELECT q.job_id, pipeline.id, webhook_replay_provider_digest(delivery, trigger.slug::text)
FROM queued_delegated_authorizations q
JOIN pipeline_webhook_deliveries delivery ON delivery.id = q.webhook_delivery_id AND delivery.delegated_replay_job_id = q.job_id
JOIN pipeline_triggers trigger ON (trigger.id, trigger.project_id, trigger.project_environment_id) =
    (delivery.pipeline_trigger_id, delivery.project_id, delivery.project_environment_id)
JOIN pipeline_specs pipeline ON (pipeline.project_id,pipeline.slug) = (delivery.project_id,delivery.pipeline_slug) AND pipeline.deleted_at IS NULL
WHERE q.job_id = sqlc.arg('job_id')::bigint AND q.target_id = 'webhook_deliveries:' || delivery.id::text
    AND delivery.status = 'accepted' AND delivery.encrypted_envelope IS NOT NULL AND delivery.envelope_expires_at > clock_timestamp();

-- name: RecordPipelineWebhookDeliveryRetry :execrows
UPDATE pipeline_webhook_deliveries
SET status = 'accepted',
    pipeline_version_spec_hash = COALESCE(pipeline_version_spec_hash, sqlc.arg('pipeline_version_spec_hash')),
    attempt_number = sqlc.arg('next_attempt_number'),
    failure_kind = sqlc.arg('failure_kind'),
    decision_reason = 'retryable_failure_kind',
    next_retry_at = sqlc.arg('next_retry_at'),
    delegated_finalization_job_id = NULL,
    updated_at = sqlc.arg('updated_at')
WHERE receiver_id = sqlc.arg('receiver_id')
    AND delivery_id = sqlc.arg('delivery_id')
    AND attempt_number = sqlc.arg('attempt_number')
    AND status = 'running'
    AND encrypted_envelope IS NOT NULL;

-- name: ListDueScheduleTriggers :many
SELECT
    o.slug AS org_slug,
    p.slug AS project_slug,
    e.slug AS environment_slug,
    pt.slug AS trigger_slug,
    pt.revision AS trigger_revision,
    pt.enabled,
    EXISTS (
        SELECT 1 FROM pipeline_trigger_delegations d
        WHERE (d.pipeline_trigger_id, d.trigger_revision) = (pt.id, pt.revision)
    ) AS standing_delegated,
    ps.slug AS pipeline_slug,
    pt.version_policy,
    pinned.spec_hash AS pinned_version_hash,
    pt.runtime_input_keys,
    pt.retry_enabled,
    pt.retry_max_attempts,
    pt.retry_backoff_strategy,
    pt.retry_initial_delay_seconds,
    pt.retry_max_delay_seconds,
    pt.retry_jitter,
    pt.retryable_failure_kinds,
    pt.retry_max_elapsed_seconds,
    pt.schedule_cron,
    pt.schedule_timezone,
    pt.schedule_misfire_policy,
    pt.schedule_preflight_lead_minutes,
    pt.created_at AS trigger_created_at,
    pt.updated_at AS trigger_updated_at,
    last_fire.scheduled_fire_at AS last_scheduled_fire_at,
    last_preflight.scheduled_fire_at AS last_preflight_occurrence_at
FROM pipeline_triggers pt
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.id = pt.pipeline_id
    AND ps.project_id = p.id
    AND ps.deleted_at IS NULL
LEFT JOIN pipeline_versions pinned ON pinned.id = pt.pinned_pipeline_version_id
LEFT JOIN LATERAL (
    SELECT psf.scheduled_fire_at
    FROM pipeline_schedule_fires psf
    WHERE psf.pipeline_trigger_id = pt.id
        AND psf.trigger_revision = pt.revision
    ORDER BY psf.scheduled_fire_at DESC
    LIMIT 1
) last_fire ON true
LEFT JOIN LATERAL (
    SELECT pf.scheduled_fire_at
    FROM pipeline_schedule_preflights pf
    WHERE pf.pipeline_trigger_id = pt.id
        AND pf.trigger_revision = pt.revision
        AND pt.schedule_preflight_lead_minutes IS NOT NULL
    ORDER BY pf.scheduled_fire_at DESC
    LIMIT 1
) last_preflight ON true
WHERE pt.trigger_type = 'schedule'
    AND pt.enabled = true
    AND pt.schedule_cron IS NOT NULL
    AND pt.schedule_timezone IS NOT NULL
    AND pt.schedule_misfire_policy IS NOT NULL
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
ORDER BY o.slug, p.slug, e.slug, pt.slug;

-- name: ClaimSchedulePreflight :execrows
INSERT INTO pipeline_schedule_preflights (
    pipeline_trigger_id, trigger_revision, scheduled_fire_at, preflight_at, pipeline_slug
)
SELECT pt.id, pt.revision, sqlc.arg('scheduled_fire_at'), sqlc.arg('preflight_at'), ps.slug
FROM pipeline_triggers pt
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.id = pt.pipeline_id AND ps.project_id = p.id AND ps.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL AND pe.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug')
    AND pt.revision = sqlc.arg('trigger_revision')
    AND pt.trigger_type = 'schedule' AND pt.enabled
    AND pt.schedule_preflight_lead_minutes IS NOT NULL
ON CONFLICT (pipeline_trigger_id, trigger_revision, scheduled_fire_at) DO NOTHING;

-- name: BindSchedulePreflightWorker :execrows
UPDATE pipeline_schedule_preflights pf
SET worker_job_id = job.id
FROM pipeline_triggers pt
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN river_job job ON job.id = sqlc.arg('worker_job_id')::bigint
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL AND pe.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug')
    AND pt.trigger_type = 'schedule' AND pt.enabled
    AND pf.pipeline_trigger_id = pt.id AND pf.trigger_revision = pt.revision
    AND pf.trigger_revision = sqlc.arg('trigger_revision')
    AND pf.scheduled_fire_at = sqlc.arg('scheduled_fire_at')
    AND pf.completed_at IS NULL AND pf.worker_job_id IS NULL
    AND job.kind = 'pipeline_schedule_preflight'
    AND job.args @> jsonb_build_object('organization_slug', o.slug, 'project_slug', p.slug,
        'environment_slug', e.slug, 'trigger_slug', pt.slug, 'trigger_revision', pf.trigger_revision)
    AND CASE WHEN pg_input_is_valid(job.args->>'scheduled_fire_at', 'timestamp with time zone')
        THEN (job.args->>'scheduled_fire_at')::timestamptz = pf.scheduled_fire_at ELSE false END;

-- name: LoadPendingSchedulePreflight :one
SELECT
    pf.pipeline_slug,
    pt.version_policy,
    pinned.spec_hash AS pinned_version_hash,
    pf.pipeline_version_hash,
    pf.resolution_digest,
    pf.schema_refreshes,
    origin.pipeline_trigger_id IS NOT NULL AS standing_delegated,
    origin.pinned_resolution_digest AS standing_pinned_resolution_digest,
    pf.worker_job_id IS NOT NULL AS worker_bound,
    EXISTS (
        SELECT 1 FROM river_job job
        WHERE job.id = pf.worker_job_id AND job.id = sqlc.arg('worker_job_id')::bigint
            AND job.kind = 'pipeline_schedule_preflight' AND job.state = 'running'
            AND (origin.pipeline_trigger_id IS NULL OR NOT (job.metadata ? 'cancel_attempted_at'))
            AND job.args @> jsonb_build_object('organization_slug', o.slug, 'project_slug', p.slug,
                'environment_slug', e.slug, 'trigger_slug', pt.slug, 'trigger_revision', pf.trigger_revision)
            AND CASE WHEN pg_input_is_valid(job.args->>'scheduled_fire_at', 'timestamp with time zone')
                THEN (job.args->>'scheduled_fire_at')::timestamptz = pf.scheduled_fire_at ELSE false END
    ) AS owned_worker
FROM pipeline_schedule_preflights pf
JOIN pipeline_triggers pt ON pt.id = pf.pipeline_trigger_id AND pt.revision = pf.trigger_revision
LEFT JOIN pipeline_trigger_delegations origin ON (origin.pipeline_trigger_id, origin.trigger_revision) = (pt.id, pf.trigger_revision)
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.id = pt.pipeline_id AND ps.project_id = p.id AND ps.deleted_at IS NULL
LEFT JOIN pipeline_versions pinned ON pinned.id = pt.pinned_pipeline_version_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL AND pe.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug')
    AND pf.trigger_revision = sqlc.arg('trigger_revision')
    AND pf.scheduled_fire_at = sqlc.arg('scheduled_fire_at')
    AND pt.trigger_type = 'schedule' AND pt.enabled
    AND pt.schedule_preflight_lead_minutes IS NOT NULL
    AND pf.completed_at IS NULL
FOR UPDATE OF pf
FOR SHARE OF pt;

-- name: FindCurrentStandingPreflightSchemaSource :one
SELECT ds.id FROM data_sources ds
JOIN organizations org ON org.id = ds.organization_id
JOIN standing_preflight_schema_jobs bound ON (bound.job_id, bound.data_source_id) = (ds.schema_import_standing_job_id, ds.id)
JOIN pipeline_schedule_preflights pf ON (pf.pipeline_trigger_id, pf.trigger_revision, pf.scheduled_fire_at, pf.worker_job_id) =
    (bound.pipeline_trigger_id, bound.trigger_revision, bound.scheduled_fire_at, bound.preflight_job_id)
JOIN pipeline_triggers pt ON (pt.id, pt.revision) = (pf.pipeline_trigger_id, pf.trigger_revision)
JOIN project_environments pe ON pe.id = pt.project_environment_id AND pe.organization_id = org.id AND pe.deleted_at IS NULL
JOIN projects p ON p.id = pe.project_id AND p.organization_id = org.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = org.id AND e.deleted_at IS NULL
JOIN river_job parent ON parent.id = pf.worker_job_id
WHERE org.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
    AND pt.slug = sqlc.arg('trigger_slug') AND pt.revision = sqlc.arg('trigger_revision')
    AND pt.pipeline_slug = sqlc.arg('pipeline_slug') AND pt.enabled AND pt.trigger_type = 'schedule'
    AND ds.slug = sqlc.arg('data_source_slug') AND ds.deleted_at IS NULL AND pf.completed_at IS NULL
    AND pf.scheduled_fire_at = sqlc.arg('scheduled_fire_at') AND pf.scheduled_fire_at > clock_timestamp()
    AND parent.id = sqlc.arg('preflight_job_id')::bigint AND parent.kind = 'pipeline_schedule_preflight'
    AND parent.state = 'running' AND NOT (parent.metadata ? 'cancel_attempted_at')
    AND parent.args @> jsonb_build_object('organization_slug', org.slug, 'project_slug', p.slug,
        'environment_slug', e.slug, 'trigger_slug', pt.slug, 'trigger_revision', pf.trigger_revision)
    AND CASE WHEN pg_input_is_valid(parent.args->>'scheduled_fire_at', 'timestamp with time zone')
        THEN (parent.args->>'scheduled_fire_at')::timestamptz = pf.scheduled_fire_at ELSE false END;

-- name: SaveSchedulePreflight :execrows
UPDATE pipeline_schedule_preflights pf
SET pipeline_version_hash = sqlc.narg('pipeline_version_hash'),
    resolution_digest = sqlc.narg('resolution_digest'),
    schema_refreshes = sqlc.narg('schema_refreshes'),
    diagnostics = sqlc.arg('diagnostics'),
    completed_at = sqlc.narg('completed_at')
FROM pipeline_triggers pt
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL AND pe.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug')
    AND pt.enabled AND pt.trigger_type = 'schedule'
    AND pf.pipeline_trigger_id = pt.id AND pf.trigger_revision = pt.revision
    AND pf.trigger_revision = sqlc.arg('trigger_revision')
    AND pf.scheduled_fire_at = sqlc.arg('scheduled_fire_at')
    AND pf.completed_at IS NULL;

-- name: ListUpcomingSchedulePreflights :many
SELECT
    pf.trigger_revision,
    pf.pipeline_slug,
    pf.scheduled_fire_at,
    pf.preflight_at,
    pf.pipeline_version_hash,
    pf.diagnostics,
    pf.completed_at
FROM pipeline_schedule_preflights pf
JOIN pipeline_triggers pt ON pt.id = pf.pipeline_trigger_id AND pt.revision = pf.trigger_revision
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL AND pe.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug')
    AND pt.enabled AND pt.trigger_type = 'schedule'
    AND pf.scheduled_fire_at > NOW()
ORDER BY pf.scheduled_fire_at ASC
LIMIT 20;

-- name: ClaimScheduleFire :one
WITH target AS (
    SELECT
        pt.id AS pipeline_trigger_id,
        pe.id AS project_environment_id,
        ps.slug AS pipeline_slug,
        pt.version_policy,
        pinned.spec_hash AS pinned_version_hash,
        pt.runtime_input_keys,
        pt.retry_enabled,
        pt.retry_max_attempts,
        pt.retry_backoff_strategy,
        pt.retry_initial_delay_seconds,
        pt.retry_max_delay_seconds,
        pt.retry_jitter,
        pt.retryable_failure_kinds,
        pt.retry_max_elapsed_seconds,
        pt.schedule_cron,
        pt.schedule_timezone,
        pt.schedule_misfire_policy
    FROM pipeline_triggers pt
    JOIN project_environments pe ON pe.id = pt.project_environment_id
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
    JOIN pipeline_specs ps ON ps.id = pt.pipeline_id
        AND ps.project_id = p.id
        AND ps.deleted_at IS NULL
    LEFT JOIN pipeline_versions pinned ON pinned.id = pt.pinned_pipeline_version_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
        AND pt.slug = sqlc.arg('trigger_slug')
        AND pt.revision = sqlc.arg('trigger_revision')
        AND pt.trigger_type = 'schedule'
        AND pt.enabled = true
),
inserted AS (
    INSERT INTO pipeline_schedule_fires (
        project_environment_id,
        pipeline_trigger_id,
        fire_slug,
        trigger_revision,
        pipeline_slug,
        version_policy,
        pinned_version_hash,
        runtime_input_keys,
        retry_enabled,
        retry_max_attempts,
        retry_backoff_strategy,
        retry_initial_delay_seconds,
        retry_max_delay_seconds,
        retry_jitter,
        retryable_failure_kinds,
        retry_max_elapsed_seconds,
        schedule_cron,
        schedule_timezone,
        schedule_misfire_policy,
        scheduled_fire_at,
        actual_fire_at,
        misfire_result,
        status
    )
    SELECT
        target.project_environment_id,
        target.pipeline_trigger_id,
        sqlc.arg('fire_slug'),
        sqlc.arg('trigger_revision'),
        target.pipeline_slug,
        target.version_policy,
        target.pinned_version_hash,
        target.runtime_input_keys,
        target.retry_enabled,
        target.retry_max_attempts,
        target.retry_backoff_strategy,
        target.retry_initial_delay_seconds,
        target.retry_max_delay_seconds,
        target.retry_jitter,
        target.retryable_failure_kinds,
        target.retry_max_elapsed_seconds,
        target.schedule_cron,
        target.schedule_timezone,
        target.schedule_misfire_policy,
        sqlc.arg('scheduled_fire_at'),
        sqlc.arg('actual_fire_at'),
        sqlc.arg('misfire_result'),
        'claimed'
    FROM target
    ON CONFLICT (pipeline_trigger_id, trigger_revision, scheduled_fire_at) DO NOTHING
    RETURNING fire_slug
)
SELECT
    EXISTS (SELECT 1 FROM inserted) AS claimed,
    COALESCE(
        (SELECT fire_slug FROM inserted),
        (
            SELECT psf.fire_slug
            FROM pipeline_schedule_fires psf
            JOIN target ON target.pipeline_trigger_id = psf.pipeline_trigger_id
            WHERE psf.trigger_revision = sqlc.arg('trigger_revision')
                AND psf.scheduled_fire_at = sqlc.arg('scheduled_fire_at')
        ),
        ''
    ) AS fire_slug;

-- name: LoadClaimedScheduleFire :one
SELECT
    o.slug AS org_slug,
    p.slug AS project_slug,
    e.slug AS environment_slug,
    pt.slug AS trigger_slug,
    psf.fire_slug,
    psf.status,
    psf.trigger_revision,
    EXISTS (
        SELECT 1 FROM pipeline_trigger_delegations d
        WHERE (d.pipeline_trigger_id, d.trigger_revision) = (pt.id, psf.trigger_revision)
    ) AS standing_delegated,
    psf.pipeline_slug,
    psf.version_policy,
    psf.pinned_version_hash,
    psf.runtime_input_keys,
    psf.retry_enabled,
    psf.retry_max_attempts,
    psf.retry_backoff_strategy,
    psf.retry_initial_delay_seconds,
    psf.retry_max_delay_seconds,
    psf.retry_jitter,
    psf.retryable_failure_kinds,
    psf.retry_max_elapsed_seconds,
    psf.schedule_cron,
    psf.schedule_timezone,
    psf.schedule_misfire_policy,
    psf.scheduled_fire_at,
    psf.actual_fire_at,
    psf.misfire_result,
    pt.created_at AS trigger_created_at
FROM pipeline_schedule_fires psf
JOIN pipeline_triggers pt ON pt.id = psf.pipeline_trigger_id
JOIN project_environments pe ON pe.id = psf.project_environment_id
    AND pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = p.id
    AND ps.slug = psf.pipeline_slug
    AND ps.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug')
    AND psf.trigger_revision = sqlc.arg('trigger_revision')
    AND psf.scheduled_fire_at = sqlc.arg('scheduled_fire_at')
    AND psf.status IN ('claimed','running');

-- name: MarkScheduleFireRunning :execrows
UPDATE pipeline_schedule_fires psf
SET
    status = 'running',
    updated_at = NOW()
FROM pipeline_triggers pt
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = p.id
WHERE psf.pipeline_trigger_id = pt.id
    AND psf.project_environment_id = pe.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND ps.slug = psf.pipeline_slug
    AND ps.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug')
    AND psf.trigger_revision = sqlc.arg('trigger_revision')
    AND psf.scheduled_fire_at = sqlc.arg('scheduled_fire_at')
    AND psf.status = 'claimed';

-- name: CompleteScheduleFire :execrows
UPDATE pipeline_schedule_fires psf
SET
    status = sqlc.arg('status'),
    run_slug = sqlc.narg('run_slug'),
    source_event_slug = sqlc.narg('source_event_slug'),
    error_summary = sqlc.narg('error_summary'),
    updated_at = NOW()
FROM pipeline_triggers pt
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
WHERE psf.pipeline_trigger_id = pt.id
    AND psf.project_environment_id = pe.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND pt.slug = sqlc.arg('trigger_slug')
    AND psf.trigger_revision = sqlc.arg('trigger_revision')
    AND psf.scheduled_fire_at = sqlc.arg('scheduled_fire_at')
    AND psf.status IN ('claimed', 'running');

-- name: ListScheduleFiresForTrigger :many
SELECT
    psf.fire_slug,
    pt.slug AS trigger_slug,
    psf.trigger_revision,
    psf.pipeline_slug,
    psf.scheduled_fire_at,
    psf.actual_fire_at,
    psf.status,
    psf.misfire_result,
    psf.run_slug,
    psf.source_event_slug,
    psf.error_summary,
    psf.created_at,
    psf.updated_at,
    pf.preflight_at,
    pf.pipeline_version_hash AS preflight_version_hash,
    pf.diagnostics AS preflight_diagnostics,
    pf.completed_at AS preflight_completed_at,
    (pf.preflight_at IS NOT NULL AND pf.completed_at IS NULL AND (NOT pt.enabled OR pt.revision <> pf.trigger_revision)) AS preflight_cancelled
FROM pipeline_schedule_fires psf
JOIN pipeline_triggers pt ON pt.id = psf.pipeline_trigger_id
    AND pt.project_environment_id = psf.project_environment_id
JOIN project_environments pe ON pe.id = psf.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
LEFT JOIN pipeline_schedule_preflights pf ON pf.pipeline_trigger_id = psf.pipeline_trigger_id
    AND pf.trigger_revision = psf.trigger_revision
    AND pf.scheduled_fire_at = psf.scheduled_fire_at
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND pt.slug = sqlc.arg('trigger_slug')
    AND (
        sqlc.narg('cursor_slug')::text IS NULL
        OR (
            (
                sqlc.arg('order_dir') = 'asc'
                AND (psf.scheduled_fire_at, psf.fire_slug) > (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
            OR (
                sqlc.arg('order_dir') = 'desc'
                AND (psf.scheduled_fire_at, psf.fire_slug) < (
                    sqlc.narg('cursor_timestamp')::timestamptz,
                    sqlc.narg('cursor_slug')::text
                )
            )
        )
    )
ORDER BY
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN psf.scheduled_fire_at
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN psf.scheduled_fire_at
    END DESC,
    CASE
        WHEN sqlc.arg('order_dir') = 'asc' THEN psf.fire_slug
    END ASC,
    CASE
        WHEN sqlc.arg('order_dir') = 'desc' THEN psf.fire_slug
    END DESC
LIMIT sqlc.arg('limit_count');

-- name: RecordTriggerRetryAttempt :one
WITH target AS (
    SELECT
        pt.id AS pipeline_trigger_id,
        NULL::text AS completion_trigger_slug,
        pe.id AS project_environment_id
    FROM pipeline_triggers pt
    JOIN project_environments pe ON pe.id = pt.project_environment_id
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
        AND pt.slug = sqlc.arg('trigger_slug') AND sqlc.arg('source_type')::text <> 'completion'
    UNION ALL
    SELECT NULL::bigint AS pipeline_trigger_id, snapshot.trigger_slug::text AS completion_trigger_slug, snapshot.project_environment_id
    FROM pipeline_completion_snapshots snapshot
    JOIN organizations o ON o.id = snapshot.organization_id
    JOIN project_environments pe ON pe.id = snapshot.project_environment_id
    JOIN projects p ON p.id = pe.project_id AND p.organization_id = o.id
    JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND (sqlc.arg('status')::text IN ('skipped', 'exhausted') OR (pe.deleted_at IS NULL AND e.deleted_at IS NULL))
        AND sqlc.arg('source_type')::text = 'completion' AND snapshot.state = 'accepted'
        AND COALESCE(snapshot.child_run_slug, '') = sqlc.arg('root_run_slug')::text
        AND snapshot.trigger_slug = sqlc.arg('trigger_slug') AND snapshot.trigger_revision = sqlc.arg('trigger_revision')
        AND snapshot.downstream_pipeline_slug = sqlc.arg('pipeline_slug') AND COALESCE(snapshot.selected_version_hash, '') = sqlc.arg('pipeline_version_spec_hash')::text
),
inserted AS (
    INSERT INTO pipeline_trigger_retry_attempts (
        project_environment_id,
        pipeline_trigger_id,
        completion_trigger_slug,
        attempt_slug,
        status,
        decision_reason,
        trigger_revision,
        pipeline_slug,
        version_policy,
        pinned_version_hash,
        pipeline_version_spec_hash,
        runtime_input_keys,
        retry_enabled,
        retry_max_attempts,
        retry_backoff_strategy,
        retry_initial_delay_seconds,
        retry_max_delay_seconds,
        retry_jitter,
        retryable_failure_kinds,
        retry_max_elapsed_seconds,
        source_type,
        source_summary,
        source_entrypoint,
        source_actor_type,
        source_actor_slug,
        source_request_id,
        source_trace_id,
        source_event_slug,
        source_parameter_keys,
        source_schedule_trigger_slug,
        source_schedule_trigger_revision,
        source_schedule_cron,
        source_schedule_timezone,
        source_schedule_scheduled_fire_at,
        source_schedule_actual_fire_at,
        source_schedule_misfire_result,
        root_run_slug,
        retry_of_run_slug,
        run_slug,
        attempt_number,
        failure_kind,
        scheduled_at,
        enqueued_at
    )
    SELECT
        target.project_environment_id,
        target.pipeline_trigger_id,
        target.completion_trigger_slug,
        sqlc.arg('attempt_slug'),
        sqlc.arg('status'),
        sqlc.narg('decision_reason'),
        sqlc.arg('trigger_revision'),
        sqlc.arg('pipeline_slug'),
        sqlc.arg('version_policy'),
        sqlc.narg('pinned_version_hash'),
        sqlc.arg('pipeline_version_spec_hash'),
        COALESCE(sqlc.arg('runtime_input_keys')::text[], '{}'::text[]),
        sqlc.arg('retry_enabled'),
        sqlc.arg('retry_max_attempts'),
        sqlc.arg('retry_backoff_strategy'),
        sqlc.arg('retry_initial_delay_seconds'),
        sqlc.arg('retry_max_delay_seconds'),
        sqlc.arg('retry_jitter'),
        sqlc.arg('retryable_failure_kinds')::text[],
        sqlc.narg('retry_max_elapsed_seconds')::integer,
        sqlc.arg('source_type'),
        sqlc.arg('source_summary'),
        sqlc.arg('source_entrypoint'),
        sqlc.arg('source_actor_type'),
        sqlc.narg('source_actor_slug'),
        sqlc.narg('source_request_id'),
        sqlc.narg('source_trace_id'),
        sqlc.narg('source_event_slug'),
        sqlc.arg('source_parameter_keys')::text[],
        sqlc.narg('source_schedule_trigger_slug'),
        sqlc.narg('source_schedule_trigger_revision')::bigint,
        sqlc.narg('source_schedule_cron'),
        sqlc.narg('source_schedule_timezone'),
        sqlc.narg('source_schedule_scheduled_fire_at')::timestamptz,
        sqlc.narg('source_schedule_actual_fire_at')::timestamptz,
        sqlc.narg('source_schedule_misfire_result'),
        sqlc.arg('root_run_slug'),
        sqlc.arg('retry_of_run_slug'),
        sqlc.arg('run_slug'),
        sqlc.arg('attempt_number'),
        sqlc.narg('failure_kind'),
        sqlc.arg('scheduled_at'),
        CASE WHEN sqlc.arg('status') = 'queued' THEN NOW() ELSE NULL END
    FROM target
    ON CONFLICT (project_environment_id, attempt_slug) DO UPDATE
    SET updated_at = EXCLUDED.updated_at
    RETURNING *
)
SELECT * FROM inserted
UNION ALL
SELECT ptra.*
FROM pipeline_trigger_retry_attempts ptra
JOIN target ON target.project_environment_id = ptra.project_environment_id
WHERE ptra.attempt_slug = sqlc.arg('attempt_slug')
LIMIT 1;

-- name: ListTriggerRetryAttemptsForRun :many
-- Historical retry reads intentionally do not filter environments.deleted_at.
-- Deleting an environment catalog row must not hide persisted run/retry history.
WITH target_run AS (
    SELECT
        pr.project_environment_id,
        p.organization_id,
        COALESCE(NULLIF(pr.source_root_run_slug, ''), pr.run_slug) AS root_run_slug
    FROM
        pipeline_runs pr
        JOIN project_environments pe ON pr.project_environment_id = pe.id
        JOIN projects p ON pe.project_id = p.id
        JOIN organizations o ON p.organization_id = o.id
        JOIN environments e ON pe.environment_id = e.id
        JOIN pipeline_specs ps ON ps.project_id = pe.project_id
            AND ps.slug = pr.pipeline_slug
            AND ps.deleted_at IS NULL
    WHERE
        o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND pr.run_slug = sqlc.arg('run_slug')
)
SELECT
    ptra.attempt_slug,
    ptra.status,
    ptra.decision_reason,
    COALESCE(pt.slug, ptra.completion_trigger_slug)::text AS trigger_slug,
    COALESCE(pt.id, snapshot.trigger_id, 0)::bigint AS trigger_id,
    ptra.trigger_revision,
    ptra.pipeline_slug,
    ptra.root_run_slug,
    COALESCE(root_run.id, 0)::bigint AS root_run_id,
    ptra.retry_of_run_slug,
    COALESCE(previous_run.id, 0)::bigint AS retry_of_run_id,
    ptra.run_slug,
    COALESCE(retry_run.id, 0)::bigint AS run_id,
    ptra.attempt_number,
    ptra.failure_kind,
    ptra.source_event_slug,
    ptra.scheduled_at,
    ptra.enqueued_at,
    ptra.started_at,
    ptra.completed_at,
    ptra.error_summary,
    ptra.created_at,
    ptra.updated_at
FROM
    pipeline_trigger_retry_attempts ptra
    JOIN target_run ON target_run.project_environment_id = ptra.project_environment_id
        AND target_run.root_run_slug = ptra.root_run_slug
    LEFT JOIN pipeline_triggers pt ON pt.id = ptra.pipeline_trigger_id
        AND pt.project_environment_id = ptra.project_environment_id
    LEFT JOIN pipeline_completion_snapshots snapshot ON ptra.source_type = 'completion'
        AND snapshot.organization_id = target_run.organization_id
        AND snapshot.project_environment_id = ptra.project_environment_id
        AND snapshot.child_run_slug = ptra.root_run_slug
        AND snapshot.trigger_slug = ptra.completion_trigger_slug AND snapshot.trigger_revision = ptra.trigger_revision
    LEFT JOIN pipeline_runs root_run ON root_run.project_environment_id = ptra.project_environment_id
        AND root_run.run_slug = ptra.root_run_slug AND root_run.pipeline_slug = ptra.pipeline_slug
        AND root_run.created_at <= ptra.created_at
    LEFT JOIN pipeline_runs previous_run ON previous_run.project_environment_id = ptra.project_environment_id
        AND previous_run.run_slug = ptra.retry_of_run_slug AND previous_run.pipeline_slug = ptra.pipeline_slug
        AND previous_run.created_at <= ptra.created_at
        AND COALESCE(NULLIF(previous_run.source_root_run_slug, ''), previous_run.run_slug) = ptra.root_run_slug
    LEFT JOIN pipeline_runs retry_run ON retry_run.project_environment_id = ptra.project_environment_id
        AND retry_run.run_slug = ptra.run_slug AND retry_run.pipeline_slug = ptra.pipeline_slug
        AND retry_run.source_root_run_slug = ptra.root_run_slug
ORDER BY
    ptra.attempt_number ASC,
    ptra.created_at ASC,
    ptra.id ASC;

-- name: LoadTriggerRetryAttemptForExecution :one
SELECT
    ptra.*,
    o.slug AS org_slug,
    p.slug AS project_slug,
    e.slug AS environment_slug,
    pt.slug AS trigger_slug,
    EXISTS (
        SELECT 1 FROM pipeline_trigger_delegations d
        WHERE (d.pipeline_trigger_id, d.trigger_revision) = (pt.id, ptra.trigger_revision)
    ) AS standing_delegated
FROM pipeline_trigger_retry_attempts ptra
JOIN pipeline_triggers pt ON pt.id = ptra.pipeline_trigger_id
    AND pt.project_environment_id = ptra.project_environment_id
JOIN project_environments pe ON pe.id = ptra.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = p.id
    AND ps.slug = ptra.pipeline_slug
    AND ps.deleted_at IS NULL
JOIN pipeline_versions pv ON pv.project_id = p.id
    AND pv.pipeline_slug = ptra.pipeline_slug
    AND pv.spec_hash = ptra.pipeline_version_spec_hash
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND ptra.attempt_slug = sqlc.arg('attempt_slug')
    AND ptra.status IN ('queued','running');

-- name: MarkTriggerRetryAttemptRunning :execrows
UPDATE pipeline_trigger_retry_attempts ptra
SET
    status = 'running',
    started_at = NOW(),
    updated_at = NOW()
FROM project_environments pe
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
JOIN pipeline_triggers pt ON pt.project_environment_id = pe.id
JOIN pipeline_specs ps ON ps.project_id = p.id
    AND ps.deleted_at IS NULL
JOIN pipeline_versions pv ON pv.project_id = p.id
WHERE ptra.project_environment_id = pe.id
    AND pt.id = ptra.pipeline_trigger_id
    AND pt.project_environment_id = ptra.project_environment_id
    AND ps.slug = ptra.pipeline_slug
    AND pv.pipeline_slug = ptra.pipeline_slug
    AND pv.spec_hash = ptra.pipeline_version_spec_hash
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND e.deleted_at IS NULL
    AND pe.deleted_at IS NULL
    AND ptra.attempt_slug = sqlc.arg('attempt_slug')
    AND ptra.status = 'queued';

-- name: CompleteTriggerRetryAttempt :execrows
UPDATE pipeline_trigger_retry_attempts ptra
SET
    status = sqlc.arg('status'),
    decision_reason = CASE sqlc.arg('status')
        WHEN 'exhausted' THEN 'max_elapsed_exhausted'
        WHEN 'skipped' THEN COALESCE(ptra.decision_reason, 'execution_not_admitted')
        ELSE ptra.decision_reason END,
    source_event_slug = COALESCE(sqlc.narg('source_event_slug'), ptra.source_event_slug),
    error_summary = sqlc.narg('error_summary'),
    completed_at = NOW(),
    updated_at = NOW()
FROM project_environments pe
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
WHERE ptra.project_environment_id = pe.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND ptra.attempt_slug = sqlc.arg('attempt_slug')
    AND ptra.status = 'running';

-- =====================
-- Drift Impact Reports
-- =====================

-- name: SupersedeOpenDriftImpactReports :exec
WITH target AS (
    SELECT
        ps.id AS pipeline_spec_id,
        ds.id AS data_source_id
    FROM organizations o
    LEFT JOIN projects p ON p.organization_id = o.id
        AND p.slug = sqlc.narg('project_slug')::text
    LEFT JOIN pipeline_specs ps ON ps.project_id = p.id
        AND ps.slug = sqlc.narg('pipeline_slug')::text
        AND ps.deleted_at IS NULL
    LEFT JOIN data_sources ds ON ds.organization_id = o.id
        AND ds.slug = sqlc.narg('data_source_slug')::text
        AND ds.deleted_at IS NULL
    WHERE o.slug = sqlc.arg('org_slug')
)
UPDATE drift_impact_reports r
SET status = 'superseded',
    superseded_at = NOW()
FROM target
WHERE r.report_type = sqlc.arg('report_type')
    AND r.status = 'open'
    AND (
        EXISTS (
            SELECT 1
            FROM pipeline_specs scoped_ps
            JOIN projects scoped_p ON scoped_p.id = scoped_ps.project_id
            JOIN organizations scoped_o ON scoped_o.id = scoped_p.organization_id
            WHERE scoped_ps.id = r.pipeline_spec_id
                AND scoped_o.slug = sqlc.arg('org_slug')
        )
        OR EXISTS (
            SELECT 1
            FROM data_sources scoped_ds
            JOIN organizations scoped_o ON scoped_o.id = scoped_ds.organization_id
            WHERE scoped_ds.id = r.data_source_id
                AND scoped_o.slug = sqlc.arg('org_slug')
        )
    )
    AND (sqlc.narg('pipeline_slug')::text IS NULL OR r.pipeline_spec_id = target.pipeline_spec_id)
    AND (sqlc.narg('data_source_slug')::text IS NULL OR r.data_source_id = target.data_source_id);

-- name: CreateDriftImpactReport :one
WITH target AS (
    SELECT
        ps.id AS pipeline_spec_id,
        ds.id AS data_source_id
    FROM organizations o
    LEFT JOIN projects p ON p.organization_id = o.id
        AND p.slug = sqlc.narg('project_slug')::text
    LEFT JOIN pipeline_specs ps ON ps.project_id = p.id
        AND ps.slug = sqlc.narg('pipeline_slug')::text
        AND ps.deleted_at IS NULL
    LEFT JOIN data_sources ds ON ds.organization_id = o.id
        AND ds.slug = sqlc.narg('data_source_slug')::text
        AND ds.deleted_at IS NULL
    WHERE o.slug = sqlc.arg('org_slug')
)
INSERT INTO drift_impact_reports (
    pipeline_spec_id,
    data_source_id,
    slug,
    report_type,
    status,
    severity,
    summary,
    changes,
    impacts
)
SELECT
    target.pipeline_spec_id,
    target.data_source_id,
    sqlc.arg('slug'),
    sqlc.arg('report_type'),
    sqlc.arg('status'),
    sqlc.arg('severity'),
    sqlc.arg('summary'),
    sqlc.arg('changes')::jsonb,
    sqlc.arg('impacts')::jsonb
FROM target
WHERE (
        target.pipeline_spec_id IS NOT NULL
        AND target.data_source_id IS NULL
    )
    OR (
        target.pipeline_spec_id IS NULL
        AND target.data_source_id IS NOT NULL
    )
RETURNING *;

-- name: FindDriftImpactReportBySlug :one
SELECT
    r.*,
    COALESCE(p.slug, sqlc.arg('project_slug')::text) AS project_slug,
    COALESCE(ps.slug, '') AS pipeline_slug,
    COALESCE(ds.slug, '') AS data_source_slug
FROM drift_impact_reports r
LEFT JOIN pipeline_specs ps ON ps.id = r.pipeline_spec_id
LEFT JOIN projects p ON p.id = ps.project_id
LEFT JOIN data_sources ds ON ds.id = r.data_source_id
LEFT JOIN organizations po ON po.id = p.organization_id
LEFT JOIN organizations dso ON dso.id = ds.organization_id
WHERE (po.slug = sqlc.arg('org_slug') OR dso.slug = sqlc.arg('org_slug'))
    AND r.slug = sqlc.arg('report_slug')
    AND (
        p.slug = sqlc.arg('project_slug')::text
        OR (
            r.pipeline_spec_id IS NULL
            AND EXISTS (
                SELECT 1
                FROM data_source_bindings dsb
                JOIN project_environments pe ON pe.id = dsb.project_environment_id
                JOIN environments e ON e.id = pe.environment_id
                JOIN projects bound_p ON bound_p.id = pe.project_id
                WHERE dsb.data_source_id = r.data_source_id
                    AND pe.deleted_at IS NULL
                    AND e.deleted_at IS NULL
                    AND bound_p.slug = sqlc.arg('project_slug')::text
                    AND bound_p.organization_id = COALESCE(po.id, dso.id)
            )
        )
    );

-- name: ListDriftImpactReports :many
SELECT
    r.*,
    COALESCE(p.slug, sqlc.narg('project_slug')::text, '') AS project_slug,
    COALESCE(ps.slug, '') AS pipeline_slug,
    COALESCE(ds.slug, '') AS data_source_slug
FROM drift_impact_reports r
LEFT JOIN pipeline_specs ps ON ps.id = r.pipeline_spec_id
LEFT JOIN projects p ON p.id = ps.project_id
LEFT JOIN data_sources ds ON ds.id = r.data_source_id
LEFT JOIN organizations po ON po.id = p.organization_id
LEFT JOIN organizations dso ON dso.id = ds.organization_id
WHERE (po.slug = sqlc.arg('org_slug') OR dso.slug = sqlc.arg('org_slug'))
    AND (
        sqlc.narg('project_slug')::text IS NULL
        OR p.slug = sqlc.narg('project_slug')::text
        OR (
            r.pipeline_spec_id IS NULL
            AND EXISTS (
                SELECT 1
                FROM data_source_bindings dsb
                JOIN project_environments pe ON pe.id = dsb.project_environment_id
                JOIN environments e ON e.id = pe.environment_id
                JOIN projects bound_p ON bound_p.id = pe.project_id
                WHERE dsb.data_source_id = r.data_source_id
                    AND pe.deleted_at IS NULL
                    AND e.deleted_at IS NULL
                    AND bound_p.slug = sqlc.narg('project_slug')::text
                    AND bound_p.organization_id = COALESCE(po.id, dso.id)
            )
        )
    )
    AND (sqlc.narg('pipeline_slug')::text IS NULL OR ps.slug = sqlc.narg('pipeline_slug')::text)
    AND (sqlc.narg('data_source_slug')::text IS NULL OR ds.slug = sqlc.narg('data_source_slug')::text)
    AND (sqlc.narg('status')::text IS NULL OR r.status = sqlc.narg('status')::text)
    AND (sqlc.narg('severity')::text IS NULL OR r.severity = sqlc.narg('severity')::text)
ORDER BY r.created_at DESC, r.slug ASC
LIMIT sqlc.arg('limit_count');

-- name: CreatePipelineValidationResult :one
WITH target AS (
    SELECT
        p.id AS project_id,
        pe.id AS project_environment_id,
        ps.id AS pipeline_id,
        ps.current_version_id AS pipeline_version_id,
        ps.spec_hash AS pipeline_spec_hash,
        current_version.spec_hash AS current_version_spec_hash
    FROM organizations o
    JOIN projects p ON p.organization_id = o.id
    JOIN project_environments pe ON pe.project_id = p.id
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
    JOIN pipeline_specs ps ON ps.project_id = p.id
        AND ps.slug = sqlc.arg('pipeline_slug')
        AND ps.deleted_at IS NULL
    LEFT JOIN pipeline_versions current_version ON current_version.id = ps.current_version_id
    WHERE o.slug = sqlc.arg('org_slug')
        AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
        AND pe.deleted_at IS NULL
),
inserted AS (
    INSERT INTO pipeline_validation_results (
        project_id,
        project_environment_id,
        pipeline_id,
        pipeline_version_id,
        validation_slug,
        pipeline_slug,
        source,
        valid,
        spec_hash,
        diagnostics,
        impact_report_slug,
        impact_pipeline_id
    )
    SELECT
        target.project_id,
        target.project_environment_id,
        target.pipeline_id,
        target.pipeline_version_id,
        sqlc.arg('validation_slug'),
        sqlc.arg('pipeline_slug'),
        sqlc.arg('source'),
        sqlc.arg('valid'),
        COALESCE(sqlc.narg('spec_hash')::text, target.pipeline_spec_hash, target.current_version_spec_hash),
        sqlc.arg('diagnostics')::jsonb,
        sqlc.narg('impact_report_slug')::text,
        CASE WHEN sqlc.narg('impact_report_slug')::text IS NOT NULL THEN target.pipeline_id END
    FROM target
    RETURNING *
)
SELECT
    inserted.*,
    o.slug AS org_slug,
    p.slug AS project_slug,
    e.slug AS environment_slug
FROM inserted
JOIN project_environments pe ON pe.id = inserted.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id;

-- name: FindPipelineValidationResultBySlug :one
SELECT
    r.*,
    o.slug AS org_slug,
    p.slug AS project_slug,
    e.slug AS environment_slug
FROM pipeline_validation_results r
JOIN project_environments pe ON pe.id = r.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND r.validation_slug = sqlc.arg('validation_slug');

-- name: ListPipelineValidationResults :many
SELECT
    r.*,
    o.slug AS org_slug,
    p.slug AS project_slug,
    e.slug AS environment_slug
FROM pipeline_validation_results r
JOIN project_environments pe ON pe.id = r.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND (
        sqlc.narg('pipeline_slug')::text IS NULL
        OR EXISTS (
            SELECT 1
            FROM pipeline_specs ps
            WHERE ps.project_id = p.id
                AND ps.slug = sqlc.narg('pipeline_slug')::text
                AND ps.deleted_at IS NULL
                AND r.pipeline_id = ps.id
        )
    )
ORDER BY r.created_at DESC, r.validation_slug DESC
LIMIT sqlc.arg('limit_count');

-- name: FindProofCandidateReceiptTarget :one
SELECT
    c.*,
    settings.compare_deployed,
    m.organization_id,
    m.project_id,
    m.project_environment_id,
    m.provider_connection_id,
    m.repository_id,
    m.target_ref,
    m.pipeline_path,
    o.slug AS organization_slug,
    p.slug AS project_slug,
    e.slug AS environment_slug,
    ds.slug AS provider_connection_slug
FROM proof_change_candidates c
JOIN eligible_proof_candidate_mappings m ON m.id = c.mapping_id
    AND m.organization_id = c.organization_id
    AND (NOT m.delegated OR m.id=sqlc.arg('admitted_mapping_id')::bigint)
JOIN proof_change_candidate_mappings settings ON settings.id = m.id
    AND settings.organization_id = m.organization_id
JOIN organizations o ON o.id = m.organization_id
JOIN projects p ON p.id = m.project_id
    AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = m.project_environment_id
    AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
JOIN data_sources ds ON ds.id = m.data_source_id
    AND ds.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug')
    AND c.slug = sqlc.arg('candidate_slug')
    AND (NOT settings.compare_deployed OR (
        c.closed_at IS NULL AND NOT EXISTS (
            SELECT 1 FROM proof_change_candidates newer
            WHERE newer.organization_id = c.organization_id
                AND newer.mapping_id = c.mapping_id
                AND newer.change_request_id = c.change_request_id
                AND (newer.created_at, newer.id) > (c.created_at, c.id)
        )
    ));

-- name: LockProofReceiptTarget :exec
SELECT pg_advisory_xact_lock(hashtextextended(sqlc.arg('target_key'), 0));

-- name: CreateProofEvidence :one
WITH inserted AS (
INSERT INTO proof_evidence (
    organization_id,
    project_id,
    project_environment_id,
    mapping_id,
    candidate_id,
    spec_hash,
    binding_fingerprint,
    capability_fingerprint,
    kind,
    digest,
    source_identifier,
    observed_at,
    expires_at
) VALUES (
    sqlc.arg('organization_id'),
    sqlc.arg('project_id'),
    sqlc.arg('project_environment_id'),
    sqlc.arg('mapping_id'),
    sqlc.arg('candidate_id'),
    sqlc.arg('spec_hash'),
    sqlc.arg('binding_fingerprint'),
    sqlc.arg('capability_fingerprint'),
    sqlc.arg('kind'),
    sqlc.arg('digest'),
    sqlc.arg('source_identifier'),
    sqlc.arg('observed_at'),
    sqlc.narg('expires_at')
)
ON CONFLICT (organization_id, candidate_id, digest) DO NOTHING
RETURNING *
)
SELECT * FROM inserted
UNION ALL
SELECT existing.*
FROM proof_evidence existing
WHERE existing.organization_id = sqlc.arg('organization_id')
    AND existing.candidate_id = sqlc.arg('candidate_id')
    AND existing.digest = sqlc.arg('digest')
    AND NOT EXISTS (SELECT 1 FROM inserted)
LIMIT 1;

-- name: FindLatestProofReceiptForChange :one
SELECT r.id, r.slug
FROM proof_receipts r
JOIN proof_change_candidates prior ON prior.id = r.candidate_id
    AND prior.organization_id = r.organization_id
WHERE r.receipt->'operational' IS NULL
    AND (r.delegated_publication_job_id IS NOT NULL) = sqlc.arg('delegated_publication')::boolean
    AND LEAST(r.retain_until, r.created_at + interval '168 hours') > statement_timestamp()
    AND r.organization_id = sqlc.arg('organization_id')
    AND r.mapping_id = sqlc.arg('mapping_id')
    AND prior.change_request_id = sqlc.arg('change_request_id')
    AND (
        prior.id = sqlc.arg('candidate_id')
        OR prior.id = sqlc.arg('supersedes_candidate_id')
    )
    AND r.receipt_key <> sqlc.arg('receipt_key')
ORDER BY (prior.id = sqlc.arg('candidate_id')) DESC, r.created_at DESC, r.id DESC
LIMIT 1;

-- name: CreateProofReceipt :one
WITH inserted AS (
    INSERT INTO proof_receipts (
        organization_id,
        project_id,
        project_environment_id,
        mapping_id,
        candidate_id,
        evidence_id,
        slug,
        receipt_key,
        spec_hash,
        binding_fingerprint,
        capability_fingerprint,
        compiler_version,
        policy_version,
        aggregate_verdict,
        receipt,
        delegated_publication_job_id,
        supersedes_receipt_id,
        created_at,
        retain_until
    ) SELECT
        sqlc.arg('organization_id'),
        sqlc.arg('project_id'),
        sqlc.arg('project_environment_id'),
        sqlc.arg('mapping_id'),
        sqlc.arg('candidate_id'),
        sqlc.arg('evidence_id'),
        sqlc.arg('receipt_slug'),
        sqlc.arg('receipt_key'),
        sqlc.arg('spec_hash'),
        sqlc.arg('binding_fingerprint'),
        sqlc.arg('capability_fingerprint'),
        sqlc.arg('compiler_version'),
        sqlc.arg('policy_version'),
        sqlc.arg('aggregate_verdict'),
        sqlc.arg('receipt')::jsonb,
        CASE WHEN sqlc.arg('delegated_publication')::boolean THEN 0::bigint END,
        sqlc.narg('supersedes_receipt_id'),
        sqlc.arg('created_at'),
        sqlc.arg('retain_until')
    WHERE NOT EXISTS (
        SELECT 1 FROM events event
        WHERE event.organization_id = sqlc.arg('organization_id')
            AND event.event_class = 'security_audit' AND event.action = 'delete'
            AND event.metadata->>'proof_receipt_key' = sqlc.arg('receipt_key')
    )
    ON CONFLICT (organization_id, receipt_key) DO NOTHING
    RETURNING *
), fenced AS (
    -- Change the prior row version so an older deployment snapshot cannot lock it.
    UPDATE proof_receipts prior SET retain_until = prior.retain_until
    FROM inserted
    WHERE prior.organization_id = inserted.organization_id AND prior.id = inserted.supersedes_receipt_id
)
SELECT *, FALSE AS superseded
FROM inserted
UNION ALL
SELECT existing.*, EXISTS (
    SELECT 1 FROM proof_receipts newer
    WHERE newer.organization_id = existing.organization_id
        AND newer.supersedes_receipt_id = existing.id
) AS superseded
FROM proof_receipts existing
WHERE existing.receipt_key = sqlc.arg('receipt_key')
    AND existing.organization_id = sqlc.arg('organization_id')
    AND LEAST(existing.retain_until, existing.created_at + interval '168 hours') > statement_timestamp()
    AND NOT EXISTS (SELECT 1 FROM inserted)
LIMIT 1;

-- name: FindProofReceiptBySlug :one
SELECT r.*, m.data_source_id, COALESCE(ds.slug::text, '') AS source_slug, (EXISTS (
    SELECT 1 FROM proof_receipts newer
    WHERE newer.organization_id = r.organization_id
        AND newer.supersedes_receipt_id = r.id
) OR (r.receipt ? 'deployed_compatibility' AND (
    m.disabled_at IS NOT NULL OR candidate.closed_at IS NOT NULL OR EXISTS (
        SELECT 1 FROM proof_change_candidates newer_candidate
        WHERE newer_candidate.organization_id = candidate.organization_id
            AND newer_candidate.mapping_id = candidate.mapping_id
            AND newer_candidate.change_request_id = candidate.change_request_id
            AND (newer_candidate.created_at, newer_candidate.id) > (candidate.created_at, candidate.id)
    )
))) AS superseded
FROM proof_receipts r
JOIN proof_change_candidates candidate ON candidate.organization_id = r.organization_id AND candidate.id = r.candidate_id
JOIN proof_change_candidate_mappings m ON m.id = r.mapping_id
    AND m.organization_id = r.organization_id
    AND m.project_id = r.project_id
    AND m.project_environment_id = r.project_environment_id
LEFT JOIN data_sources ds ON ds.id = m.data_source_id AND ds.organization_id = m.organization_id AND ds.deleted_at IS NULL
    AND ds.type = m.provider AND ds.config #>> '{repository,id}' = m.repository_id
    AND r.receipt #>> '{candidate,provider_connection_slug}' = ds.slug
    AND r.receipt #>> '{candidate,repository_id}' = m.repository_id
    AND r.receipt #>> '{candidate,target_ref}' = m.target_ref
    AND r.receipt #>> '{candidate,pipeline_path}' = m.pipeline_path
JOIN organizations o ON o.id = r.organization_id
JOIN projects p ON p.id = r.project_id
    AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = r.project_environment_id
    AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
WHERE LEAST(r.retain_until, r.created_at + interval '168 hours') > statement_timestamp()
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND r.slug = sqlc.arg('receipt_slug');

-- name: LockReviewedDeploymentProof :one
SELECT r.id
FROM proof_receipts r
JOIN organizations o ON o.id = r.organization_id
JOIN proof_change_candidate_mappings m ON m.organization_id = r.organization_id AND m.id = r.mapping_id
JOIN proof_change_candidates c ON c.organization_id = r.organization_id AND c.id = r.candidate_id
JOIN data_sources ds ON ds.organization_id = m.organization_id AND ds.id = m.data_source_id
WHERE o.slug = sqlc.arg('org_slug') AND r.slug = sqlc.arg('receipt_slug')
    AND ds.id = sqlc.arg('source_id')::bigint AND ds.deleted_at IS NULL
FOR SHARE OF r, ds, m, c NOWAIT;

-- name: ListProofReceipts :many
SELECT r.*, m.data_source_id, COALESCE(ds.slug::text, '') AS source_slug, (EXISTS (
    SELECT 1 FROM proof_receipts newer
    WHERE newer.organization_id = r.organization_id
        AND newer.supersedes_receipt_id = r.id
) OR (r.receipt ? 'deployed_compatibility' AND (
    m.disabled_at IS NOT NULL OR candidate.closed_at IS NOT NULL OR EXISTS (
        SELECT 1 FROM proof_change_candidates newer_candidate
        WHERE newer_candidate.organization_id = candidate.organization_id
            AND newer_candidate.mapping_id = candidate.mapping_id
            AND newer_candidate.change_request_id = candidate.change_request_id
            AND (newer_candidate.created_at, newer_candidate.id) > (candidate.created_at, candidate.id)
    )
))) AS superseded
FROM proof_receipts r
JOIN proof_change_candidates candidate ON candidate.organization_id = r.organization_id AND candidate.id = r.candidate_id
JOIN proof_change_candidate_mappings m ON m.id = r.mapping_id
    AND m.organization_id = r.organization_id
    AND m.project_id = r.project_id
    AND m.project_environment_id = r.project_environment_id
LEFT JOIN data_sources ds ON ds.id = m.data_source_id AND ds.organization_id = m.organization_id AND ds.deleted_at IS NULL
    AND ds.type = m.provider AND ds.config #>> '{repository,id}' = m.repository_id
    AND r.receipt #>> '{candidate,provider_connection_slug}' = ds.slug
    AND r.receipt #>> '{candidate,repository_id}' = m.repository_id
    AND r.receipt #>> '{candidate,target_ref}' = m.target_ref
    AND r.receipt #>> '{candidate,pipeline_path}' = m.pipeline_path
JOIN organizations o ON o.id = r.organization_id
JOIN projects p ON p.id = r.project_id
    AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = r.project_environment_id
    AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id
    AND e.organization_id = o.id
WHERE LEAST(r.retain_until, r.created_at + interval '168 hours') > statement_timestamp()
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND (
        NOT sqlc.arg('active_repository_only')::boolean
        OR ds.id IS NOT NULL
    )
    AND (
        sqlc.narg('cursor_slug')::text IS NULL
        OR (
            sqlc.arg('order_dir') = 'asc'
            AND (r.created_at, r.slug) > (sqlc.narg('cursor_timestamp')::timestamptz, sqlc.narg('cursor_slug')::text)
        )
        OR (
            sqlc.arg('order_dir') = 'desc'
            AND (r.created_at, r.slug) < (sqlc.narg('cursor_timestamp')::timestamptz, sqlc.narg('cursor_slug')::text)
        )
    )
ORDER BY
    CASE WHEN sqlc.arg('order_dir') = 'asc' THEN r.created_at END ASC,
    CASE WHEN sqlc.arg('order_dir') = 'desc' THEN r.created_at END DESC,
    CASE WHEN sqlc.arg('order_dir') = 'asc' THEN r.slug END ASC,
    CASE WHEN sqlc.arg('order_dir') = 'desc' THEN r.slug END DESC
LIMIT sqlc.arg('limit_count');

-- name: FindLatestProofReceiptForCandidate :one
-- Native compilation and signed Git re-requests cannot reuse delegated evidence.
SELECT r.receipt, r.receipt_key, r.evidence_id, FALSE AS superseded
FROM proof_receipts r
JOIN proof_change_candidates c ON c.id = r.candidate_id AND c.organization_id = r.organization_id
JOIN organizations o ON o.id = r.organization_id
WHERE r.receipt->'operational' IS NULL
    AND r.delegated_publication_job_id IS NULL
    AND LEAST(r.retain_until, r.created_at + interval '168 hours') > statement_timestamp()
    AND o.slug = sqlc.arg('org_slug') AND c.slug = sqlc.arg('candidate_slug')
ORDER BY r.created_at DESC, r.id DESC
LIMIT 1;

-- name: ReleaseAbuseControlAttempt :exec
-- A denied attempt saturates the counter at limit + 1. Only the first
-- limit slots are reservations. Never return a slot to a later window.
UPDATE abuse_control_buckets
SET attempt_count = LEAST(attempt_count, sqlc.arg('attempt_limit')::bigint) - 1
WHERE scope = sqlc.arg('scope') AND subject_hash = sqlc.arg('subject_hash')
    AND attempt_count > 0
    AND window_started_at + make_interval(secs => sqlc.arg('window_seconds')::double precision)
        = sqlc.arg('reset_at')::timestamptz;

-- name: AttemptAbuseControl :one
WITH params AS (
    SELECT
        clock_timestamp() AS now_at,
        make_interval(secs => sqlc.arg('window_seconds')::double precision) AS window_duration
),
pruned AS (
    DELETE FROM abuse_control_buckets bucket
    USING params
    WHERE bucket.window_started_at < params.now_at - INTERVAL '24 hours'
),
attempt AS (
    INSERT INTO abuse_control_buckets (
        scope,
        subject_hash,
        window_started_at,
        attempt_count
    )
    SELECT
        sqlc.arg('scope'),
        sqlc.arg('subject_hash'),
        params.now_at,
        1
    FROM params
    ON CONFLICT (scope, subject_hash) DO UPDATE
    SET
        window_started_at = CASE
            WHEN abuse_control_buckets.window_started_at + (SELECT window_duration FROM params)
                <= (SELECT now_at FROM params)
            THEN (SELECT now_at FROM params)
            ELSE abuse_control_buckets.window_started_at
        END,
        attempt_count = CASE
            WHEN abuse_control_buckets.window_started_at + (SELECT window_duration FROM params)
                <= (SELECT now_at FROM params)
            THEN 1
            ELSE LEAST(
                abuse_control_buckets.attempt_count + 1,
                sqlc.arg('attempt_limit') + 1
            )
        END
    RETURNING window_started_at, attempt_count
)
SELECT
    attempt.attempt_count <= sqlc.arg('attempt_limit') AS allowed,
    attempt.window_started_at + params.window_duration AS reset_at
FROM attempt, params;



-- =====================
-- Proof change candidates
-- =====================

-- name: CreateProofChangeCandidateMapping :one
INSERT INTO proof_change_candidate_mappings (
    organization_id,
    project_id,
    project_environment_id,
    data_source_id,
    provider,
    provider_connection_id,
    repository_id,
    target_ref,
    pipeline_path,
    compare_deployed
)
SELECT
    organization.id,
    project.id,
    project_environment.id,
    data_source.id,
    sqlc.arg('provider'),
    sqlc.arg('provider_connection_id'),
    sqlc.arg('repository_id'),
    sqlc.arg('target_ref'),
    sqlc.arg('pipeline_path'),
    sqlc.arg('compare_deployed')
FROM organizations organization
JOIN projects project ON project.organization_id = organization.id
JOIN data_sources data_source
    ON data_source.organization_id = organization.id
    AND data_source.deleted_at IS NULL
    AND data_source.is_active = true
JOIN environments environment
    ON environment.organization_id = organization.id
    AND environment.deleted_at IS NULL
JOIN project_environments project_environment
    ON project_environment.project_id = project.id
    AND project_environment.environment_id = environment.id
    AND project_environment.deleted_at IS NULL
WHERE organization.slug = sqlc.arg('org_slug')
    AND project.slug = sqlc.arg('project_slug')
    AND project.pipeline_backend_data_source_id = data_source.id
    AND data_source.type = sqlc.arg('provider')
    AND data_source.slug = sqlc.arg('provider_connection_slug')
    AND environment.slug = sqlc.arg('environment_slug')
    AND 'refs/heads/' || project.pipeline_backend_tracked_branch = sqlc.arg('target_ref')
    AND LEFT(
        sqlc.arg('pipeline_path'),
        LENGTH(project.pipeline_backend_pipeline_dir) + 1
    ) = project.pipeline_backend_pipeline_dir || '/'
RETURNING id;

-- name: SaveStandingProofMappingAuthority :execrows
INSERT INTO proof_change_mapping_delegations (mapping_id, operation_scope_key, issuer, audience, user_grant_id, machine_client_id, principal_id)
SELECT mapping.id, sqlc.arg('operation_scope_key'), sqlc.arg('issuer'), sqlc.arg('audience'),
    sqlc.narg('user_grant_id'), sqlc.narg('machine_client_id'), sqlc.arg('principal_id')
FROM proof_change_candidate_mappings mapping
JOIN organizations org ON org.id=mapping.organization_id
JOIN data_sources ds ON (ds.organization_id,ds.id)=(org.id,mapping.data_source_id)
WHERE mapping.id=sqlc.arg('mapping_id')::bigint AND org.slug=sqlc.arg('org_slug')
    AND ds.slug=sqlc.arg('data_source_slug') AND mapping.disabled_at IS NULL;

-- name: FindSameStandingProofMappings :many
SELECT mapping.id::bigint AS mapping_id,
    COALESCE(origin.operation_scope_key=sqlc.arg('operation_scope_key') AND origin.issuer=sqlc.arg('issuer')
        AND origin.audience=sqlc.arg('audience') AND origin.principal_id=sqlc.arg('principal_id')
        AND origin.user_grant_id IS NOT DISTINCT FROM sqlc.narg('user_grant_id')::bigint
        AND origin.machine_client_id IS NOT DISTINCT FROM sqlc.narg('machine_client_id')::text,false)::boolean AS same_origin
FROM proof_change_candidate_mappings mapping
JOIN organizations org ON org.id=mapping.organization_id
JOIN data_sources ds ON (ds.organization_id,ds.id)=(org.id,mapping.data_source_id)
LEFT JOIN proof_change_mapping_delegations origin ON origin.mapping_id=mapping.id
WHERE org.slug=sqlc.arg('org_slug') AND ds.slug=sqlc.arg('data_source_slug') AND mapping.disabled_at IS NULL;

-- name: LockStandingProofMappingTarget :one
SELECT ds.id
FROM proof_change_candidate_mappings mapping
JOIN organizations org ON org.id = mapping.organization_id
JOIN data_sources ds ON (ds.organization_id, ds.id) = (org.id, mapping.data_source_id)
JOIN projects p ON (p.organization_id, p.id) = (org.id, mapping.project_id)
JOIN project_environments pe ON (pe.organization_id, pe.id, pe.project_id) = (org.id, mapping.project_environment_id, p.id)
JOIN environments e ON (e.organization_id, e.id) = (org.id, pe.environment_id)
WHERE mapping.id = sqlc.arg('mapping_id')::bigint AND org.slug = sqlc.arg('org_slug')
    AND ds.slug = sqlc.arg('source_slug') AND ds.deleted_at IS NULL
    AND pe.deleted_at IS NULL AND e.deleted_at IS NULL AND mapping.disabled_at IS NULL
FOR UPDATE OF ds FOR SHARE OF p, pe, e;

-- name: LockStandingProofMappingOrigin :one
WITH owner AS MATERIALIZED (
    SELECT mapping.id, origin.issuer, origin.audience, origin.user_grant_id, origin.machine_client_id, org.id AS organization_id
    FROM proof_change_candidate_mappings mapping
    JOIN proof_change_mapping_delegations origin ON origin.mapping_id = mapping.id
    JOIN organizations org ON org.id = mapping.organization_id
    JOIN data_sources ds ON (ds.organization_id, ds.id) = (org.id, mapping.data_source_id)
    WHERE mapping.id = sqlc.arg('mapping_id')::bigint AND org.slug = sqlc.arg('org_slug')
        AND ds.slug = sqlc.arg('source_slug') AND mapping.disabled_at IS NULL
), user_origin AS MATERIALIZED (
    SELECT o.id, o.organization_id, m.id AS member_id, NULL::bigint AS api_key_id, m.role_id
    FROM owner o
    JOIN mcp_oauth_grants g ON (g.grant_id, g.issuer, g.audience) = (o.user_grant_id, o.issuer, o.audience)
    JOIN organization_members m ON m.id = g.member_id AND m.organization_id = o.organization_id
    JOIN users u ON u.id = m.user_id
    WHERE g.revoked_at IS NULL AND g.expires_at > clock_timestamp()
    FOR SHARE OF g, m, u
), machine_origin AS MATERIALIZED (
    SELECT o.id, o.organization_id, NULL::integer AS member_id, k.id AS api_key_id, k.role_id
    FROM owner o
    JOIN mcp_oauth_machine_clients c ON (c.client_id, c.issuer, c.audience) = (o.machine_client_id, o.issuer, o.audience)
    JOIN api_keys k ON k.id = c.api_key_id AND k.organization_id = o.organization_id
    WHERE c.revoked_at IS NULL AND k.revoked_at IS NULL
    FOR SHARE OF c, k
), principal AS MATERIALIZED (
    SELECT * FROM user_origin UNION ALL SELECT * FROM machine_origin
), scoped_roles AS MATERIALIZED (
    SELECT sg.role_id FROM principal p
    JOIN authorization_scoped_grants sg ON sg.organization_id = p.organization_id
        AND (sg.member_id = p.member_id OR sg.api_key_id = p.api_key_id)
    FOR SHARE OF sg
), locked_roles AS MATERIALIZED (
    SELECT r.id FROM roles r JOIN role_permissions rp ON rp.role_id = r.id
    WHERE r.id IN (SELECT role_id FROM principal UNION SELECT role_id FROM scoped_roles)
    ORDER BY r.id, rp.permission_id
    FOR SHARE OF r, rp
)
SELECT id FROM principal WHERE (SELECT count(*) FROM locked_roles) > 0;

-- name: FindStandingProofMappingAuthority :one
SELECT mapping.data_source_id, mapping.project_id, mapping.project_environment_id,
    ds.slug AS data_source_slug, p.slug AS project_slug, e.slug AS environment_slug,
    origin.principal_id, origin.operation_scope_key, ds.proof_checks_enabled,
    COALESCE(u.operation_scope_keys,m.operation_scope_keys,'{}'::text[]) AS operation_scope_keys,
    COALESCE(u.user_slug, '')::text AS user_slug, COALESCE(m.api_key_slug, '')::text AS api_key_slug
FROM eligible_proof_candidate_mappings mapping
JOIN proof_change_mapping_delegations origin ON origin.mapping_id=mapping.id
JOIN organizations org ON org.id=mapping.organization_id
JOIN data_sources ds ON (ds.organization_id,ds.id)=(org.id,mapping.data_source_id)
JOIN projects p ON (p.organization_id,p.id)=(org.id,mapping.project_id)
JOIN project_environments pe ON (pe.organization_id,pe.id,pe.project_id)=(org.id,mapping.project_environment_id,p.id)
JOIN environments e ON (e.organization_id,e.id)=(org.id,pe.environment_id)
LEFT JOIN active_mcp_oauth_user_grants u
    ON (u.grant_id,u.issuer,u.audience)=(origin.user_grant_id,origin.issuer,origin.audience)
    AND u.organization_slug=org.slug AND origin.principal_id='member:' || u.member_id::text
    AND origin.operation_scope_key=ANY(u.operation_scope_keys)
LEFT JOIN active_mcp_oauth_machine_clients m
    ON (m.issuer,m.audience,m.client_id)=(origin.issuer,origin.audience,origin.machine_client_id)
    AND m.organization_slug=org.slug AND origin.principal_id='api_key:' || m.api_key_id::text
    AND origin.operation_scope_key=ANY(m.operation_scope_keys)
WHERE mapping.id=sqlc.arg('mapping_id')::bigint AND org.slug=sqlc.arg('org_slug')
    AND (u.grant_id IS NOT NULL OR m.client_id IS NOT NULL);

-- name: ResolveProofChangeCandidateMappings :many
SELECT
    mapping.id,
    organization.slug AS organization_slug,
    project.slug AS project_slug,
    environment.slug AS environment_slug,
    data_source.slug AS provider_connection_slug,
    mapping.provider,
    mapping.provider_connection_id,
    mapping.repository_id,
    mapping.target_ref,
    mapping.pipeline_path,
    mapping.compare_deployed
FROM proof_change_candidate_mappings mapping
JOIN organizations organization ON organization.id = mapping.organization_id
JOIN projects project
    ON project.id = mapping.project_id
    AND project.organization_id = mapping.organization_id
JOIN project_environments project_environment
    ON project_environment.id = mapping.project_environment_id
    AND project_environment.project_id = mapping.project_id
    AND project_environment.deleted_at IS NULL
JOIN environments environment
    ON environment.id = project_environment.environment_id
    AND environment.organization_id = mapping.organization_id
    AND environment.deleted_at IS NULL
JOIN data_sources data_source
    ON data_source.id = mapping.data_source_id
    AND data_source.organization_id = mapping.organization_id
    AND data_source.deleted_at IS NULL
    AND data_source.is_active = true
JOIN credentials credential
    ON credential.id = data_source.credential_id
    AND credential.organization_id = mapping.organization_id
    AND credential.status = 'active'
    AND credential.revoked_at IS NULL
JOIN eligible_proof_candidate_mappings eligible ON eligible.id=mapping.id
WHERE (NOT eligible.delegated OR eligible.id=sqlc.arg('admitted_mapping_id')::bigint)
    AND mapping.provider = sqlc.arg('provider')
    AND (sqlc.arg('mapping_id')::bigint = 0 OR mapping.id = sqlc.arg('mapping_id'))
    AND organization.slug = sqlc.arg('org_slug')
    AND mapping.provider_connection_id = sqlc.arg('provider_connection_id')
    AND mapping.repository_id = sqlc.arg('repository_id')
    AND mapping.target_ref = sqlc.arg('target_ref')
    AND mapping.pipeline_path = sqlc.arg('pipeline_path')
-- ponytail: one mapping-row lock serializes candidate writes; use a keyed
-- advisory lock only if one repository mapping becomes a measured bottleneck.
FOR UPDATE OF mapping;

-- name: ResolveProofChangeWebhookMappings :many
-- Pre-tenant webhook intake derives tenancy from the verified provider
-- installation. The provider connection, repository, and target ref identify
-- candidates; organization/project/environment/data-source/credential joins
-- enforce the tenant boundary and fail closed for inactive credentials.
SELECT
    mapping.id,
    organization.slug AS organization_slug,
    project.slug AS project_slug,
    environment.slug AS environment_slug,
    data_source.slug AS provider_connection_slug,
    mapping.provider,
    mapping.provider_connection_id,
    mapping.repository_id,
    mapping.target_ref,
    mapping.pipeline_path,
    mapping.compare_deployed,
    eligible.delegated
FROM proof_change_candidate_mappings mapping
JOIN organizations organization ON organization.id = mapping.organization_id
JOIN projects project
    ON project.id = mapping.project_id
    AND project.organization_id = mapping.organization_id
JOIN project_environments project_environment
    ON project_environment.id = mapping.project_environment_id
    AND project_environment.project_id = mapping.project_id
    AND project_environment.deleted_at IS NULL
JOIN environments environment
    ON environment.id = project_environment.environment_id
    AND environment.organization_id = mapping.organization_id
    AND environment.deleted_at IS NULL
JOIN data_sources data_source
    ON data_source.id = mapping.data_source_id
    AND data_source.organization_id = mapping.organization_id
    AND data_source.deleted_at IS NULL
    AND data_source.is_active = true
JOIN credentials credential
    ON credential.id = data_source.credential_id
    AND credential.organization_id = mapping.organization_id
    AND credential.status = 'active'
    AND credential.revoked_at IS NULL
JOIN eligible_proof_candidate_mappings eligible ON eligible.id=mapping.id
WHERE mapping.provider = sqlc.arg('provider')
    AND mapping.provider_connection_id = sqlc.arg('provider_connection_id')
    AND mapping.repository_id = sqlc.arg('repository_id')
    AND mapping.target_ref = sqlc.arg('target_ref')
ORDER BY organization.slug, mapping.pipeline_path, mapping.id;

-- name: GetGitLabProofWebhookByDataSource :one
SELECT
    webhook.id,
    webhook.organization_id,
    organization.slug AS organization_slug,
    data_source.slug AS data_source_slug,
    webhook.project_id,
    webhook.hook_id,
    webhook.status,
    webhook.route_key_hash,
    webhook.encrypted_signing_token,
    webhook.updated_at,
    (webhook.updated_at > clock_timestamp() - INTERVAL '1 minute')::boolean AS dispatch_available,
    (webhook.updated_at < clock_timestamp() - INTERVAL '15 minutes')::boolean AS retry_available
FROM gitlab_proof_webhooks webhook
JOIN organizations organization ON organization.id = webhook.organization_id
JOIN data_sources data_source
    ON data_source.id = webhook.data_source_id
    AND data_source.organization_id = webhook.organization_id
    AND data_source.deleted_at IS NULL
WHERE organization.slug = sqlc.arg('organization_slug')
    AND data_source.slug = sqlc.arg('data_source_slug');

-- name: GetGitLabProofWebhookByRoute :one
SELECT
    webhook.id,
    webhook.organization_id,
    organization.slug AS organization_slug,
    data_source.slug AS data_source_slug,
    webhook.project_id,
    webhook.hook_id,
    webhook.status,
    webhook.route_key_hash,
    webhook.encrypted_signing_token
FROM gitlab_proof_webhooks webhook
JOIN organizations organization ON organization.id = webhook.organization_id
JOIN data_sources data_source
    ON data_source.id = webhook.data_source_id
    AND data_source.organization_id = webhook.organization_id
    AND data_source.deleted_at IS NULL
    AND data_source.is_active = true
JOIN credentials credential
    ON credential.id = data_source.credential_id
    AND credential.organization_id = webhook.organization_id
    AND credential.status = 'active'
    AND credential.revoked_at IS NULL
WHERE webhook.route_key_hash = sqlc.arg('route_key_hash');

-- name: ClaimGitLabProofWebhookSetup :one
INSERT INTO gitlab_proof_webhooks (
    organization_id,
    data_source_id,
    project_id,
    hook_id,
    status,
    route_key_hash,
    encrypted_signing_token,
    updated_at
)
SELECT
    organization.id,
    data_source.id,
    sqlc.arg('project_id'),
    sqlc.arg('hook_id'),
    'pending',
    sqlc.arg('route_key_hash'),
    sqlc.arg('encrypted_signing_token'),
    clock_timestamp()
FROM organizations organization
JOIN data_sources data_source
    ON data_source.organization_id = organization.id
    AND data_source.slug = sqlc.arg('data_source_slug')
    AND data_source.deleted_at IS NULL
WHERE organization.slug = sqlc.arg('organization_slug')
ON CONFLICT (organization_id, data_source_id) DO UPDATE SET
    project_id = EXCLUDED.project_id,
    hook_id = EXCLUDED.hook_id,
    status = 'pending',
    route_key_hash = EXCLUDED.route_key_hash,
    encrypted_signing_token = EXCLUDED.encrypted_signing_token,
    updated_at = GREATEST(clock_timestamp(), gitlab_proof_webhooks.updated_at + INTERVAL '1 microsecond')
WHERE gitlab_proof_webhooks.updated_at = sqlc.narg('previous_updated_at')::timestamptz
    AND (
        gitlab_proof_webhooks.status = 'failed'
        OR (gitlab_proof_webhooks.status = 'active' AND gitlab_proof_webhooks.project_id <> EXCLUDED.project_id)
        OR (
            gitlab_proof_webhooks.status = 'pending'
            AND gitlab_proof_webhooks.updated_at < clock_timestamp() - INTERVAL '15 minutes'
        )
    )
RETURNING updated_at;

-- name: ActivateGitLabProofWebhook :one
UPDATE gitlab_proof_webhooks webhook
SET hook_id = sqlc.arg('hook_id'), status = 'active', updated_at = NOW()
FROM organizations organization, data_sources data_source
WHERE webhook.organization_id = organization.id
    AND webhook.data_source_id = data_source.id
    AND data_source.organization_id = organization.id
    AND organization.slug = sqlc.arg('organization_slug')
    AND data_source.slug = sqlc.arg('data_source_slug')
    AND webhook.route_key_hash = sqlc.arg('route_key_hash')
    AND webhook.status = 'pending'
    AND webhook.updated_at = sqlc.arg('claimed_at')::timestamptz
RETURNING webhook.*;

-- name: FailGitLabProofWebhookSetup :exec
UPDATE gitlab_proof_webhooks webhook
SET status = 'failed', updated_at = NOW()
FROM organizations organization, data_sources data_source
WHERE webhook.organization_id = organization.id
    AND webhook.data_source_id = data_source.id
    AND data_source.organization_id = organization.id
    AND organization.slug = sqlc.arg('organization_slug')
    AND data_source.slug = sqlc.arg('data_source_slug')
    AND webhook.route_key_hash = sqlc.arg('route_key_hash')
    AND webhook.status = 'pending'
    AND webhook.updated_at = sqlc.arg('claimed_at')::timestamptz;

-- name: ClaimProofWebhookDelivery :one
INSERT INTO proof_webhook_deliveries (provider, delivery_id, payload_sha256)
VALUES (sqlc.arg('provider'), sqlc.arg('delivery_id'), sqlc.arg('payload_sha256'))
ON CONFLICT (provider, delivery_id) DO NOTHING
RETURNING payload_sha256;

-- name: GetProofWebhookDeliveryDigest :one
SELECT payload_sha256
FROM proof_webhook_deliveries
WHERE provider = sqlc.arg('provider')
    AND delivery_id = sqlc.arg('delivery_id');

-- name: FindProofChangeCandidateByKey :one
SELECT candidate.*
FROM proof_change_candidates candidate
JOIN organizations organization ON organization.id = candidate.organization_id
WHERE organization.slug = sqlc.arg('org_slug')
    AND candidate.candidate_key = sqlc.arg('candidate_key');

-- name: FindProofChangeCandidateByID :one
SELECT candidate.*
FROM proof_change_candidates candidate
JOIN organizations organization ON organization.id = candidate.organization_id
WHERE organization.slug = sqlc.arg('org_slug')
    AND candidate.id = sqlc.arg('candidate_id');

-- name: FindLatestProofChangeCandidate :one
SELECT candidate.*
FROM proof_change_candidates candidate
JOIN organizations organization ON organization.id = candidate.organization_id
WHERE organization.slug = sqlc.arg('org_slug')
    AND candidate.mapping_id = sqlc.arg('mapping_id')
    AND candidate.change_request_id = sqlc.arg('change_request_id')
ORDER BY candidate.created_at DESC, candidate.id DESC
LIMIT 1;

-- name: CloseLatestProofChangeCandidate :one
UPDATE proof_change_candidates candidate
SET closed_at = COALESCE(candidate.closed_at, CURRENT_TIMESTAMP)
WHERE candidate.organization_id = (
        SELECT organization.id
        FROM organizations organization
        WHERE organization.slug = sqlc.arg('org_slug')
    )
    AND candidate.mapping_id = sqlc.arg('mapping_id')
    AND candidate.change_request_id = sqlc.arg('change_request_id')
    AND candidate.head_sha = sqlc.arg('head_sha')
    AND candidate.id = (
        SELECT latest.id
        FROM proof_change_candidates latest
        WHERE latest.organization_id = candidate.organization_id
            AND latest.mapping_id = candidate.mapping_id
            AND latest.change_request_id = candidate.change_request_id
        ORDER BY latest.created_at DESC, latest.id DESC
        LIMIT 1
    )
RETURNING candidate.*;

-- name: ReopenProofChangeCandidateByKey :one
UPDATE proof_change_candidates candidate
SET closed_at = NULL
WHERE candidate.organization_id = (
        SELECT organization.id
        FROM organizations organization
        WHERE organization.slug = sqlc.arg('org_slug')
    )
    AND candidate.candidate_key = sqlc.arg('candidate_key')
RETURNING candidate.*;

-- name: CreateProofChangeCandidate :one
WITH mapping AS MATERIALIZED (
    SELECT active.organization_id, active.id
    FROM eligible_proof_candidate_mappings active
    WHERE (NOT active.delegated OR active.id=sqlc.arg('admitted_mapping_id')::bigint)
        AND active.id = sqlc.arg('mapping_id')::bigint AND active.organization_id = (
        SELECT organization.id FROM organizations organization WHERE organization.slug = sqlc.arg('org_slug')
    )
), fenced AS (
    -- Make an older deployment snapshot fail to lock a superseded candidate.
    UPDATE proof_change_candidates prior SET closed_at = prior.closed_at
    FROM mapping
    WHERE prior.organization_id = mapping.organization_id AND prior.mapping_id = mapping.id
        AND prior.id = sqlc.narg('supersedes_candidate_id')
)
INSERT INTO proof_change_candidates (
    organization_id,
    mapping_id,
    slug,
    candidate_key,
    change_request_id,
    source_ref,
    head_sha,
    source_sha256,
    spec_hash,
    canonical_spec,
    supersedes_candidate_id
)
SELECT
    mapping.organization_id,
    mapping.id,
    sqlc.arg('candidate_slug'),
    sqlc.arg('candidate_key'),
    sqlc.arg('change_request_id'),
    sqlc.arg('source_ref'),
    sqlc.arg('head_sha'),
    sqlc.arg('source_sha256'),
    sqlc.arg('spec_hash'),
    sqlc.arg('canonical_spec'),
    sqlc.narg('supersedes_candidate_id')
FROM mapping
RETURNING *;
-- name: CreateGitHubAppInstallIntent :one
INSERT INTO github_app_install_intents (organization_id, actor_slug, state_hash, expires_at, repository_setup_slug, requested_account_login)
SELECT organization.id, sqlc.arg('actor_slug'), sqlc.arg('state_hash'), sqlc.arg('expires_at'), sqlc.narg('repository_setup_slug'), sqlc.narg('requested_account_login')
FROM organizations organization
WHERE organization.slug = sqlc.arg('organization_slug')
RETURNING *;

-- name: GetGitHubAppInstallIntentForUpdate :one
SELECT intent.*, organization.slug AS organization_slug
FROM github_app_install_intents intent
JOIN organizations organization ON organization.id = intent.organization_id
WHERE intent.state_hash = sqlc.arg('state_hash')
FOR UPDATE OF intent;

-- name: GetGitHubAppInstallIntent :one
SELECT intent.*, organization.slug AS organization_slug
FROM github_app_install_intents intent
JOIN organizations organization ON organization.id = intent.organization_id
WHERE intent.state_hash = sqlc.arg('state_hash');

-- name: ConsumeGitHubAppInstallIntent :one
UPDATE github_app_install_intents
SET consumed_at = NOW()
WHERE id = sqlc.arg('id') AND consumed_at IS NULL
RETURNING id;

-- name: UpsertGitHubAppInstallation :one
INSERT INTO github_app_installations (
    organization_id, installation_id, account_id, account_login, account_type, repository_selection
)
VALUES (
    sqlc.arg('organization_id'), sqlc.arg('installation_id'), sqlc.arg('account_id'),
    sqlc.arg('account_login'), sqlc.arg('account_type'), sqlc.arg('repository_selection')
)
ON CONFLICT (organization_id) DO UPDATE SET
    installation_id = EXCLUDED.installation_id,
    account_id = EXCLUDED.account_id,
    account_login = EXCLUDED.account_login,
    account_type = EXCLUDED.account_type,
    repository_selection = EXCLUDED.repository_selection,
    suspended_at = NULL,
    deleted_at = NULL,
    updated_at = NOW()
WHERE github_app_installations.installation_id = EXCLUDED.installation_id OR sqlc.arg('allow_replacement')::boolean
RETURNING *;

-- name: UpsertGitHubAppRepository :exec
INSERT INTO github_app_repositories (
    organization_id, installation_id, repository_id, full_name, owner_login, name
)
VALUES (
    sqlc.arg('organization_id'), sqlc.arg('installation_id'), sqlc.arg('repository_id'),
    sqlc.arg('full_name'), sqlc.arg('owner_login'), sqlc.arg('name')
)
ON CONFLICT (installation_id, repository_id) DO UPDATE SET
    full_name = EXCLUDED.full_name,
    owner_login = EXCLUDED.owner_login,
    name = EXCLUDED.name,
    removed_at = NULL,
    updated_at = NOW();

-- name: RemoveMissingGitHubAppRepositories :exec
UPDATE github_app_repositories
SET removed_at = NOW(), updated_at = NOW()
WHERE organization_id = sqlc.arg('organization_id')
  AND installation_id = sqlc.arg('installation_id')
  AND removed_at IS NULL
  AND NOT (repository_id = ANY(sqlc.arg('repository_ids')::BIGINT[]));

-- name: GetGitHubAppInstallationByOrg :one
SELECT installation.*
FROM github_app_installations installation
JOIN organizations organization ON organization.id = installation.organization_id
WHERE organization.slug = sqlc.arg('organization_slug');

-- name: ListGitHubAppRepositoriesByOrg :many
SELECT repository.*
FROM github_app_repositories repository
JOIN github_app_installations installation
  ON installation.organization_id = repository.organization_id
 AND installation.id = repository.installation_id
JOIN organizations organization ON organization.id = repository.organization_id
WHERE organization.slug = sqlc.arg('organization_slug')
  AND repository.removed_at IS NULL
  AND installation.deleted_at IS NULL
ORDER BY repository.full_name;

-- name: DisconnectGitHubAppInstallation :execrows
UPDATE github_app_installations installation
SET deleted_at = NOW(), updated_at = NOW()
FROM organizations organization
WHERE organization.id = installation.organization_id
  AND organization.slug = sqlc.arg('organization_slug')
  AND installation.deleted_at IS NULL;

-- name: GetGitHubAppOrganizationByInstallation :one
SELECT organization.slug AS organization_slug
FROM github_app_installations installation
JOIN organizations organization ON organization.id = installation.organization_id
WHERE installation.installation_id = sqlc.arg('provider_installation_id')
  AND installation.deleted_at IS NULL
FOR UPDATE OF installation;

-- name: ResolveGitHubAppRepositoryBinding :one
SELECT organization.slug AS organization_slug, installation.installation_id
FROM github_app_repositories repository
JOIN github_app_installations installation
  ON installation.organization_id = repository.organization_id
 AND installation.id = repository.installation_id
JOIN organizations organization ON organization.id = repository.organization_id
WHERE repository.repository_id = sqlc.arg('repository_id')
  AND installation.installation_id = sqlc.arg('provider_installation_id')
  AND repository.removed_at IS NULL
  AND installation.suspended_at IS NULL
  AND installation.deleted_at IS NULL;

-- name: LockGitHubAppRepositoryBinding :one
SELECT repository.id
FROM github_app_installations installation
JOIN organizations organization ON organization.id = installation.organization_id
JOIN github_app_repositories repository
  ON (repository.organization_id, repository.installation_id) = (installation.organization_id, installation.id)
WHERE organization.slug = sqlc.arg('organization_slug')
  AND installation.installation_id = sqlc.arg('provider_installation_id')
  AND installation.account_id = sqlc.arg('account_id')
  AND repository.repository_id = sqlc.arg('repository_id')
  AND repository.full_name = sqlc.arg('full_name')
  AND installation.suspended_at IS NULL
  AND installation.deleted_at IS NULL
  AND repository.removed_at IS NULL
FOR SHARE OF installation, repository;

-- name: UpdateGitHubAppInstallationLifecycle :execrows
UPDATE github_app_installations
SET suspended_at = CASE sqlc.arg('action')::TEXT
        WHEN 'suspend' THEN NOW()
        WHEN 'unsuspend' THEN NULL
        ELSE suspended_at
    END,
    deleted_at = CASE WHEN sqlc.arg('action')::TEXT = 'deleted' THEN NOW() ELSE deleted_at END,
    updated_at = NOW()
WHERE installation_id = sqlc.arg('provider_installation_id')
  AND deleted_at IS NULL;

-- name: AddGitHubAppRepositoryByProviderInstallation :execrows
INSERT INTO github_app_repositories (organization_id, installation_id, repository_id, full_name, owner_login, name)
SELECT installation.organization_id, installation.id, sqlc.arg('repository_id'), sqlc.arg('full_name'),
       sqlc.arg('owner_login'), sqlc.arg('name')
FROM github_app_installations installation
WHERE installation.installation_id = sqlc.arg('provider_installation_id')
  AND installation.deleted_at IS NULL
ON CONFLICT (installation_id, repository_id) DO UPDATE SET
    full_name = EXCLUDED.full_name, owner_login = EXCLUDED.owner_login, name = EXCLUDED.name,
    removed_at = NULL, updated_at = NOW();

-- name: RemoveGitHubAppRepositoryByProviderInstallation :execrows
UPDATE github_app_repositories repository
SET removed_at = NOW(), updated_at = NOW()
FROM github_app_installations installation
WHERE installation.id = repository.installation_id
  AND installation.installation_id = sqlc.arg('provider_installation_id')
  AND repository.repository_id = sqlc.arg('repository_id')
  AND repository.removed_at IS NULL;
-- name: CreateProofDeploymentLink :one
WITH target AS (
    SELECT
        o.id AS organization_id,
        p.id AS project_id,
        pe.id AS project_environment_id,
        pd.id AS deployment_id
    FROM organizations o
    JOIN projects p ON p.organization_id = o.id AND p.slug = sqlc.arg('project_slug')
    JOIN project_environments pe ON pe.project_id = p.id AND pe.deleted_at IS NULL
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
    JOIN pipeline_deployments pd ON pd.project_environment_id = pe.id
        AND pd.pipeline_slug = sqlc.arg('pipeline_slug')
    WHERE o.slug = sqlc.arg('org_slug')
), receipt AS (
    SELECT pr.id, pr.candidate_id, pr.slug, pr.binding_fingerprint, pr.capability_fingerprint
    FROM proof_receipts pr
    JOIN target t ON t.organization_id = pr.organization_id
        AND t.project_id = pr.project_id
        AND t.project_environment_id = pr.project_environment_id
    WHERE pr.slug = sqlc.arg('receipt_slug')
        AND pr.receipt->'operational' IS NULL
        AND LEAST(pr.retain_until, pr.created_at + interval '168 hours') > statement_timestamp()
    FOR KEY SHARE OF pr
), inserted AS (
INSERT INTO proof_lifecycle_links (
    organization_id, project_id, project_environment_id, receipt_id, candidate_id,
    kind, identifier, deployment_id, spec_hash, binding_fingerprint, capability_fingerprint, linked_at
)
SELECT
    t.organization_id, t.project_id, t.project_environment_id, r.id, r.candidate_id,
    'deployment', sqlc.arg('identifier'), t.deployment_id, sqlc.arg('spec_hash'),
    r.binding_fingerprint, r.capability_fingerprint, sqlc.arg('linked_at')
FROM target t
JOIN receipt r ON true
ON CONFLICT (organization_id, project_environment_id, kind, identifier) DO NOTHING
RETURNING *
), linked AS (
    SELECT * FROM inserted
    UNION ALL
    SELECT existing.*
    FROM proof_lifecycle_links existing
    JOIN target t ON t.organization_id = existing.organization_id
        AND t.project_id = existing.project_id
        AND t.project_environment_id = existing.project_environment_id
        AND t.deployment_id = existing.deployment_id
        AND existing.spec_hash = sqlc.arg('spec_hash')
    JOIN receipt r ON r.id = existing.receipt_id
        AND r.candidate_id = existing.candidate_id
        AND r.binding_fingerprint = existing.binding_fingerprint
        AND r.capability_fingerprint = existing.capability_fingerprint
    WHERE existing.kind = 'deployment'
        AND existing.identifier = sqlc.arg('identifier')
)
SELECT linked.*, pr.slug AS receipt_slug, LEAST(pr.retain_until, pr.created_at + interval '168 hours') AS retain_until,
    EXISTS (
        SELECT 1 FROM proof_receipts newer
        WHERE newer.organization_id = pr.organization_id
            AND newer.supersedes_receipt_id = pr.id
    ) AS superseded
FROM linked
JOIN proof_receipts pr ON pr.organization_id = linked.organization_id AND pr.id = linked.receipt_id
LIMIT 1;

-- name: CreateProofRunLink :one
WITH target AS (
    SELECT
        o.id AS organization_id,
        p.id AS project_id,
        pe.id AS project_environment_id,
        pr.id AS run_id,
        pr.pipeline_version_spec_hash AS spec_hash
    FROM organizations o
    JOIN projects p ON p.organization_id = o.id AND p.slug = sqlc.arg('project_slug')
    JOIN project_environments pe ON pe.project_id = p.id AND pe.deleted_at IS NULL
    JOIN environments e ON e.id = pe.environment_id
        AND e.organization_id = o.id
        AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL
    JOIN pipeline_runs pr ON pr.project_environment_id = pe.id
        AND pr.run_slug = sqlc.arg('run_slug')
    WHERE o.slug = sqlc.arg('org_slug')
), deployment_link AS (
    SELECT pll.*
    FROM proof_lifecycle_links pll
    JOIN proof_receipts receipt ON receipt.organization_id = pll.organization_id AND receipt.id = pll.receipt_id
        AND receipt.receipt->'operational' IS NULL
        AND LEAST(receipt.retain_until, receipt.created_at + interval '168 hours') > statement_timestamp()
    JOIN target t ON t.organization_id = pll.organization_id
        AND t.project_id = pll.project_id
        AND t.project_environment_id = pll.project_environment_id
        AND t.spec_hash = pll.spec_hash
    WHERE pll.kind = 'deployment'
        AND pll.deployment_id = sqlc.arg('deployment_id')
        AND pll.identifier = sqlc.arg('deployment_identifier')
    ORDER BY pll.linked_at DESC, pll.id DESC
    LIMIT 1
), inserted AS (
INSERT INTO proof_lifecycle_links (
    organization_id, project_id, project_environment_id, receipt_id, candidate_id,
    kind, identifier, deployment_id, run_id, spec_hash, binding_fingerprint, capability_fingerprint, linked_at
)
SELECT
    dl.organization_id, dl.project_id, dl.project_environment_id, dl.receipt_id, dl.candidate_id,
    'run', sqlc.arg('identifier'), dl.deployment_id, t.run_id, t.spec_hash,
    dl.binding_fingerprint, dl.capability_fingerprint, sqlc.arg('linked_at')
FROM deployment_link dl
JOIN target t ON true
ON CONFLICT (organization_id, project_environment_id, kind, identifier) DO NOTHING
RETURNING *
), linked AS (
    SELECT * FROM inserted
    UNION ALL
    SELECT existing.*
    FROM proof_lifecycle_links existing
    JOIN target t ON t.organization_id = existing.organization_id
        AND t.project_id = existing.project_id
        AND t.project_environment_id = existing.project_environment_id
        AND t.run_id = existing.run_id
        AND t.spec_hash = existing.spec_hash
    JOIN deployment_link dl ON dl.receipt_id = existing.receipt_id
        AND dl.candidate_id = existing.candidate_id
        AND dl.deployment_id = existing.deployment_id
        AND dl.binding_fingerprint = existing.binding_fingerprint
        AND dl.capability_fingerprint = existing.capability_fingerprint
    WHERE existing.kind = 'run'
        AND existing.identifier = sqlc.arg('identifier')
)
SELECT linked.*, pr.slug AS receipt_slug, LEAST(pr.retain_until, pr.created_at + interval '168 hours') AS retain_until,
    EXISTS (
        SELECT 1 FROM proof_receipts newer
        WHERE newer.organization_id = pr.organization_id
            AND newer.supersedes_receipt_id = pr.id
    ) AS superseded
FROM linked
JOIN proof_receipts pr ON pr.organization_id = linked.organization_id AND pr.id = linked.receipt_id
LIMIT 1;

-- name: FindProofDeploymentLink :one
SELECT pll.*, pr.slug AS receipt_slug, LEAST(pr.retain_until, pr.created_at + interval '168 hours') AS retain_until,
    EXISTS (
        SELECT 1 FROM proof_receipts newer
        WHERE newer.organization_id = pr.organization_id
            AND newer.supersedes_receipt_id = pr.id
    ) AS superseded
FROM proof_lifecycle_links pll
JOIN proof_receipts pr ON pr.organization_id = pll.organization_id AND pr.id = pll.receipt_id
JOIN organizations o ON o.id = pll.organization_id
JOIN projects p ON p.id = pll.project_id AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = pll.project_environment_id AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_deployments deployment ON deployment.id = pll.deployment_id
    AND deployment.project_environment_id = pe.id
WHERE LEAST(pr.retain_until, pr.created_at + interval '168 hours') > statement_timestamp()
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND deployment.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pll.kind = 'deployment'
ORDER BY pll.linked_at DESC, pll.id DESC
LIMIT 1;

-- name: FindProofRunLink :one
SELECT pll.*, pr.slug AS receipt_slug, LEAST(pr.retain_until, pr.created_at + interval '168 hours') AS retain_until,
    EXISTS (
        SELECT 1 FROM proof_receipts newer
        WHERE newer.organization_id = pr.organization_id
            AND newer.supersedes_receipt_id = pr.id
    ) AS superseded
FROM proof_lifecycle_links pll
JOIN proof_receipts pr ON pr.organization_id = pll.organization_id AND pr.id = pll.receipt_id
JOIN organizations o ON o.id = pll.organization_id
JOIN projects p ON p.id = pll.project_id AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = pll.project_environment_id AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_runs run ON run.id = pll.run_id AND run.project_environment_id = pe.id
WHERE LEAST(pr.retain_until, pr.created_at + interval '168 hours') > statement_timestamp()
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND run.run_slug = sqlc.arg('run_slug')
    AND pll.kind = 'run'
LIMIT 1;

-- name: ListProofLifecycleLinksByReceipt :many
SELECT pll.*, pr.slug AS receipt_slug, LEAST(pr.retain_until, pr.created_at + interval '168 hours') AS retain_until,
    EXISTS (
        SELECT 1 FROM proof_receipts newer
        WHERE newer.organization_id = pr.organization_id
            AND newer.supersedes_receipt_id = pr.id
    ) AS superseded,
    deployment.pipeline_slug,
    COALESCE(run_version.spec_hash, current_version.spec_hash) AS current_version_spec_hash,
    deployment.deployed_at,
    run.run_slug
FROM proof_lifecycle_links pll
JOIN proof_receipts pr ON pr.organization_id = pll.organization_id AND pr.id = pll.receipt_id
JOIN organizations o ON o.id = pll.organization_id
JOIN projects p ON p.id = pll.project_id AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = pll.project_environment_id AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
LEFT JOIN pipeline_deployments deployment ON deployment.id = pll.deployment_id
    AND deployment.project_environment_id = pe.id
LEFT JOIN pipeline_versions current_version ON current_version.id = deployment.current_version_id
LEFT JOIN pipeline_runs run ON run.id = pll.run_id
    AND run.project_environment_id = pe.id
LEFT JOIN pipeline_versions run_version ON run_version.id = run.pipeline_version_id
WHERE LEAST(pr.retain_until, pr.created_at + interval '168 hours') > statement_timestamp()
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND pr.slug = sqlc.arg('receipt_slug')
ORDER BY pll.linked_at, pll.id
LIMIT 1000;

-- name: SaveProofObservationPolicy :one
INSERT INTO proof_observation_policies (
    organization_id, project_id, project_environment_id, version, enabled, worker_identity, policy
)
SELECT o.id, p.id, pe.id, sqlc.arg('version'), sqlc.arg('enabled'), sqlc.arg('worker_identity'), sqlc.arg('policy')::jsonb
FROM organizations o
JOIN projects p ON p.organization_id = o.id
JOIN project_environments pe ON pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
    AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
ON CONFLICT (organization_id, project_environment_id) DO UPDATE
SET version = EXCLUDED.version, enabled = EXCLUDED.enabled, worker_identity = EXCLUDED.worker_identity,
    policy = EXCLUDED.policy, updated_at = clock_timestamp()
WHERE proof_observation_policies.version <> EXCLUDED.version
   OR (proof_observation_policies.policy = EXCLUDED.policy AND proof_observation_policies.worker_identity = EXCLUDED.worker_identity
       AND proof_observation_policies.enabled = EXCLUDED.enabled)
RETURNING *;

-- name: LockProofObservationPolicy :one
SELECT policy.* FROM proof_observation_policies policy
JOIN organizations o ON o.id = policy.organization_id
JOIN projects p ON p.id = policy.project_id AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = policy.project_environment_id AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
    AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
FOR UPDATE OF policy;

-- name: LockProofObservationPolicyForCleanup :one
SELECT policy.* FROM proof_observation_policies policy
JOIN organizations o ON o.id = policy.organization_id
JOIN projects p ON p.id = policy.project_id AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = policy.project_environment_id AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
FOR UPDATE OF policy;

-- name: CreateProofObservationReview :one
INSERT INTO proof_observation_reviews (organization_id, project_id, project_environment_id, user_id, slug, policy_version, encrypted_review, expires_at)
SELECT policy.organization_id, policy.project_id, policy.project_environment_id, u.id,
    sqlc.arg('review_slug'), policy.version, sqlc.arg('encrypted_review'), sqlc.arg('expires_at')
FROM proof_observation_policies policy
JOIN organizations o ON o.id = policy.organization_id
JOIN projects p ON p.id = policy.project_id AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = policy.project_environment_id AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN users u ON u.slug = sqlc.arg('user_slug') AND u.deleted_at IS NULL AND u.verified_at IS NOT NULL
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
    AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
    AND policy.enabled AND policy.version = sqlc.arg('policy_version') AND sqlc.arg('expires_at')::timestamptz > clock_timestamp()
RETURNING slug;

-- name: FindProofObservationReview :one
SELECT review.encrypted_review
FROM proof_observation_reviews review
JOIN organizations o ON o.id = review.organization_id
JOIN projects p ON p.id = review.project_id AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = review.project_environment_id AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN users u ON u.id = review.user_id AND u.deleted_at IS NULL AND u.verified_at IS NOT NULL
JOIN proof_observation_policies policy ON (policy.organization_id, policy.project_environment_id) = (review.organization_id, review.project_environment_id)
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
    AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
    AND policy.enabled AND policy.version = review.policy_version AND review.expires_at > clock_timestamp()
    AND u.slug = sqlc.arg('user_slug') AND review.slug = sqlc.arg('review_slug');

-- name: DeleteExpiredProofObservationReviews :execrows
WITH expired AS (
    SELECT organization_id, slug FROM proof_observation_reviews
    WHERE expires_at <= statement_timestamp()
    ORDER BY expires_at, organization_id, slug LIMIT 100 FOR UPDATE SKIP LOCKED
)
DELETE FROM proof_observation_reviews review USING expired
WHERE (review.organization_id, review.slug) = (expired.organization_id, expired.slug);

-- name: FindProofObservationJob :one
SELECT job.* FROM proof_observation_jobs job
JOIN organizations o ON o.id = job.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND job.slug = sqlc.arg('job_slug');

-- name: IsProofObservationActive :one
SELECT EXISTS (
    SELECT 1 FROM proof_observation_jobs job
    JOIN organizations o ON o.id = job.organization_id
    JOIN data_sources ds ON ds.organization_id = job.organization_id AND ds.id = job.data_source_id
    WHERE o.slug = sqlc.arg('org_slug') AND job.slug = sqlc.arg('job_slug')
        AND job.request_digest = sqlc.arg('request_digest') AND job.state = 'running'
        AND job.canceled_at IS NULL AND job.deadline_at > clock_timestamp()
        AND ds.is_active AND ds.deleted_at IS NULL
) AS active;

-- name: ProofObservationBudgetUsage :one
SELECT
    count(*) FILTER (WHERE completed_at IS NULL AND deadline_at > statement_timestamp())::bigint AS active_jobs,
    coalesce(sum(reserved_requests) FILTER (WHERE budget_expires_at > statement_timestamp()), 0)::bigint AS requests,
    coalesce(sum(reserved_bytes) FILTER (WHERE budget_expires_at > statement_timestamp()), 0)::bigint AS bytes,
    coalesce(sum(reserved_rows) FILTER (WHERE budget_expires_at > statement_timestamp()), 0)::bigint AS rows,
    coalesce(sum(reserved_cost) FILTER (WHERE budget_expires_at > statement_timestamp()), 0)::bigint AS cost
FROM proof_observation_jobs
WHERE organization_id = sqlc.arg('organization_id') AND project_environment_id = sqlc.arg('project_environment_id')
    AND connector_type = sqlc.arg('connector_type') AND operation = sqlc.arg('operation')
    AND budget_expires_at > statement_timestamp();

-- name: CreateProofObservationJob :one
INSERT INTO proof_observation_jobs (
    organization_id, project_id, project_environment_id, candidate_id, data_source_id, slug,
    request_digest, request, authorization_decision, target_ciphertext, policy_version, worker_identity,
    connector_type, operation, reserved_requests, reserved_bytes, reserved_rows, reserved_cost,
    budget_expires_at, deadline_at, evidence_retain_until, metadata_retain_until
)
SELECT o.id, m.project_id, m.project_environment_id, candidate.id, ds.id, sqlc.arg('job_slug'),
    sqlc.arg('request_digest'), sqlc.arg('request')::jsonb, sqlc.arg('authorization')::jsonb, sqlc.arg('target_ciphertext'),
    sqlc.arg('policy_version'), sqlc.arg('worker_identity'), ds.type, sqlc.arg('operation'),
    sqlc.arg('reserved_requests'), sqlc.arg('reserved_bytes'), sqlc.arg('reserved_rows'), sqlc.arg('reserved_cost'),
    sqlc.arg('budget_expires_at'), LEAST(sqlc.arg('deadline_at')::timestamptz, clock_timestamp() + sqlc.arg('timeout_microseconds')::bigint * interval '1 microsecond'), sqlc.arg('evidence_retain_until'), sqlc.arg('metadata_retain_until')
FROM organizations o
JOIN proof_change_candidates candidate ON candidate.organization_id = o.id
JOIN proof_change_candidate_mappings m ON m.organization_id = o.id AND m.id = candidate.mapping_id
JOIN data_sources provider ON provider.organization_id = o.id AND provider.id = m.data_source_id
JOIN data_sources ds ON ds.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug') AND candidate.slug = sqlc.arg('candidate_slug')
    AND candidate.closed_at IS NULL AND candidate.head_sha = sqlc.arg('head_sha') AND candidate.spec_hash = sqlc.arg('spec_hash')
    AND m.project_id = sqlc.arg('project_id') AND m.project_environment_id = sqlc.arg('project_environment_id')
    AND candidate.change_request_id = (sqlc.arg('request')::jsonb #>> '{candidate,change_request_id}')
    AND m.repository_id = (sqlc.arg('request')::jsonb #>> '{candidate,repository_id}')
    AND m.target_ref = (sqlc.arg('request')::jsonb #>> '{candidate,target_ref}')
    AND m.pipeline_path = (sqlc.arg('request')::jsonb #>> '{candidate,pipeline_path}')
    AND provider.slug = (sqlc.arg('request')::jsonb #>> '{candidate,provider_connection_slug}')
    AND ds.slug = sqlc.arg('data_source_slug') AND ds.type = sqlc.arg('connector_type') AND ds.deleted_at IS NULL AND ds.is_active = true
ON CONFLICT (organization_id, slug) DO NOTHING
RETURNING *;

-- name: CancelProofObservationJob :execrows
UPDATE proof_observation_jobs job
SET canceled_at = coalesce(canceled_at, clock_timestamp()),
    state = CASE WHEN state = 'pending' THEN 'finished' ELSE state END,
    completed_at = CASE WHEN state = 'pending' THEN clock_timestamp() ELSE completed_at END,
    result = CASE WHEN state = 'pending' THEN '{"outcome":"canceled"}'::jsonb ELSE result END
FROM organizations o
WHERE o.id = job.organization_id AND o.slug = sqlc.arg('org_slug') AND job.slug = sqlc.arg('job_slug')
    AND job.state IN ('pending', 'running');

-- name: ExpireProofObservationJobs :many
WITH selected AS (
    SELECT id FROM proof_observation_jobs
    WHERE organization_id = sqlc.arg('organization_id')::integer AND project_environment_id = sqlc.arg('project_environment_id')::bigint
        AND state IN ('pending', 'running') AND deadline_at <= clock_timestamp()
    ORDER BY id LIMIT 100 FOR UPDATE
)
UPDATE proof_observation_jobs job
SET state = 'finished', completed_at = clock_timestamp(), snapshot_ciphertext = NULL,
    result = jsonb_build_object('outcome', CASE WHEN job.canceled_at IS NOT NULL THEN 'canceled' ELSE 'worker_lost' END)
FROM selected WHERE job.id = selected.id
RETURNING job.slug, job.request_digest;

-- name: PurgeProofObservationSnapshots :many
WITH selected AS (
    SELECT id FROM proof_observation_jobs
    WHERE organization_id = sqlc.arg('organization_id')::integer AND project_environment_id = sqlc.arg('project_environment_id')::bigint
        AND evidence_retain_until <= clock_timestamp() AND (target_ciphertext IS NOT NULL OR snapshot_ciphertext IS NOT NULL)
    ORDER BY id LIMIT 100 FOR UPDATE
)
UPDATE proof_observation_jobs job SET target_ciphertext = NULL, snapshot_ciphertext = NULL
FROM selected WHERE job.id = selected.id
RETURNING job.slug, job.request_digest;

-- name: DeleteExpiredProofObservationJobs :many
WITH selected AS (
    SELECT id FROM proof_observation_jobs
    WHERE organization_id = sqlc.arg('organization_id')::integer AND project_environment_id = sqlc.arg('project_environment_id')::bigint
        AND metadata_retain_until <= clock_timestamp() AND budget_expires_at <= clock_timestamp() AND completed_at IS NOT NULL
    ORDER BY id LIMIT 100 FOR UPDATE
)
DELETE FROM proof_observation_jobs job USING selected WHERE job.id = selected.id
RETURNING job.slug, job.request_digest;

-- name: StartProofObservation :execrows
UPDATE proof_observation_jobs job
SET state = 'running', started_at = clock_timestamp()
FROM organizations o
WHERE o.id = job.organization_id AND o.slug = sqlc.arg('org_slug') AND job.slug = sqlc.arg('job_slug')
    AND job.request_digest = sqlc.arg('request_digest') AND job.state = 'pending'
    AND job.canceled_at IS NULL AND job.deadline_at > clock_timestamp();

-- name: FinishProofObservation :execrows
UPDATE proof_observation_jobs job
SET state = 'finished', completed_at = clock_timestamp(),
    result = sqlc.arg('observation')::jsonb, snapshot_ciphertext = sqlc.narg('protected_snapshot')::bytea
FROM organizations o
WHERE o.id = job.organization_id AND o.slug = sqlc.arg('org_slug') AND job.slug = sqlc.arg('job_slug')
    AND job.request_digest = sqlc.arg('request_digest') AND job.state = 'running'
    AND job.canceled_at IS NULL AND job.deadline_at > clock_timestamp();

-- name: FinishInterruptedProofObservation :execrows
UPDATE proof_observation_jobs job
SET state = 'finished', completed_at = clock_timestamp(), snapshot_ciphertext = NULL,
    result = jsonb_build_object('outcome', CASE WHEN canceled_at IS NOT NULL THEN 'canceled' ELSE 'worker_lost' END)
FROM organizations o
WHERE o.id = job.organization_id AND o.slug = sqlc.arg('org_slug') AND job.slug = sqlc.arg('job_slug')
    AND job.request_digest = sqlc.arg('request_digest') AND job.state = 'running'
    AND (job.canceled_at IS NOT NULL OR job.deadline_at <= clock_timestamp());

-- name: CancelObsoleteProofObservationJobs :many
WITH selected AS (
SELECT job.id
FROM proof_observation_jobs job JOIN proof_observation_policies policy
    ON policy.organization_id = job.organization_id AND policy.project_environment_id = job.project_environment_id
WHERE job.organization_id = sqlc.arg('organization_id')::integer AND job.project_environment_id = sqlc.arg('project_environment_id')::bigint
    AND job.state IN ('pending', 'running') AND job.canceled_at IS NULL
    AND (NOT policy.enabled OR policy.version <> job.policy_version OR policy.worker_identity <> job.worker_identity)
ORDER BY job.id LIMIT 100 FOR UPDATE OF job
)
UPDATE proof_observation_jobs job
SET canceled_at = coalesce(job.canceled_at, clock_timestamp()),
    state = CASE WHEN job.state = 'pending' THEN 'finished' ELSE job.state END,
    completed_at = CASE WHEN job.state = 'pending' THEN clock_timestamp() ELSE job.completed_at END,
    result = CASE WHEN job.state = 'pending' THEN '{"outcome":"canceled"}'::jsonb ELSE job.result END
FROM selected WHERE job.id = selected.id
RETURNING job.slug, job.request_digest;

-- name: FindScopedProofObservationJob :one
SELECT job.* FROM proof_observation_jobs job
JOIN organizations o ON o.id = job.organization_id
JOIN projects p ON p.id = job.project_id AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = job.project_environment_id AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND job.slug = sqlc.arg('job_slug')
    AND job.metadata_retain_until > statement_timestamp();

-- name: FindProofObservationSlugByDigest :one
SELECT job.slug FROM proof_observation_jobs job
JOIN organizations organization ON organization.id = job.organization_id
WHERE organization.slug = sqlc.arg('org_slug') AND job.request_digest = sqlc.arg('request_digest')
LIMIT 1;

-- name: ListProofObservationMaintenanceScopes :many
SELECT policy.organization_id, policy.project_environment_id, o.slug AS organization_slug, p.slug AS project_slug, e.slug AS environment_slug,
    (e.deleted_at IS NOT NULL OR pe.deleted_at IS NOT NULL)::boolean AS disabled
FROM proof_observation_policies policy
JOIN organizations o ON o.id = policy.organization_id
JOIN projects p ON p.id = policy.project_id AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = policy.project_environment_id AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE (policy.organization_id, policy.project_environment_id) > (sqlc.arg('after_organization_id')::integer, sqlc.arg('after_project_environment_id')::bigint)
ORDER BY policy.organization_id, policy.project_environment_id
LIMIT 100;

-- name: LockProofObservationMaintenanceScope :one
WITH target AS MATERIALIZED (
    SELECT o.id AS organization_id, pe.id AS project_environment_id, o.slug AS organization_slug, p.slug AS project_slug, e.slug AS environment_slug,
        (e.deleted_at IS NOT NULL OR pe.deleted_at IS NOT NULL)::boolean AS disabled
    FROM organizations o JOIN projects p ON p.organization_id = o.id
    JOIN project_environments pe ON pe.project_id = p.id
    JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
    FOR SHARE OF pe, e
)
SELECT target.* FROM target JOIN proof_observation_policies policy
    ON policy.organization_id = target.organization_id AND policy.project_environment_id = target.project_environment_id
FOR UPDATE OF policy;

-- name: DisableProofObservationPolicy :exec
UPDATE proof_observation_policies
SET enabled = false, policy = jsonb_set(policy, '{Enabled}', 'false'::jsonb), updated_at = clock_timestamp()
WHERE organization_id = sqlc.arg('organization_id') AND project_environment_id = sqlc.arg('project_environment_id') AND enabled;

-- name: ProofObservationMaintenanceHealth :one
-- Deployment-only aggregates: no tenant identities or protected values leave this query.
SELECT
    (SELECT coalesce(extract(epoch FROM max(finalized_at)), 0)::double precision
     FROM river_job WHERE kind = 'proof_observation_maintenance' AND queue = 'event_maintenance' AND state = 'completed') AS last_success_timestamp,
    (SELECT count(*) FROM river_job WHERE kind = 'proof_observation_maintenance' AND queue = 'event_maintenance'
        AND state = 'discarded' AND finalized_at > statement_timestamp() - interval '10 minutes') AS recent_failures,
    count(*) FILTER (WHERE job.state IN ('pending', 'running') AND job.canceled_at IS NULL
        AND (NOT policy.enabled OR policy.version <> job.policy_version OR policy.worker_identity <> job.worker_identity
            OR pe.deleted_at IS NOT NULL OR e.deleted_at IS NOT NULL)) AS cancellation_due,
    count(*) FILTER (WHERE job.state IN ('pending', 'running') AND job.deadline_at <= statement_timestamp()) AS expiry_due,
    count(*) FILTER (WHERE job.evidence_retain_until <= statement_timestamp()
        AND (job.target_ciphertext IS NOT NULL OR job.snapshot_ciphertext IS NOT NULL)) AS evidence_due,
    count(*) FILTER (WHERE job.metadata_retain_until <= statement_timestamp()
        AND job.budget_expires_at <= statement_timestamp() AND job.completed_at IS NOT NULL) AS metadata_due
FROM proof_observation_jobs job
JOIN proof_observation_policies policy ON policy.organization_id = job.organization_id AND policy.project_environment_id = job.project_environment_id
JOIN project_environments pe ON pe.id = job.project_environment_id AND pe.project_id = job.project_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = job.organization_id;

-- name: ProofObservationActivity :many
-- Deployment-only counts. The repository maps stored outcomes to the closed vocabulary.
WITH results AS (
    SELECT coalesce(result->>'outcome', 'unknown')::text AS outcome, count(*) AS jobs
    FROM proof_observation_jobs
    WHERE state = 'finished' AND completed_at > statement_timestamp() - interval '10 minutes'
        AND completed_at <= statement_timestamp()
    GROUP BY 1
), starts AS (
    SELECT count(*) AS jobs FROM proof_observation_jobs
    WHERE started_at > statement_timestamp() - interval '10 minutes' AND started_at <= statement_timestamp()
)
SELECT starts.jobs AS starts, coalesce(results.outcome, '')::text AS outcome, coalesce(results.jobs, 0)::bigint AS results
FROM starts LEFT JOIN results ON true;

-- =====================
-- Snowflake workload identity lifecycle
-- =====================

-- name: LockSnowflakeWIFConnection :one
SELECT ds.id
FROM data_sources ds JOIN organizations o ON o.id = ds.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('ds_slug')
FOR UPDATE OF ds;

-- name: RevokeOtherSnowflakeWIFBindings :exec
UPDATE snowflake_wif_bindings b
SET desired = false, state = 'revoking', verified_at = NULL, reconcile_after = CURRENT_TIMESTAMP
FROM organizations o, data_sources ds
WHERE o.id = b.organization_id AND ds.organization_id = b.organization_id AND ds.id = b.data_source_id
    AND o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('ds_slug')
    AND b.desired
    AND (NOT sqlc.arg('enabled')::boolean OR b.account <> sqlc.arg('account') OR b.issuer <> sqlc.arg('issuer'));

-- name: UpsertSnowflakeWIFBinding :exec
INSERT INTO snowflake_wif_bindings(organization_id, data_source_id, issuer, account)
SELECT ds.organization_id, ds.id, sqlc.arg('issuer'), sqlc.arg('account')
FROM data_sources ds JOIN organizations o ON o.id = ds.organization_id
JOIN credentials c ON c.organization_id = ds.organization_id AND c.id = ds.credential_id
WHERE o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('ds_slug')
    AND ds.deleted_at IS NULL AND ds.type = 'snowflake'
    AND ds.config->>'account' = sqlc.arg('account') AND c.status = 'active'
ON CONFLICT (organization_id, data_source_id, issuer, account) DO UPDATE
SET desired = true, state = 'pending', verified_at = NULL, reconcile_after = CURRENT_TIMESTAMP
WHERE NOT snowflake_wif_bindings.desired;

-- name: ListSnowflakeWIFReconciliation :many
SELECT b.id, o.slug AS organization, ds.slug AS data_source
FROM snowflake_wif_bindings b
JOIN organizations o ON o.id = b.organization_id
JOIN data_sources ds ON ds.organization_id = b.organization_id AND ds.id = b.data_source_id
WHERE b.reconcile_after <= CURRENT_TIMESTAMP
ORDER BY b.reconcile_after, b.id
LIMIT 100;

-- name: GetSnowflakeWIFBindingForReconciliation :one
SELECT b.*, o.slug AS organization, ds.slug AS data_source,
    (b.desired AND ds.deleted_at IS NULL AND ds.type = 'snowflake'
        AND ds.config->>'account' = b.account AND c.status = 'active')::boolean AS effective_desired
FROM snowflake_wif_bindings b
JOIN organizations o ON o.id = b.organization_id
JOIN data_sources ds ON ds.organization_id = b.organization_id AND ds.id = b.data_source_id
JOIN credentials c ON c.organization_id = ds.organization_id AND c.id = ds.credential_id
WHERE b.id = sqlc.arg('binding_id') AND o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('ds_slug')
    AND b.reconcile_after <= CURRENT_TIMESTAMP
FOR UPDATE OF b;

-- name: SetSnowflakeWIFBindingState :exec
UPDATE snowflake_wif_bindings b
SET desired = sqlc.arg('desired'), state = sqlc.arg('state'), entry_id = sqlc.arg('entry_id'),
    verified_at = CASE WHEN sqlc.arg('state')::text = 'ready' THEN CURRENT_TIMESTAMP ELSE NULL END,
    reconcile_after = CURRENT_TIMESTAMP + INTERVAL '20 seconds'
FROM organizations o, data_sources ds
WHERE b.organization_id = o.id AND ds.organization_id = b.organization_id AND ds.id = b.data_source_id
    AND b.id = sqlc.arg('binding_id') AND o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('ds_slug');

-- name: DeleteRevokedSnowflakeWIFBinding :exec
DELETE FROM snowflake_wif_bindings b
USING organizations o, data_sources ds
WHERE b.organization_id = o.id AND ds.organization_id = b.organization_id AND ds.id = b.data_source_id
    AND b.id = sqlc.arg('binding_id') AND o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('ds_slug');

-- name: SnowflakeWIFReady :one
SELECT snowflake_wif_ready(sqlc.arg('org_slug')::text, sqlc.arg('ds_slug')::text,
    sqlc.arg('account')::text, sqlc.arg('issuer')::text)::boolean AS ready;

-- name: GetSnowflakeWIFOnboardingState :one
SELECT CASE
    WHEN NOT b.desired THEN 'revoking'
    WHEN b.state = 'ready' AND b.verified_at <= CURRENT_TIMESTAMP - INTERVAL '60 seconds' THEN 'pending'
    ELSE b.state
END::text AS state
FROM snowflake_wif_bindings b
JOIN organizations o ON o.id = b.organization_id
JOIN data_sources ds ON ds.organization_id = b.organization_id AND ds.id = b.data_source_id
WHERE o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('ds_slug')
    AND ds.deleted_at IS NULL AND ds.type = 'snowflake'
    AND b.account = sqlc.arg('account') AND b.issuer = sqlc.arg('issuer');

-- name: ListDataSourceProofConfigurations :many
SELECT ds.slug, ds.name, ds.type, ds.proof_enabled, ds.proof_checks_enabled,
    COALESCE(ds.config #>> '{repository,id}', '')::text AS repository_id,
    ds.is_active, credential.kind AS credential_kind, credential.status AS credential_status,
    credential.revoked_at,
    EXISTS (SELECT 1 FROM proof_change_candidate_mappings mapping JOIN proof_change_mapping_delegations origin ON origin.mapping_id=mapping.id
        WHERE mapping.organization_id=ds.organization_id AND mapping.data_source_id=ds.id AND mapping.disabled_at IS NULL)::boolean AS delegated_mappings,
    NOT EXISTS (SELECT 1 FROM proof_change_candidate_mappings mapping
        WHERE mapping.organization_id = ds.organization_id AND mapping.data_source_id = ds.id
            AND mapping.disabled_at IS NULL
            AND mapping.provider_connection_id IS DISTINCT FROM
                CASE WHEN ds.type = 'github' THEN installation.installation_id::text ELSE ds.slug::text END
    )::boolean AS mappings_current,
    COALESCE(installation.installation_id::text, '')::text AS installation_id,
    (installation.id IS NOT NULL AND installation.suspended_at IS NULL AND installation.deleted_at IS NULL)::boolean AS github_connected,
    EXISTS (SELECT 1 FROM github_app_repositories repository WHERE repository.organization_id=ds.organization_id
        AND repository.installation_id=installation.id AND repository.repository_id::text=ds.config #>> '{repository,id}'
        AND repository.removed_at IS NULL)::boolean AS github_repository_access,
    EXISTS (SELECT 1 FROM gitlab_proof_webhooks webhook WHERE webhook.organization_id=ds.organization_id
        AND webhook.data_source_id=ds.id AND webhook.project_id::text=ds.config #>> '{repository,id}' AND webhook.status='active')::boolean AS gitlab_webhook_ready
FROM data_sources ds
JOIN organizations organization ON organization.id=ds.organization_id
JOIN credentials credential ON credential.organization_id=ds.organization_id AND credential.id=ds.credential_id
LEFT JOIN github_app_installations installation ON installation.organization_id=ds.organization_id
WHERE organization.slug=sqlc.arg('org_slug') AND ds.deleted_at IS NULL
    AND ds.type IN ('github', 'gitlab', 'git')
    AND (sqlc.arg('data_source_slug')::text='' OR ds.slug=sqlc.arg('data_source_slug'))
ORDER BY ds.name, ds.slug;

-- name: ListDataSourceProofTargets :many
SELECT project.slug AS project_slug, environment.slug AS environment_slug, mapping.target_ref, mapping.pipeline_path, mapping.compare_deployed
FROM proof_change_candidate_mappings mapping
JOIN organizations organization ON organization.id=mapping.organization_id
JOIN data_sources ds ON ds.organization_id=mapping.organization_id AND ds.id=mapping.data_source_id
JOIN projects project ON project.organization_id=mapping.organization_id AND project.id=mapping.project_id
JOIN project_environments pe ON pe.project_id=project.id AND pe.id=mapping.project_environment_id
JOIN environments environment ON environment.organization_id=mapping.organization_id AND environment.id=pe.environment_id
WHERE organization.slug=sqlc.arg('org_slug') AND ds.slug=sqlc.arg('data_source_slug') AND mapping.disabled_at IS NULL
ORDER BY project.slug, environment.slug, mapping.pipeline_path;

-- name: ListDataSourceProofTargetContexts :many
SELECT project.slug AS project_slug, environment.slug AS environment_slug,
    ('refs/heads/' || project.pipeline_backend_tracked_branch)::text AS target_ref,
    project.pipeline_backend_pipeline_dir AS pipeline_directory
FROM projects project
JOIN organizations organization ON organization.id=project.organization_id
JOIN data_sources ds ON ds.organization_id=project.organization_id AND ds.id=project.pipeline_backend_data_source_id
JOIN project_environments pe ON pe.project_id=project.id AND pe.deleted_at IS NULL
JOIN environments environment ON environment.organization_id=project.organization_id AND environment.id=pe.environment_id AND environment.deleted_at IS NULL
WHERE organization.slug=sqlc.arg('org_slug') AND ds.slug=sqlc.arg('data_source_slug') AND ds.deleted_at IS NULL
ORDER BY project.slug, environment.slug;

-- name: SetDataSourceProofControls :execrows
UPDATE data_sources ds
SET proof_enabled=sqlc.arg('enabled'), proof_checks_enabled=sqlc.arg('publish_checks'), updated_at=CURRENT_TIMESTAMP
FROM organizations organization
WHERE organization.id=ds.organization_id AND organization.slug=sqlc.arg('org_slug')
    AND ds.slug=sqlc.arg('data_source_slug') AND ds.deleted_at IS NULL;

-- name: RetireDataSourceProofTargets :exec
UPDATE proof_change_candidate_mappings mapping SET disabled_at=CURRENT_TIMESTAMP
FROM organizations organization, data_sources ds
WHERE organization.id=mapping.organization_id AND ds.organization_id=mapping.organization_id AND ds.id=mapping.data_source_id
    AND organization.slug=sqlc.arg('org_slug') AND ds.slug=sqlc.arg('data_source_slug') AND mapping.disabled_at IS NULL;

-- name: ProofReceiptPublicationEnabled :one
SELECT EXISTS (
    SELECT 1 FROM proof_receipts receipt
    JOIN organizations organization ON organization.id=receipt.organization_id
    JOIN active_proof_candidate_mappings mapping ON mapping.organization_id=receipt.organization_id AND mapping.id=receipt.mapping_id
    JOIN data_sources ds ON ds.organization_id=mapping.organization_id AND ds.id=mapping.data_source_id
    WHERE organization.slug=sqlc.arg('org_slug') AND receipt.slug=sqlc.arg('receipt_slug') AND ds.proof_checks_enabled
        AND receipt.delegated_publication_job_id IS NOT DISTINCT FROM sqlc.narg('delegated_job_id')::bigint
        AND receipt.receipt->'operational' IS NULL
        AND LEAST(receipt.retain_until, receipt.created_at + interval '168 hours') > statement_timestamp()
)::boolean;

-- name: FindProofPublicationProvider :one
SELECT ds.slug::varchar AS source_slug, mapping.provider::text AS provider, mapping.repository_id::text AS repository_id,
    credential.slug::varchar AS credential_slug, credential.updated_at AS credential_updated_at,
    encode(sha256(convert_to(ds.config::text, 'UTF8')), 'hex')::text AS config_digest,
    coalesce(installation.installation_id, 0)::bigint AS github_installation_id,
    coalesce(installation.account_id, 0)::bigint AS github_account_id,
    coalesce(repository.full_name, '')::text AS github_repository_name
FROM proof_receipts receipt
JOIN organizations org ON org.id = receipt.organization_id
JOIN eligible_proof_candidate_mappings mapping ON (mapping.organization_id, mapping.id) = (receipt.organization_id, receipt.mapping_id)
JOIN data_sources ds ON (ds.organization_id, ds.id) = (mapping.organization_id, mapping.data_source_id)
JOIN credentials credential ON (credential.organization_id, credential.id) = (ds.organization_id, ds.credential_id)
LEFT JOIN github_app_installations installation ON mapping.provider = 'github' AND installation.organization_id = org.id
    AND installation.installation_id::text = mapping.provider_connection_id
    AND installation.suspended_at IS NULL AND installation.deleted_at IS NULL
LEFT JOIN github_app_repositories repository ON (repository.organization_id, repository.installation_id) = (org.id, installation.id)
    AND repository.repository_id::text = mapping.repository_id AND repository.removed_at IS NULL
LEFT JOIN credential_oauth_grants oauth ON oauth.credential_id = credential.id
WHERE org.slug = sqlc.arg('org_slug') AND receipt.slug = sqlc.arg('receipt_slug')
    AND ((sqlc.arg('standing_mapping_id')::bigint = 0 AND NOT mapping.delegated)
        OR (sqlc.arg('standing_mapping_id')::bigint = mapping.id AND mapping.delegated AND receipt.delegated_publication_job_id IS NULL))
    AND ds.proof_checks_enabled AND receipt.receipt->'operational' IS NULL
    AND LEAST(receipt.retain_until, receipt.created_at + interval '168 hours') > statement_timestamp()
    AND receipt.receipt #>> '{candidate,provider_connection_slug}' = ds.slug
    AND receipt.receipt #>> '{candidate,repository_id}' = mapping.repository_id
    AND receipt.receipt #>> '{candidate,target_ref}' = mapping.target_ref
    AND receipt.receipt #>> '{candidate,pipeline_path}' = mapping.pipeline_path
    AND ((mapping.provider = 'github' AND credential.kind = 'static_secret' AND repository.id IS NOT NULL)
        OR (mapping.provider = 'gitlab' AND credential.kind = 'oauth2_grant' AND oauth.provider = 'gitlab'));

-- name: ProofPublicationCredentialVersion :one
SELECT coalesce(job.metadata->>'proof_credential_version', job.args #>> '{provider,credential_version}', '')::text AS credential_version
FROM river_job job WHERE job.id = sqlc.arg('job_id')::bigint AND job.kind = 'proof_publication' AND job.queue IN ('proof_publication_delegated_v2','proof_publication_standing');

-- name: AdvanceProofPublicationCredentialVersion :execrows
UPDATE river_job job SET metadata = jsonb_set(job.metadata, '{proof_credential_version}', to_jsonb(sqlc.arg('next_version')::text))
WHERE job.id = sqlc.arg('job_id')::bigint AND job.kind = 'proof_publication' AND job.queue IN ('proof_publication_delegated_v2','proof_publication_standing')
    AND coalesce(job.metadata->>'proof_credential_version', job.args #>> '{provider,credential_version}') = sqlc.arg('previous_version')::text;

-- name: ProofPublicationCreationPending :one
SELECT EXISTS (
    SELECT 1 FROM delegated_proof_pending_creations pending
    JOIN organizations org ON org.id = pending.organization_id
    WHERE org.slug = sqlc.arg('org_slug') AND pending.provider = sqlc.arg('provider')::text
        AND pending.repository_id = sqlc.arg('repository_id')::text AND pending.external_id = sqlc.arg('external_id')::text
)::boolean;

-- name: MarkProofPublicationCreationPending :execrows
INSERT INTO delegated_proof_pending_creations (organization_id, provider, repository_id, external_id)
SELECT org.id, sqlc.arg('provider')::text, sqlc.arg('repository_id')::text, sqlc.arg('external_id')::text
FROM organizations org WHERE org.slug = sqlc.arg('org_slug')
ON CONFLICT DO NOTHING;

-- name: ConfirmProofPublicationCreation :exec
DELETE FROM delegated_proof_pending_creations pending USING organizations org
WHERE org.id = pending.organization_id AND org.slug = sqlc.arg('org_slug') AND pending.provider = sqlc.arg('provider')::text
    AND pending.repository_id = sqlc.arg('repository_id')::text AND pending.external_id = sqlc.arg('external_id')::text;

-- name: BindDelegatedProofPublication :execrows
-- NULL means native. Zero preserves delegated origin until a job is bound.
UPDATE proof_receipts receipt
SET delegated_publication_job_id = sqlc.arg('job_id')
FROM organizations organization
WHERE organization.id = receipt.organization_id AND organization.slug = sqlc.arg('org_slug')
    AND receipt.slug = sqlc.arg('receipt_slug')
    AND receipt.delegated_publication_job_id = sqlc.arg('previous_job_id')::bigint;

-- name: FindOrganizationGitLabOAuthGrant :one
SELECT c.*, g.id AS grant_id, g.provider, g.encrypted_token_set, g.access_token_expires_at, g.scopes, g.account, g.last_refreshed_at, g.created_at AS grant_created_at, g.updated_at AS grant_updated_at
FROM organization_gitlab_connections connection JOIN organizations o ON o.id = connection.organization_id JOIN credentials c ON c.organization_id = connection.organization_id AND c.id = connection.credential_id JOIN credential_oauth_grants g ON g.credential_id = c.id
WHERE o.slug = sqlc.arg('org_slug') AND c.kind = 'oauth2_grant';

-- name: FindOrganizationGitLabConnection :one
SELECT c.* FROM organization_gitlab_connections connection JOIN organizations o ON o.id = connection.organization_id JOIN credentials c ON c.organization_id = connection.organization_id AND c.id = connection.credential_id WHERE o.slug = sqlc.arg('org_slug');

-- name: CreateOrganizationGitLabOAuthInstall :one
INSERT INTO credential_oauth_installs (organization_id, organization_gitlab_connection_id, slug, provider, state_hash, intent, expected_credential_id, expected_credential_status, actor_type, actor_slug, requested_scopes, expires_at, repository_setup_slug, repository_setup_project_slug)
SELECT connection.organization_id, connection.id, sqlc.arg('install_slug'), sqlc.arg('provider'), sqlc.arg('state_hash'), sqlc.arg('intent'), c.id, c.status, sqlc.arg('actor_type'), sqlc.narg('actor_slug'), sqlc.arg('requested_scopes')::text[], sqlc.arg('expires_at'), sqlc.narg('repository_setup_slug'), sqlc.narg('repository_setup_project_slug')
FROM organization_gitlab_connections connection JOIN organizations o ON o.id=connection.organization_id JOIN credentials c ON c.organization_id=connection.organization_id AND c.id=connection.credential_id
WHERE o.slug=sqlc.arg('org_slug')
RETURNING *;

-- name: LockOrganizationGitLabOAuthGrantIntent :one
SELECT c.slug AS credential_slug, c.kind, c.status, EXISTS (SELECT 1 FROM credential_oauth_grants g WHERE g.credential_id = c.id) AS has_grant
FROM organization_gitlab_connections connection JOIN organizations o ON o.id = connection.organization_id JOIN credentials c ON c.organization_id = connection.organization_id AND c.id = connection.credential_id
WHERE o.slug = sqlc.arg('org_slug') FOR UPDATE OF connection, c;

-- name: CreateOrganizationGitLabOAuthGrant :one
WITH target AS (
 SELECT connection.id, connection.organization_id, connection.credential_id AS old_credential_id, c.kind AS old_kind, c.status AS old_status FROM organization_gitlab_connections connection JOIN organizations o ON o.id=connection.organization_id JOIN credentials c ON c.organization_id=connection.organization_id AND c.id=connection.credential_id WHERE o.slug=sqlc.arg('org_slug') FOR UPDATE OF connection,c
), inserted AS (
 INSERT INTO credentials (organization_id,slug,kind,status) SELECT organization_id,sqlc.arg('credential_slug'),'oauth2_grant',sqlc.arg('status') FROM target WHERE sqlc.arg('intent')='rotate_grant' RETURNING *
), selected AS (
 SELECT old_credential_id AS id FROM target WHERE sqlc.arg('intent')='create_grant' AND old_kind='oauth2_grant' AND old_status='pending' UNION ALL SELECT id FROM inserted
), attached AS (
 UPDATE organization_gitlab_connections connection SET credential_id=selected.id,updated_at=NOW() FROM target,selected WHERE connection.id=target.id RETURNING target.old_credential_id,selected.id AS credential_id,connection.organization_id,connection.id AS connection_id
), activated_pending AS (UPDATE credentials c SET status='active',failure_code=NULL,failure_message=NULL,updated_at=NOW() FROM target WHERE c.id=target.old_credential_id AND sqlc.arg('intent')='create_grant' RETURNING c.*), active AS (SELECT * FROM inserted UNION ALL SELECT * FROM activated_pending), sources AS (UPDATE data_sources ds SET credential_id=attached.credential_id,is_active=false,test_error='Test the repository connection after reconnecting GitLab',connection_test_revision=ds.connection_test_revision+1,updated_at=NOW() FROM attached WHERE ds.organization_id=attached.organization_id AND ds.organization_gitlab_connection_id=attached.connection_id RETURNING ds.id), retired AS (UPDATE credentials c SET status='rotated',encrypted_payload=NULL,rotated_at=NOW(),updated_at=NOW() FROM attached WHERE c.id=attached.old_credential_id AND c.id<>attached.credential_id RETURNING c.id), tombstone AS (UPDATE credential_oauth_grants g SET encrypted_token_set=decode('', 'hex'),updated_at=NOW() FROM retired WHERE g.credential_id=retired.id), oauth_grant AS (
 INSERT INTO credential_oauth_grants (credential_id,provider,encrypted_token_set,access_token_expires_at,scopes,account,last_refreshed_at) SELECT attached.credential_id,sqlc.arg('provider'),sqlc.arg('encrypted_token_set'),sqlc.arg('access_token_expires_at'),sqlc.arg('scopes')::text[],sqlc.arg('account')::jsonb,sqlc.narg('last_refreshed_at') FROM attached ON CONFLICT (credential_id) DO UPDATE SET provider=EXCLUDED.provider,encrypted_token_set=EXCLUDED.encrypted_token_set,access_token_expires_at=EXCLUDED.access_token_expires_at,scopes=EXCLUDED.scopes,account=EXCLUDED.account,last_refreshed_at=EXCLUDED.last_refreshed_at,updated_at=NOW() RETURNING *
) SELECT active.*,oauth_grant.id AS grant_id,oauth_grant.provider,oauth_grant.encrypted_token_set,oauth_grant.access_token_expires_at,oauth_grant.scopes,oauth_grant.account,oauth_grant.last_refreshed_at,oauth_grant.created_at AS grant_created_at,oauth_grant.updated_at AS grant_updated_at FROM active JOIN oauth_grant ON oauth_grant.credential_id=active.id;

-- name: CreateOrganizationGitLabConnection :one
WITH credential AS (
    INSERT INTO credentials (organization_id, slug, kind, status)
    SELECT id, sqlc.arg('credential_slug'), 'oauth2_grant', 'pending'
    FROM organizations WHERE slug = sqlc.arg('org_slug')
    RETURNING *
), connection AS (
    INSERT INTO organization_gitlab_connections (organization_id, credential_id)
    SELECT organization_id, id FROM credential
    RETURNING organization_id, credential_id
)
SELECT credential.* FROM credential JOIN connection ON connection.credential_id = credential.id;

-- name: AttachOrganizationGitLabConnection :one
WITH target AS (
    SELECT ds.id, ds.organization_id, ds.credential_id
    FROM data_sources ds
    JOIN organizations organization ON organization.id = ds.organization_id
    WHERE organization.slug = sqlc.arg('org_slug')
        AND ds.slug = sqlc.arg('data_source_slug')
        AND ds.type = 'gitlab' AND ds.deleted_at IS NULL
        AND ds.config #>> '{repository,id}' = sqlc.arg('expected_repository_id')::text
    FOR UPDATE OF ds
), attached AS (
    UPDATE data_sources ds
    SET credential_id = connection.credential_id,
        is_active = false,
        organization_gitlab_connection_id = connection.id,
        connection_test_revision = ds.connection_test_revision + 1,
        updated_at = NOW()
    FROM target
    JOIN organization_gitlab_connections connection ON connection.organization_id = target.organization_id
    JOIN credentials credential ON credential.organization_id = connection.organization_id AND credential.id = connection.credential_id
    WHERE ds.id = target.id
        AND credential.slug = sqlc.arg('expected_credential_slug') AND credential.status = 'active'
    RETURNING ds.id, ds.credential_id, target.credential_id AS old_credential_id
), retired AS (
    UPDATE credentials credential
    SET status = 'rotated', encrypted_payload = NULL, rotated_at = NOW(), updated_at = NOW()
    FROM attached
    WHERE credential.id = attached.old_credential_id
        AND credential.id <> attached.credential_id
        AND NOT EXISTS (SELECT 1 FROM data_sources other WHERE other.credential_id = credential.id AND other.id <> attached.id)
        AND NOT EXISTS (SELECT 1 FROM organization_gitlab_connections connection WHERE connection.credential_id = credential.id)
    RETURNING credential.id
), tombstone AS (
    UPDATE credential_oauth_grants oauth_grant
    SET encrypted_token_set = decode('', 'hex'), updated_at = NOW()
    FROM retired WHERE oauth_grant.credential_id = retired.id
)
SELECT id FROM attached;

-- name: ListProofReceiptMaintenanceOrganizations :many
SELECT DISTINCT organization.slug, receipt.organization_id
FROM organizations organization
JOIN proof_receipts receipt ON receipt.organization_id = organization.id
WHERE receipt.organization_id > sqlc.arg('after_organization_id')::integer
ORDER BY receipt.organization_id
LIMIT 100;

-- name: DeleteExpiredProofReceipts :many
WITH expired AS MATERIALIZED (
    SELECT receipt.id FROM proof_receipts receipt
    JOIN organizations organization ON organization.id = receipt.organization_id
    WHERE organization.slug = sqlc.arg('org_slug')
        AND LEAST(receipt.retain_until, receipt.created_at + interval '168 hours') <= statement_timestamp()
    ORDER BY receipt.created_at, receipt.id
    LIMIT 100
    FOR UPDATE OF receipt
), cleared AS (
    UPDATE proof_receipts receipt SET supersedes_receipt_id = NULL
    FROM organizations organization
    WHERE organization.id = receipt.organization_id AND organization.slug = sqlc.arg('org_slug')
        AND receipt.supersedes_receipt_id IN (SELECT id FROM expired)
        AND receipt.id NOT IN (SELECT id FROM expired)
    RETURNING receipt.id
)
DELETE FROM proof_receipts receipt USING organizations organization
WHERE organization.id = receipt.organization_id AND organization.slug = sqlc.arg('org_slug')
    AND receipt.id IN (SELECT id FROM expired)
    AND (SELECT count(*) FROM cleared) >= 0
RETURNING receipt.slug, receipt.receipt_key, receipt.evidence_id;

-- name: DeleteUnusedProofEvidence :exec
DELETE FROM proof_evidence evidence USING organizations organization
WHERE evidence.organization_id = organization.id AND organization.slug = sqlc.arg('org_slug')
    AND evidence.id = ANY(sqlc.arg('evidence_ids')::bigint[])
    AND NOT EXISTS (SELECT 1 FROM proof_receipts receipt WHERE receipt.organization_id = evidence.organization_id AND receipt.evidence_id = evidence.id);

-- =====================
-- ODCS contract catalog
-- =====================

-- name: CreateODCSContract :one
INSERT INTO odcs_contracts (organization_id, project_id, slug, name, odcs_id)
SELECT p.organization_id, p.id, sqlc.arg('contract_slug'), sqlc.arg('name'), sqlc.arg('odcs_id')
FROM projects p JOIN organizations o ON o.id = p.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
RETURNING *;

-- name: FindODCSContract :one
SELECT c.* FROM odcs_contracts c
JOIN organizations o ON o.id = c.organization_id
JOIN projects p ON p.id = c.project_id AND p.organization_id = c.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
AND c.slug = sqlc.arg('contract_slug');

-- name: LockODCSContract :one
SELECT c.* FROM odcs_contracts c
JOIN organizations o ON o.id = c.organization_id
JOIN projects p ON p.id = c.project_id AND p.organization_id = c.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
AND c.slug = sqlc.arg('contract_slug') FOR UPDATE OF c;

-- name: UpdateODCSContract :one
UPDATE odcs_contracts c SET name = sqlc.arg('name'), status = sqlc.arg('status'), updated_at = NOW()
FROM projects p JOIN organizations o ON o.id = p.organization_id
WHERE c.project_id = p.id AND c.organization_id = p.organization_id
AND o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
AND c.slug = sqlc.arg('contract_slug') RETURNING c.*;

-- name: CreateODCSRevision :one
INSERT INTO odcs_contract_revisions (organization_id, project_id, contract_id, slug, digest,
    odcs_version, document_version, declared_status, document, schema_objects)
SELECT c.organization_id, c.project_id, c.id, sqlc.arg('revision_slug'), sqlc.arg('digest'),
    sqlc.arg('odcs_version'), sqlc.arg('document_version'), sqlc.arg('declared_status'),
    sqlc.arg('document'), sqlc.arg('schema_objects')
FROM odcs_contracts c JOIN organizations o ON o.id = c.organization_id
JOIN projects p ON p.id = c.project_id AND p.organization_id = c.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
AND c.slug = sqlc.arg('contract_slug') AND c.status = 'active' RETURNING *;

-- name: FindODCSRevision :one
SELECT r.* FROM odcs_contract_revisions r
JOIN odcs_contracts c ON c.id = r.contract_id AND c.project_id = r.project_id AND c.organization_id = r.organization_id
JOIN projects p ON p.id = c.project_id AND p.organization_id = c.organization_id
JOIN organizations o ON o.id = c.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
AND c.slug = sqlc.arg('contract_slug') AND r.slug = sqlc.arg('revision_slug');

-- name: LockReviewedODCSRevision :one
SELECT r.digest FROM odcs_contract_revisions r
JOIN odcs_contracts c ON c.id = r.contract_id AND c.project_id = r.project_id AND c.organization_id = r.organization_id
JOIN projects p ON p.id = c.project_id AND p.organization_id = c.organization_id
JOIN organizations o ON o.id = c.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND c.slug = sqlc.arg('contract_slug') AND r.slug = sqlc.arg('revision_slug')
FOR SHARE OF c, r NOWAIT;

-- name: ListODCSContracts :many
SELECT c.* FROM odcs_contracts c
JOIN projects p ON p.id = c.project_id AND p.organization_id = c.organization_id
JOIN organizations o ON o.id = c.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
AND (sqlc.narg('cursor_slug')::text IS NULL OR
    (sqlc.arg('order_dir')::text = 'asc' AND (c.created_at, c.slug) > (sqlc.narg('cursor_timestamp')::timestamptz, sqlc.narg('cursor_slug')::text)) OR
    (sqlc.arg('order_dir')::text = 'desc' AND (c.created_at, c.slug) < (sqlc.narg('cursor_timestamp')::timestamptz, sqlc.narg('cursor_slug')::text)))
ORDER BY
    CASE WHEN sqlc.arg('order_dir')::text = 'asc' THEN c.created_at END ASC,
    CASE WHEN sqlc.arg('order_dir')::text = 'desc' THEN c.created_at END DESC,
    CASE WHEN sqlc.arg('order_dir')::text = 'asc' THEN c.slug END ASC,
    CASE WHEN sqlc.arg('order_dir')::text = 'desc' THEN c.slug END DESC
LIMIT sqlc.arg('limit_count');

-- name: ListODCSRevisions :many
SELECT r.id, r.organization_id, r.project_id, r.contract_id, r.slug, r.digest, r.odcs_version, r.document_version, r.declared_status, r.status, r.schema_objects, r.created_at FROM odcs_contract_revisions r
JOIN odcs_contracts c ON c.id = r.contract_id AND c.organization_id = r.organization_id AND c.project_id = r.project_id
JOIN projects p ON p.id = c.project_id AND p.organization_id = c.organization_id
JOIN organizations o ON o.id = c.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
AND c.slug = sqlc.arg('contract_slug')
AND (sqlc.narg('cursor_slug')::text IS NULL OR
    (sqlc.arg('order_dir')::text = 'asc' AND (r.created_at, r.slug) > (sqlc.narg('cursor_timestamp')::timestamptz, sqlc.narg('cursor_slug')::text)) OR
    (sqlc.arg('order_dir')::text = 'desc' AND (r.created_at, r.slug) < (sqlc.narg('cursor_timestamp')::timestamptz, sqlc.narg('cursor_slug')::text)))
ORDER BY
    CASE WHEN sqlc.arg('order_dir')::text = 'asc' THEN r.created_at END ASC,
    CASE WHEN sqlc.arg('order_dir')::text = 'desc' THEN r.created_at END DESC,
    CASE WHEN sqlc.arg('order_dir')::text = 'asc' THEN r.slug END ASC,
    CASE WHEN sqlc.arg('order_dir')::text = 'desc' THEN r.slug END DESC
LIMIT sqlc.arg('limit_count');


-- name: ListODCSConsumerSnapshots :many
WITH scope AS (
    SELECT p.id, p.organization_id FROM projects p JOIN organizations o ON o.id = p.organization_id
    WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
), snapshots AS (
    SELECT 'deployed'::text AS origin, e.slug::text AS environment_slug,
           v.spec_hash, v.spec_jsonb, v.resolved_contracts
    FROM scope p
    JOIN pipeline_specs ps ON ps.project_id = p.id AND ps.deleted_at IS NULL
    JOIN project_environments pe ON pe.project_id = p.id AND pe.deleted_at IS NULL
    JOIN environments e ON e.id = pe.environment_id AND e.organization_id = p.organization_id AND e.deleted_at IS NULL
    JOIN pipeline_deployments d ON d.project_environment_id = pe.id AND d.pipeline_slug = ps.slug
    JOIN pipeline_versions v ON v.id = d.current_version_id AND v.project_id = p.id AND v.pipeline_slug = ps.slug
    UNION ALL
    SELECT 'candidate'::text, ''::text, ps.spec_hash, ps.spec_jsonb, '[]'::jsonb
    FROM scope p JOIN pipeline_specs ps ON ps.project_id = p.id AND ps.deleted_at IS NULL
    UNION ALL
    SELECT DISTINCT 'draft'::text, ''::text, ''::text, d.spec_jsonb, '[]'::jsonb
    FROM scope p JOIN pipeline_specs ps ON ps.project_id = p.id AND ps.deleted_at IS NULL
    JOIN pipeline_drafts d ON d.project_id = p.id AND d.pipeline_slug = ps.slug
)
SELECT origin, environment_slug, spec_hash, spec_jsonb, resolved_contracts
FROM snapshots ORDER BY origin, environment_slug, spec_hash, spec_jsonb::text;

-- name: FindODCSContractByIdentity :one
SELECT c.* FROM odcs_contracts c
JOIN organizations o ON o.id = c.organization_id
JOIN projects p ON p.id = c.project_id AND p.organization_id = c.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
AND c.odcs_id = sqlc.arg('odcs_id');

-- name: FindODCSRevisionByDigest :one
SELECT r.* FROM odcs_contract_revisions r
JOIN odcs_contracts c ON c.id = r.contract_id AND c.organization_id = r.organization_id AND c.project_id = r.project_id
JOIN projects p ON p.id = c.project_id AND p.organization_id = c.organization_id
JOIN organizations o ON o.id = c.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
AND c.slug = sqlc.arg('contract_slug') AND r.digest = sqlc.arg('digest');

-- name: CreateODCSArtifact :execrows
INSERT INTO odcs_artifacts (organization_id, project_id, contract_id, revision_slug,
    source_repo, source_commit, source_path, format, artifact_digest, original)
SELECT c.organization_id, c.project_id, c.id, sqlc.arg('revision_slug'),
    sqlc.arg('source_repo'), sqlc.arg('source_commit'), sqlc.arg('source_path'),
    sqlc.arg('format'), sqlc.arg('artifact_digest'), sqlc.arg('original')
FROM odcs_contracts c JOIN organizations o ON o.id = c.organization_id
JOIN projects p ON p.id = c.project_id AND p.organization_id = c.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND c.slug = sqlc.arg('contract_slug')
ON CONFLICT (project_id, source_repo, source_commit, source_path) DO NOTHING;

-- name: FindODCSArtifact :one
SELECT a.*, c.slug AS contract_slug FROM odcs_artifacts a
JOIN odcs_contracts c ON c.id = a.contract_id AND c.organization_id = a.organization_id AND c.project_id = a.project_id
JOIN projects p ON p.id = a.project_id AND p.organization_id = a.organization_id
JOIN organizations o ON o.id = a.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
AND (
    (sqlc.arg('public_id')::text = '' AND a.source_repo = sqlc.arg('source_repo'))
    OR a.public_id = sqlc.arg('public_id')
)
AND a.source_commit = sqlc.arg('source_commit')
AND a.source_path = sqlc.arg('source_path');

-- name: SaveHTTPOAuthApp :one
WITH target AS (
    UPDATE data_sources ds
    SET connection_test_revision = connection_test_revision + 1, updated_at = NOW()
    FROM organizations o
    WHERE o.id = ds.organization_id
        AND o.slug = sqlc.arg('org_slug')
        AND ds.slug = sqlc.arg('data_source_slug')
        AND ds.type = 'http'
        AND ds.deleted_at IS NULL
    RETURNING ds.organization_id, ds.id
)
INSERT INTO credential_http_oauth_apps (organization_id, data_source_id, encrypted_config)
SELECT organization_id, id, sqlc.arg('encrypted_config') FROM target
ON CONFLICT (organization_id, data_source_id)
DO UPDATE SET encrypted_config = EXCLUDED.encrypted_config, updated_at = NOW()
RETURNING encrypted_config;

-- name: FindHTTPOAuthApp :one
SELECT app.encrypted_config
FROM credential_http_oauth_apps app
JOIN organizations o ON o.id = app.organization_id
JOIN data_sources ds ON ds.organization_id = app.organization_id AND ds.id = app.data_source_id
WHERE o.slug = sqlc.arg('org_slug')
    AND ds.slug = sqlc.arg('data_source_slug')
    AND ds.type = 'http'
    AND ds.deleted_at IS NULL;

-- name: ClaimHTTPOAuthRefresh :one
WITH claimed AS (
    UPDATE credential_http_oauth_apps app
    SET refresh_claim_id = sqlc.arg('claim_id')::text,
        refresh_claim_expires_at = NOW() + INTERVAL '1 minute'
    FROM data_sources ds
    JOIN organizations o ON o.id = ds.organization_id
    JOIN credentials c ON c.organization_id = ds.organization_id AND c.id = ds.credential_id
    JOIN credential_oauth_grants g ON g.credential_id = c.id
    WHERE app.organization_id = ds.organization_id AND app.data_source_id = ds.id
        AND o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('data_source_slug')
        AND c.slug = sqlc.arg('credential_slug') AND c.status = 'active'
        AND g.provider = 'http' AND g.updated_at = sqlc.arg('grant_updated_at')
        AND ds.deleted_at IS NULL
        AND (app.refresh_claim_id IS NULL OR app.refresh_claim_expires_at <= NOW())
    RETURNING app.data_source_id
), source_claimed AS (
    UPDATE credential_oauth_grants g
    SET refresh_claim_id = sqlc.arg('claim_id')::text,
        refresh_claim_expires_at = NOW() + INTERVAL '1 minute'
    FROM data_sources ds
    JOIN organizations o ON o.id = ds.organization_id
    JOIN credentials c ON c.organization_id = ds.organization_id AND c.id = ds.credential_id
    WHERE g.credential_id = c.id AND c.status = 'active'
        AND o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('data_source_slug')
        AND c.slug = sqlc.arg('credential_slug') AND ds.deleted_at IS NULL
        AND ((ds.type = 'stripe' AND g.provider IN ('stripe_test', 'stripe_live') AND g.provider = 'stripe_' || (ds.config ->> 'mode'))
            OR (ds.type = 'hubspot' AND g.provider = 'hubspot')
            OR (ds.type = 'google_workspace' AND g.provider = 'google_workspace')
            OR (ds.type = 'bigquery' AND g.provider = 'bigquery'))
        AND g.provider = sqlc.arg('provider')::text AND g.updated_at = sqlc.arg('grant_updated_at')
        AND (g.refresh_claim_id IS NULL OR g.refresh_claim_expires_at <= NOW())
    RETURNING g.id
), gitlab_claimed AS (
    UPDATE credential_oauth_grants g
    SET refresh_claim_id = sqlc.arg('claim_id')::text,
        refresh_claim_expires_at = NOW() + INTERVAL '1 minute'
    FROM credentials c JOIN organizations o ON o.id = c.organization_id
    WHERE g.credential_id = c.id AND c.status = 'active' AND c.revoked_at IS NULL
        AND o.slug = sqlc.arg('org_slug') AND c.slug = sqlc.arg('credential_slug')
        AND sqlc.arg('provider')::text = 'gitlab' AND g.provider = 'gitlab'
        AND g.updated_at = sqlc.arg('grant_updated_at')
        AND (g.refresh_claim_id IS NULL OR g.refresh_claim_expires_at <= NOW())
        AND (EXISTS (SELECT 1 FROM data_sources ds WHERE ds.organization_id = o.id AND ds.credential_id = c.id
            AND ds.slug = sqlc.arg('data_source_slug') AND ds.type = 'gitlab' AND ds.deleted_at IS NULL)
            OR (sqlc.arg('data_source_slug') = '' AND EXISTS (SELECT 1 FROM organization_gitlab_connections connection
                WHERE connection.organization_id = o.id AND connection.credential_id = c.id)))
    RETURNING g.id
)
SELECT EXISTS (SELECT 1 FROM claimed UNION ALL SELECT 1 FROM source_claimed UNION ALL SELECT 1 FROM gitlab_claimed);

-- name: ReleaseHTTPOAuthRefresh :exec
WITH source_released AS (
    UPDATE credential_oauth_grants g
    SET refresh_claim_id = NULL, refresh_claim_expires_at = NULL
    FROM data_sources ds
    JOIN organizations o ON o.id = ds.organization_id
    JOIN credentials c ON c.organization_id = ds.organization_id AND c.id = ds.credential_id
    WHERE g.credential_id = c.id
        AND ((ds.type = 'stripe' AND g.provider IN ('stripe_test', 'stripe_live'))
            OR (ds.type = 'hubspot' AND g.provider = 'hubspot')
            OR (ds.type = 'google_workspace' AND g.provider = 'google_workspace')
            OR (ds.type = 'bigquery' AND g.provider = 'bigquery'))
        AND o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('data_source_slug')
        AND g.refresh_claim_id = sqlc.arg('claim_id')::text
), gitlab_released AS (
    UPDATE credential_oauth_grants g
    SET refresh_claim_id = NULL, refresh_claim_expires_at = NULL
    FROM credentials c JOIN organizations o ON o.id = c.organization_id
    WHERE g.credential_id = c.id AND g.provider = 'gitlab' AND o.slug = sqlc.arg('org_slug')
        AND g.refresh_claim_id = sqlc.arg('claim_id')::text
)
UPDATE credential_http_oauth_apps app
SET refresh_claim_id = NULL, refresh_claim_expires_at = NULL
FROM data_sources ds JOIN organizations o ON o.id = ds.organization_id
WHERE app.organization_id = ds.organization_id AND app.data_source_id = ds.id
    AND o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('data_source_slug')
    AND app.refresh_claim_id = sqlc.arg('claim_id')::text;

-- name: CreatePipelineCompiledPlan :one
INSERT INTO pipeline_compiled_plans (
    project_id, pipeline_slug, digest, authored_spec_hash, format_version, materialization
)
SELECT
    p.id, sqlc.arg('pipeline_slug'), sqlc.arg('digest'), sqlc.arg('authored_spec_hash'),
    sqlc.arg('format_version'), sqlc.arg('materialization')
FROM projects p
JOIN organizations o ON o.id = p.organization_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
ON CONFLICT (project_id, pipeline_slug, digest) DO NOTHING
RETURNING pipeline_slug, digest, authored_spec_hash, format_version, materialization, created_at;

-- name: FindPipelineCompiledPlan :one
SELECT
    plan.pipeline_slug, plan.digest, plan.authored_spec_hash, plan.format_version,
    plan.materialization, plan.created_at
FROM pipeline_compiled_plans plan
JOIN projects p ON p.id = plan.project_id
JOIN organizations o ON o.id = p.organization_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND plan.pipeline_slug = sqlc.arg('pipeline_slug')
    AND plan.digest = sqlc.arg('digest');

-- name: CreatePipelineDeploymentResolution :one
INSERT INTO pipeline_deployment_resolutions (
    project_id, project_environment_id, pipeline_slug, compiled_digest, digest, materialization, trigger_only
)
SELECT p.id, pe.id, cp.pipeline_slug, cp.digest, sqlc.arg('digest'), sqlc.arg('materialization'), sqlc.arg('trigger_only')::boolean
FROM projects p
JOIN organizations o ON o.id = p.organization_id
JOIN project_environments pe ON pe.project_id = p.id AND pe.deleted_at IS NULL
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id AND e.deleted_at IS NULL
JOIN pipeline_compiled_plans cp ON cp.project_id = p.id AND cp.pipeline_slug = sqlc.arg('pipeline_slug')
    AND cp.digest = sqlc.arg('compiled_digest')
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
ON CONFLICT (project_environment_id, pipeline_slug, digest) DO UPDATE
SET trigger_only = false, created_at = statement_timestamp()
WHERE pipeline_deployment_resolutions.trigger_only AND NOT excluded.trigger_only
    AND pipeline_deployment_resolutions.compiled_digest = excluded.compiled_digest
    AND pipeline_deployment_resolutions.materialization = excluded.materialization
RETURNING digest, materialization;

-- name: FindPipelineDeploymentResolution :one
SELECT r.digest, r.materialization
FROM pipeline_deployment_resolutions r
JOIN projects p ON p.id = r.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN project_environments pe ON pe.id = r.project_environment_id AND pe.project_id = p.id AND pe.deleted_at IS NULL
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id AND e.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
    AND r.pipeline_slug = sqlc.arg('pipeline_slug') AND r.digest = sqlc.arg('digest');

-- name: BindPostgresCapturePoll :execrows
-- Run in the transaction that creates the request. A poll cannot bootstrap
-- an empty generation or replace a reader already delivering a batch.
INSERT INTO postgres_capture_polls (request_id, organization_id, generation, binding_id, checkpoint_end)
SELECT r.id, r.organization_id, o.generation, o.binding_id, k.end_lsn
FROM execution_requests r
JOIN postgres_capture_owners o ON o.organization_id = r.organization_id AND o.data_source_id = r.data_source_id
JOIN postgres_capture_checkpoints k ON k.generation = o.generation AND k.organization_id = o.organization_id
    AND k.binding_id = o.binding_id
WHERE r.id = sqlc.arg('request_id')::uuid AND r.organization_id = sqlc.arg('organization_id')
  AND r.kind = 'postgres_capture_poll' AND r.state = 'pending' AND r.cancel_requested_at IS NULL
  AND r.deadline_at > clock_timestamp() AND r.expires_at > clock_timestamp()
  AND o.generation = sqlc.arg('generation') AND o.source_digest = sqlc.arg('source_digest')
  AND o.claim_token IS NULL AND o.pipeline_version_id IS NOT NULL
FOR SHARE OF r, o, k
ON CONFLICT (request_id) DO NOTHING;

-- name: CheckPostgresCapturePoll :one
SELECT check_postgres_capture_poll(
    sqlc.arg('request_id')::uuid, sqlc.arg('expected_claim_token')::uuid,
    sqlc.arg('generation')::uuid, sqlc.narg('reader_token')::uuid,
    sqlc.arg('organization_slug')::text, sqlc.arg('data_source_slug')::text,
    sqlc.arg('expected_config')::jsonb, sqlc.arg('credential_slug')::text,
    sqlc.arg('credential_updated_at')::timestamptz, sqlc.arg('source_digest')::bytea
)::boolean AS allowed;

-- name: CheckPostgresCapturePreview :one
SELECT check_postgres_capture_preview(
    sqlc.arg('request_id')::uuid, sqlc.arg('expected_claim_token')::uuid,
    sqlc.arg('organization_slug')::text, sqlc.arg('data_source_slug')::text,
    sqlc.arg('expected_config')::jsonb, sqlc.arg('credential_slug')::text,
    sqlc.arg('credential_updated_at')::timestamptz
)::boolean AS allowed;

-- name: CheckConnectorDispatch :one
SELECT check_connector_dispatch(
    sqlc.arg('request_id'), sqlc.arg('expected_claim_token')::uuid, sqlc.arg('organization_slug')::text,
    sqlc.arg('data_source_slug')::text, sqlc.arg('data_source_type')::text,
    sqlc.narg('expected_config')::jsonb, sqlc.narg('credential_slug')::text,
    sqlc.narg('credential_updated_at')::timestamptz, sqlc.arg('read_only')::boolean
)::boolean AS allowed;

-- name: FindProofOperationalRun :one
SELECT pr.pipeline_slug, pr.run_slug, pr.source_attempt_number, pr.status,
    pr.timeline, pr.ended_at, pv.spec_hash, pv.git_commit_sha,
    resolution.digest AS resolution_digest, resolution.materialization,
    o.settings
FROM pipeline_runs pr
JOIN project_environments pe ON pe.id = pr.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = p.id AND ps.slug = pr.pipeline_slug AND ps.deleted_at IS NULL
JOIN pipeline_versions pv ON pv.id = pr.pipeline_version_id
    AND pv.project_id = p.id AND pv.pipeline_slug = pr.pipeline_slug
JOIN pipeline_deployment_resolutions resolution
    ON resolution.project_id = p.id AND resolution.project_environment_id = pe.id
    AND resolution.pipeline_slug = pr.pipeline_slug
    AND resolution.digest = pr.deployment_resolution_digest
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND pr.run_slug = sqlc.arg('run_slug');

-- name: FindNotificationConnectionOAuthGrant :one
SELECT c.*, g.id AS grant_id, g.provider, g.encrypted_token_set, g.access_token_expires_at, g.scopes, g.account, g.last_refreshed_at, g.created_at AS grant_created_at, g.updated_at AS grant_updated_at
FROM notification_connections connection JOIN organizations o ON o.id = connection.organization_id JOIN credentials c ON c.organization_id = connection.organization_id AND c.id = connection.credential_id JOIN credential_oauth_grants g ON g.credential_id = c.id
WHERE o.slug = sqlc.arg('org_slug') AND connection.slug = sqlc.arg('notification_connection_slug') AND c.kind = 'oauth2_grant';

-- name: FindNotificationConnectionCredential :one
SELECT c.*, connection.provider FROM notification_connections connection JOIN organizations o ON o.id = connection.organization_id JOIN credentials c ON c.organization_id = connection.organization_id AND c.id = connection.credential_id WHERE o.slug = sqlc.arg('org_slug') AND connection.slug = sqlc.arg('notification_connection_slug');

-- name: CreateNotificationConnectionOAuthInstall :one
INSERT INTO credential_oauth_installs (organization_id, notification_connection_id, slug, provider, state_hash, intent, expected_credential_id, expected_credential_status, actor_type, actor_slug, requested_scopes, expires_at)
SELECT connection.organization_id, connection.id, sqlc.arg('install_slug'), sqlc.arg('provider'), sqlc.arg('state_hash'), sqlc.arg('intent'), c.id, c.status, sqlc.arg('actor_type'), sqlc.narg('actor_slug'), sqlc.arg('requested_scopes')::text[], sqlc.arg('expires_at')
FROM notification_connections connection JOIN organizations o ON o.id=connection.organization_id JOIN credentials c ON c.organization_id=connection.organization_id AND c.id=connection.credential_id
WHERE o.slug=sqlc.arg('org_slug') AND connection.slug=sqlc.arg('notification_connection_slug') AND connection.provider=sqlc.arg('provider')
RETURNING *;

-- name: LockNotificationConnectionOAuthGrantIntent :one
SELECT c.slug AS credential_slug, c.kind, c.status, EXISTS (SELECT 1 FROM credential_oauth_grants g WHERE g.credential_id = c.id) AS has_grant
FROM notification_connections connection JOIN organizations o ON o.id = connection.organization_id JOIN credentials c ON c.organization_id = connection.organization_id AND c.id = connection.credential_id
WHERE o.slug = sqlc.arg('org_slug') AND connection.slug = sqlc.arg('notification_connection_slug') FOR UPDATE OF connection, c;

-- name: CreateNotificationConnectionOAuthGrant :one
WITH target AS (
 SELECT connection.id, connection.organization_id, connection.credential_id AS old_credential_id, c.kind AS old_kind, c.status AS old_status FROM notification_connections connection JOIN organizations o ON o.id=connection.organization_id JOIN credentials c ON c.organization_id=connection.organization_id AND c.id=connection.credential_id WHERE o.slug=sqlc.arg('org_slug') AND connection.slug=sqlc.arg('notification_connection_slug') FOR UPDATE OF connection,c
), inserted AS (
 INSERT INTO credentials (organization_id,slug,kind,status) SELECT organization_id,sqlc.arg('credential_slug'),'oauth2_grant',sqlc.arg('status') FROM target WHERE sqlc.arg('intent')='rotate_grant' RETURNING *
), selected AS (
 SELECT old_credential_id AS id FROM target WHERE sqlc.arg('intent')='create_grant' AND old_kind='oauth2_grant' AND old_status='pending' UNION ALL SELECT id FROM inserted
), attached AS (
 UPDATE notification_connections connection SET credential_id=selected.id,updated_at=NOW() FROM target,selected WHERE connection.id=target.id RETURNING target.old_credential_id,selected.id AS credential_id,connection.organization_id,connection.id AS connection_id
), activated_pending AS (UPDATE credentials c SET status='active',failure_code=NULL,failure_message=NULL,updated_at=NOW() FROM target WHERE c.id=target.old_credential_id AND sqlc.arg('intent')='create_grant' RETURNING c.*), active AS (SELECT * FROM inserted UNION ALL SELECT * FROM activated_pending), retired AS (UPDATE credentials c SET status='rotated',encrypted_payload=NULL,rotated_at=NOW(),updated_at=NOW() FROM attached WHERE c.id=attached.old_credential_id AND c.id<>attached.credential_id RETURNING c.id), tombstone AS (UPDATE credential_oauth_grants g SET encrypted_token_set=decode('', 'hex'),updated_at=NOW() FROM retired WHERE g.credential_id=retired.id), oauth_grant AS (
 INSERT INTO credential_oauth_grants (credential_id,provider,encrypted_token_set,access_token_expires_at,scopes,account,last_refreshed_at) SELECT attached.credential_id,sqlc.arg('provider'),sqlc.arg('encrypted_token_set'),sqlc.arg('access_token_expires_at'),sqlc.arg('scopes')::text[],sqlc.arg('account')::jsonb,sqlc.narg('last_refreshed_at') FROM attached ON CONFLICT (credential_id) DO UPDATE SET provider=EXCLUDED.provider,encrypted_token_set=EXCLUDED.encrypted_token_set,access_token_expires_at=EXCLUDED.access_token_expires_at,scopes=EXCLUDED.scopes,account=EXCLUDED.account,last_refreshed_at=EXCLUDED.last_refreshed_at,updated_at=NOW() RETURNING *
) SELECT active.*,oauth_grant.id AS grant_id,oauth_grant.provider,oauth_grant.encrypted_token_set,oauth_grant.access_token_expires_at,oauth_grant.scopes,oauth_grant.account,oauth_grant.last_refreshed_at,oauth_grant.created_at AS grant_created_at,oauth_grant.updated_at AS grant_updated_at FROM active JOIN oauth_grant ON oauth_grant.credential_id=active.id;

-- name: CreateNotificationConnection :one
WITH credential AS (
    INSERT INTO credentials (organization_id, slug, kind, status)
    SELECT id, sqlc.arg('credential_slug'), 'oauth2_grant', 'pending'
    FROM organizations WHERE slug = sqlc.arg('org_slug')
    RETURNING *
), connection AS (
    INSERT INTO notification_connections (organization_id, credential_id, slug, name, provider)
    SELECT organization_id, id, sqlc.arg('notification_connection_slug'), sqlc.arg('name'), sqlc.arg('provider') FROM credential
    RETURNING organization_id, credential_id
)
SELECT credential.* FROM credential JOIN connection ON connection.credential_id = credential.id;


-- name: ListNotificationConnections :many
SELECT connection.slug, connection.name, connection.provider, c.status, c.updated_at,
       COALESCE(g.account, '{}'::jsonb)::jsonb AS account
FROM notification_connections connection
JOIN organizations o ON o.id=connection.organization_id
JOIN credentials c ON c.organization_id=connection.organization_id AND c.id=connection.credential_id
LEFT JOIN credential_oauth_grants g ON g.credential_id=c.id
WHERE o.slug=sqlc.arg('org_slug')
ORDER BY connection.created_at, connection.slug;

-- name: ClaimConnectionDelivery :one
WITH claimed AS (
    INSERT INTO alert_delivery_attempts (
        organization_id, slug, notification_record_id, alert_policy_id, destination_id,
        destination_type, status, provider_attempt, job_kind, job_queue, job_state,
        queued_at, delivery_lease_until
    )
    SELECT o.id, sqlc.arg('attempt_slug'), nr.id, ap.id, ad.id,
        ad.type, 'queued', 1,
        CASE WHEN sqlc.arg('retry_only_after_refusal')::boolean THEN 'notification_delivery_delegated' ELSE 'notification_delivery' END,
        CASE WHEN sqlc.arg('retry_only_after_refusal')::boolean THEN 'notification_delivery_delegated' ELSE 'notification_delivery' END,
        'running', sqlc.arg('now')::timestamptz, sqlc.arg('lease_until')::timestamptz
    FROM organizations o
    JOIN notification_records nr ON nr.organization_id=o.id AND nr.slug=sqlc.arg('record_slug')
    JOIN alert_destinations ad ON ad.organization_id=o.id AND ad.slug=sqlc.arg('destination_slug')
    JOIN alert_policies ap ON ap.organization_id=o.id AND ap.slug=sqlc.arg('alert_policy_slug')
    JOIN alert_policy_destinations binding ON binding.organization_id=o.id AND binding.destination_id=ad.id AND binding.alert_policy_id=ap.id
    WHERE o.slug=sqlc.arg('org_slug') AND ad.type='slack' AND ad.enabled AND ap.enabled
    ON CONFLICT (organization_id, notification_record_id, destination_id) WHERE destination_type='slack'
    DO UPDATE SET
        status='queued', provider_attempt=alert_delivery_attempts.provider_attempt+1,
        delivery_lease_until=EXCLUDED.delivery_lease_until, job_state='running', updated_at=NOW()
    WHERE alert_delivery_attempts.status<>'sent' AND alert_delivery_attempts.job_state<>'cancelled'
        AND (NOT sqlc.arg('retry_only_after_refusal')::boolean OR
            (alert_delivery_attempts.status='failed' AND alert_delivery_attempts.job_state='retryable'))
        AND (alert_delivery_attempts.delivery_lease_until IS NULL OR alert_delivery_attempts.delivery_lease_until <= sqlc.arg('now')::timestamptz)
        AND (alert_delivery_attempts.retry_after_at IS NULL OR alert_delivery_attempts.retry_after_at <= sqlc.arg('now')::timestamptz)
    RETURNING slug, provider_attempt, status, job_state, delivery_lease_until, retry_after_at
)
SELECT claimed.slug, claimed.provider_attempt, claimed.status, claimed.job_state, claimed.delivery_lease_until, claimed.retry_after_at, true AS acquired
FROM claimed
UNION ALL
SELECT attempt.slug, attempt.provider_attempt, attempt.status, attempt.job_state, attempt.delivery_lease_until, attempt.retry_after_at, false AS acquired
FROM alert_delivery_attempts attempt
JOIN organizations o ON o.id=attempt.organization_id
JOIN notification_records nr ON nr.organization_id=o.id AND nr.id=attempt.notification_record_id
JOIN alert_destinations ad ON ad.organization_id=o.id AND ad.id=attempt.destination_id
WHERE o.slug=sqlc.arg('org_slug') AND nr.slug=sqlc.arg('record_slug') AND ad.slug=sqlc.arg('destination_slug')
    AND attempt.destination_type='slack' AND NOT EXISTS (SELECT 1 FROM claimed)
LIMIT 1;

-- name: ClaimValidationEmailDelivery :one
WITH eligible AS MATERIALIZED (
    SELECT attempt.id, attempt.slug, attempt.provider_attempt, attempt.status, attempt.job_state,
        attempt.delivery_lease_until, attempt.retry_after_at
    FROM alert_delivery_attempts attempt
    JOIN organizations o ON o.id=attempt.organization_id
    JOIN notification_records record ON (record.organization_id, record.id)=(o.id,attempt.notification_record_id)
    JOIN alert_policies policy ON (policy.organization_id,policy.id)=(o.id,attempt.alert_policy_id)
    JOIN alert_destinations destination ON (destination.organization_id,destination.id)=(o.id,attempt.destination_id)
    JOIN alert_policy_destinations binding ON (binding.organization_id,binding.alert_policy_id,binding.destination_id)=(o.id,policy.id,destination.id)
    WHERE o.slug=sqlc.arg('org_slug') AND attempt.slug=sqlc.arg('attempt_slug')
        AND record.slug=sqlc.arg('record_slug') AND policy.slug=sqlc.arg('policy_slug') AND destination.slug=sqlc.arg('destination_slug')
        AND attempt.destination_type='email' AND destination.type='email' AND destination.enabled AND policy.enabled
        AND attempt.job_kind='validation_email_delegated' AND attempt.job_queue='validation_email_delegated'
    FOR UPDATE OF attempt
), claimed AS (
    UPDATE alert_delivery_attempts attempt SET
        status='queued', job_state='running', delivery_lease_until=sqlc.arg('lease_until')::timestamptz,
        provider_attempt=CASE WHEN eligible.status='failed' THEN eligible.provider_attempt+1 ELSE eligible.provider_attempt END,
        updated_at=sqlc.arg('now')::timestamptz
    FROM eligible WHERE attempt.id=eligible.id
        AND ((eligible.status='queued' AND eligible.job_state='queued')
             OR (eligible.status='failed' AND eligible.job_state='retryable' AND eligible.retry_after_at<=sqlc.arg('now')::timestamptz))
    RETURNING attempt.slug, attempt.provider_attempt, attempt.status, attempt.job_state, attempt.delivery_lease_until, attempt.retry_after_at
)
SELECT claimed.*, true AS acquired FROM claimed
UNION ALL
SELECT eligible.slug, eligible.provider_attempt, eligible.status, eligible.job_state, eligible.delivery_lease_until, eligible.retry_after_at,
    false AS acquired FROM eligible WHERE NOT EXISTS (SELECT 1 FROM claimed)
LIMIT 1;

-- name: ReconcileRefusedValidationEmail :one
WITH eligible AS MATERIALIZED (
    SELECT attempt.id, attempt.status, attempt.job_state, attempt.delivery_lease_until
    FROM alert_delivery_attempts attempt
    JOIN organizations o ON o.id=attempt.organization_id
    JOIN river_job job ON job.args->>'organization_slug'=o.slug AND job.args->>'alert_delivery_attempt_slug'=attempt.slug
    WHERE job.id=sqlc.arg('job_id')::bigint AND job.kind='validation_email_delegated' AND job.queue='validation_email_delegated'
        AND attempt.job_kind=job.kind AND attempt.job_queue=job.queue AND attempt.destination_type='email'
    FOR UPDATE OF attempt
), reconciled AS (
    UPDATE alert_delivery_attempts attempt
    SET status='failed', job_state='cancelled', retry_after_at=NULL, delivery_lease_until=NULL,
        error_category=CASE WHEN eligible.job_state='running' THEN 'result_unverified' ELSE 'authorization_lost' END,
        error_message=CASE WHEN eligible.job_state='running' THEN 'Email delivery may have occurred before its result could be verified'
            ELSE 'Delegated email delivery was refused before dispatch' END,
        failed_at=sqlc.arg('now')::timestamptz, updated_at=sqlc.arg('now')::timestamptz
    FROM eligible WHERE attempt.id=eligible.id
        AND ((eligible.status='queued' AND eligible.job_state='queued') OR (eligible.status='failed' AND eligible.job_state='retryable')
            OR (eligible.status='queued' AND eligible.job_state='running'
                AND (eligible.delivery_lease_until IS NULL OR eligible.delivery_lease_until<=sqlc.arg('now')::timestamptz)))
    RETURNING attempt.id
)
SELECT (SELECT delivery_lease_until FROM eligible
        WHERE status='queued' AND job_state='running' AND delivery_lease_until>sqlc.arg('now')::timestamptz
            AND NOT EXISTS (SELECT 1 FROM reconciled))::timestamptz AS active_lease_until;

-- name: FinishConnectionDelivery :execrows
UPDATE alert_delivery_attempts attempt
SET status=sqlc.arg('status')::text, job_state=sqlc.arg('job_state')::text,
    delivery_lease_until=NULL, retry_after_at=sqlc.narg('retry_after_at')::timestamptz,
    error_category=sqlc.narg('error_category')::text, error_message=sqlc.narg('error_message')::text,
    provider_response_metadata=sqlc.arg('provider_response_metadata')::jsonb,
    sent_at=CASE WHEN sqlc.arg('status')::text='sent' THEN sqlc.arg('now')::timestamptz ELSE NULL END,
    failed_at=CASE WHEN sqlc.arg('status')::text='failed' THEN sqlc.arg('now')::timestamptz ELSE NULL END,
    updated_at=NOW()
FROM organizations o
WHERE o.id=attempt.organization_id AND o.slug=sqlc.arg('org_slug')
    AND attempt.slug=sqlc.arg('attempt_slug') AND attempt.destination_type=COALESCE(sqlc.narg('destination_type')::text,'slack')
    AND attempt.status='queued' AND attempt.provider_attempt=sqlc.arg('provider_attempt')::integer;

-- name: ListDelayedScheduleFiresForSystem :many
SELECT o.slug AS org_slug, p.slug AS project_slug, e.slug AS environment_slug,
       pt.slug AS trigger_slug, psf.trigger_revision, psf.pipeline_slug,
       psf.scheduled_fire_at, psf.actual_fire_at
FROM pipeline_schedule_fires psf
JOIN pipeline_triggers pt ON pt.id = psf.pipeline_trigger_id
    AND pt.project_environment_id = psf.project_environment_id
JOIN project_environments pe ON pe.id = psf.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.id = pt.pipeline_id AND ps.project_id = p.id
WHERE psf.status IN ('claimed', 'running')
  AND psf.scheduled_fire_at < sqlc.arg('before_at')::timestamptz
  AND pe.deleted_at IS NULL AND e.deleted_at IS NULL AND ps.deleted_at IS NULL
ORDER BY psf.scheduled_fire_at, psf.id;

-- name: RecordRunRecencySuccess :exec
INSERT INTO pipeline_run_recency_successes AS evidence (
    project_environment_id, pipeline_slug, deployment_id, deployment_revision,
    pipeline_version_id, deployment_resolution_digest, run_slug, succeeded_at
)
SELECT r.project_environment_id, r.pipeline_slug, r.deployment_id, r.deployment_revision,
    r.pipeline_version_id, r.deployment_resolution_digest, r.run_slug, r.ended_at
FROM pipeline_runs r
JOIN project_environments pe ON pe.id = r.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND r.run_slug = sqlc.arg('run_slug')
    AND r.status = 'succeeded' AND r.ended_at IS NOT NULL
    AND r.deployment_id IS NOT NULL AND r.deployment_revision IS NOT NULL
ON CONFLICT (project_environment_id, pipeline_slug, deployment_id, deployment_revision)
DO UPDATE SET run_slug = EXCLUDED.run_slug, succeeded_at = EXCLUDED.succeeded_at
WHERE (EXCLUDED.succeeded_at, EXCLUDED.run_slug) > (evidence.succeeded_at, evidence.run_slug);

-- name: CreateRunRecencyExpectation :one
INSERT INTO pipeline_run_recency_expectations (
    project_environment_id, pipeline_slug, revision, maximum_age_seconds, enabled, enabled_at
)
SELECT pe.id, d.pipeline_slug, sqlc.arg('revision'), sqlc.arg('maximum_age_seconds'),
    sqlc.arg('enabled'), sqlc.arg('enabled_at')
FROM pipeline_deployments d
JOIN project_environments pe ON pe.id = d.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND d.pipeline_slug = sqlc.arg('pipeline_slug')
    AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
RETURNING *;

-- name: LockRunRecencyScope :exec
SELECT pg_advisory_xact_lock(hashtextextended(
    sqlc.arg('org_slug')::text || '/' || sqlc.arg('project_slug')::text || '/' ||
    sqlc.arg('environment_slug')::text || '/' || sqlc.arg('pipeline_slug')::text, 0));

-- name: FindLatestRunRecencyExpectation :one
SELECT expectation.*
FROM pipeline_run_recency_expectations expectation
JOIN project_environments pe ON pe.id = expectation.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND expectation.pipeline_slug = sqlc.arg('pipeline_slug')
ORDER BY expectation.revision DESC LIMIT 1;

-- name: ListRunRecencyExpectationsForSystem :many
-- Worker-only cross-organization enumeration. Every mutation below retains the
-- environment identity selected here; this is not exposed to tenant callers.
SELECT expectation.*, o.slug AS org_slug, p.slug AS project_slug, e.slug AS environment_slug,
    COALESCE(d.id, 0)::bigint AS deployment_id, COALESCE(d.revision, 0)::bigint AS deployment_revision, COALESCE(d.current_version_id, 0)::bigint AS current_version_id,
    d.current_resolution_digest, d.deployed_at,
    evidence.run_slug AS success_run_slug, evidence.succeeded_at,
    (pe.deleted_at IS NOT NULL OR e.deleted_at IS NOT NULL) AS scope_disabled
FROM pipeline_run_recency_expectations expectation
JOIN project_environments pe ON pe.id = expectation.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
LEFT JOIN pipeline_deployments d ON d.project_environment_id = pe.id AND d.pipeline_slug = expectation.pipeline_slug
LEFT JOIN pipeline_run_recency_successes evidence
    ON evidence.project_environment_id = pe.id AND evidence.pipeline_slug = expectation.pipeline_slug
    AND evidence.deployment_id = d.id AND evidence.deployment_revision = d.revision
    AND evidence.pipeline_version_id = d.current_version_id
    AND evidence.deployment_resolution_digest IS NOT DISTINCT FROM d.current_resolution_digest
WHERE NOT EXISTS (SELECT 1 FROM pipeline_run_recency_expectations newer
    WHERE newer.project_environment_id = expectation.project_environment_id
        AND newer.pipeline_slug = expectation.pipeline_slug AND newer.revision > expectation.revision)
ORDER BY expectation.id;

-- name: FindCurrentRunRecencyExpectationForSystem :one
SELECT expectation.*, o.slug AS org_slug, p.slug AS project_slug, e.slug AS environment_slug,
    COALESCE(d.id, 0)::bigint AS deployment_id, COALESCE(d.revision, 0)::bigint AS deployment_revision, COALESCE(d.current_version_id, 0)::bigint AS current_version_id,
    d.current_resolution_digest, d.deployed_at,
    evidence.run_slug AS success_run_slug, evidence.succeeded_at,
    (pe.deleted_at IS NOT NULL OR e.deleted_at IS NOT NULL) AS scope_disabled
FROM pipeline_run_recency_expectations expectation
JOIN project_environments pe ON pe.id = expectation.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
LEFT JOIN pipeline_deployments d ON d.project_environment_id = pe.id AND d.pipeline_slug = expectation.pipeline_slug
LEFT JOIN pipeline_run_recency_successes evidence
    ON evidence.project_environment_id = pe.id AND evidence.pipeline_slug = expectation.pipeline_slug
    AND evidence.deployment_id = d.id AND evidence.deployment_revision = d.revision
    AND evidence.pipeline_version_id = d.current_version_id
    AND evidence.deployment_resolution_digest IS NOT DISTINCT FROM d.current_resolution_digest
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND expectation.pipeline_slug = sqlc.arg('pipeline_slug')
    AND NOT EXISTS (SELECT 1 FROM pipeline_run_recency_expectations newer
    WHERE newer.project_environment_id = expectation.project_environment_id
        AND newer.pipeline_slug = expectation.pipeline_slug AND newer.revision > expectation.revision)
ORDER BY expectation.id
LIMIT 1 FOR UPDATE OF expectation;

-- name: ListActiveRunRecencyEpisodes :many
SELECT episode.* FROM pipeline_run_recency_episodes episode
JOIN pipeline_run_recency_expectations expectation ON expectation.id = episode.expectation_id
WHERE expectation.project_environment_id = sqlc.arg('project_environment_id')
    AND expectation.pipeline_slug = sqlc.arg('pipeline_slug') AND episode.resolved_at IS NULL
ORDER BY episode.id FOR UPDATE OF episode;

-- name: CreateRunRecencyEpisode :one
INSERT INTO pipeline_run_recency_episodes (
    slug, expectation_id, deployment_id, deployment_revision, pipeline_version_id,
    deployment_resolution_digest, deployed_at, deadline_at, breached_at, last_success_run_slug, last_success_at
) VALUES (
    sqlc.arg('slug'), sqlc.arg('expectation_id'), sqlc.arg('deployment_id'), sqlc.arg('deployment_revision'),
    sqlc.arg('pipeline_version_id'), sqlc.narg('deployment_resolution_digest'), sqlc.arg('deployed_at'),
    sqlc.arg('deadline_at'), sqlc.arg('breached_at'), sqlc.narg('last_success_run_slug'), sqlc.narg('last_success_at')
) RETURNING *;

-- name: ResolveRunRecencyEpisode :exec
UPDATE pipeline_run_recency_episodes episode SET resolved_at = sqlc.arg('resolved_at'),
    resolution_reason = sqlc.arg('resolution_reason'), recovery_run_slug = sqlc.narg('recovery_run_slug'),
    recovery_succeeded_at = sqlc.narg('recovery_succeeded_at')
FROM pipeline_run_recency_expectations expectation
WHERE episode.expectation_id = expectation.id
    AND expectation.project_environment_id = sqlc.arg('project_environment_id')
    AND expectation.pipeline_slug = sqlc.arg('pipeline_slug')
    AND episode.slug = sqlc.arg('slug') AND episode.resolved_at IS NULL;

-- name: CreateProjectRepositorySetup :execrows
INSERT INTO project_repository_setups (organization_id, project_id, slug, request)
SELECT p.organization_id, p.id, sqlc.arg('setup_slug'), sqlc.arg('request')
FROM projects p
JOIN organizations o ON o.id = p.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
ON CONFLICT (project_id) WHERE abandoned_at IS NULL DO NOTHING;

-- name: GetProjectRepositorySetup :one
SELECT s.slug, s.request, s.result, s.status, s.failure_code, s.abandoned_at
FROM project_repository_setups s
JOIN projects p ON p.id = s.project_id AND p.organization_id = s.organization_id
JOIN organizations o ON o.id = s.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND s.abandoned_at IS NULL;

-- name: ClaimProjectRepositorySetup :one
UPDATE project_repository_setups s
SET lease_owner = sqlc.arg('lease_owner'), lease_until = clock_timestamp() + INTERVAL '3 minutes'
FROM projects p, organizations o
WHERE p.id = s.project_id AND p.organization_id = s.organization_id
    AND o.id = s.organization_id AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND s.slug = sqlc.arg('setup_slug') AND s.abandoned_at IS NULL
    AND (s.lease_until IS NULL OR s.lease_until <= clock_timestamp())
RETURNING s.slug, s.request, s.result, s.status, s.failure_code, s.abandoned_at;

-- name: UpdateProjectRepositorySetup :execrows
UPDATE project_repository_setups s
SET result = sqlc.narg('result'), status = sqlc.arg('status'),
    failure_code = sqlc.arg('failure_code'), updated_at = clock_timestamp()
FROM projects p, organizations o
WHERE p.id = s.project_id AND p.organization_id = s.organization_id
    AND o.id = s.organization_id AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug') AND s.lease_owner = sqlc.arg('lease_owner') AND s.abandoned_at IS NULL;

-- name: ReleaseProjectRepositorySetup :execrows
UPDATE project_repository_setups s
SET lease_owner = NULL, lease_until = NULL
FROM projects p, organizations o
WHERE p.id = s.project_id AND p.organization_id = s.organization_id
    AND o.id = s.organization_id AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug') AND s.lease_owner = sqlc.arg('lease_owner') AND s.abandoned_at IS NULL;

-- name: FindProjectForRepositorySetup :one
SELECT p.slug
FROM project_repository_setups s
JOIN projects p ON p.organization_id=s.organization_id AND p.id=s.project_id
JOIN organizations o ON o.id=s.organization_id
WHERE o.slug=sqlc.arg('org_slug') AND s.slug=sqlc.arg('setup_slug') AND s.abandoned_at IS NULL;

-- name: GetProjectRepositorySetupAttempt :one
SELECT s.slug, s.request, s.result, s.status, s.failure_code, s.abandoned_at
FROM project_repository_setups s
JOIN projects p ON p.id=s.project_id AND p.organization_id=s.organization_id
JOIN organizations o ON o.id=s.organization_id
WHERE o.slug=sqlc.arg('org_slug') AND p.slug=sqlc.arg('project_slug') AND s.slug=sqlc.arg('setup_slug');

-- name: AbandonProjectRepositorySetup :one
UPDATE project_repository_setups s
SET abandoned_at=clock_timestamp(), updated_at=clock_timestamp(), lease_owner=NULL, lease_until=NULL
FROM projects p, organizations o
WHERE p.id=s.project_id AND p.organization_id=s.organization_id
    AND o.id=s.organization_id AND o.slug=sqlc.arg('org_slug')
    AND p.slug=sqlc.arg('project_slug') AND s.slug=sqlc.arg('setup_slug')
    AND s.lease_owner=sqlc.arg('lease_owner') AND s.abandoned_at IS NULL
    AND s.status <> 'attached' AND p.pipeline_backend_data_source_id IS NULL
RETURNING s.slug, s.request, s.result, s.status, s.failure_code, s.abandoned_at;

-- name: CreatePipelineCreationProposal :execrows
INSERT INTO pipeline_creation_proposals (organization_id, project_id, member_id, slug, pipeline_slug, request, publish_attempt_id)
SELECT o.id, p.id, m.id, sqlc.arg('creation_slug'), sqlc.arg('pipeline_slug'), sqlc.arg('request'), sqlc.arg('publish_attempt_id')
FROM organizations o
JOIN projects p ON p.organization_id=o.id AND p.slug=sqlc.arg('project_slug')
JOIN organization_members m ON m.organization_id=o.id
JOIN users u ON u.id=m.user_id AND u.slug=sqlc.arg('member_slug') AND u.deleted_at IS NULL
WHERE o.slug=sqlc.arg('org_slug')
ON CONFLICT (project_id, pipeline_slug) DO NOTHING;

-- name: GetPipelineCreationProposal :one
SELECT c.*, u.slug AS member_slug
FROM pipeline_creation_proposals c
JOIN projects p ON p.id=c.project_id AND p.organization_id=c.organization_id
JOIN organizations o ON o.id=c.organization_id
JOIN organization_members m ON m.id=c.member_id AND m.organization_id=c.organization_id
JOIN users u ON u.id=m.user_id AND u.deleted_at IS NULL
WHERE o.slug=sqlc.arg('org_slug') AND p.slug=sqlc.arg('project_slug') AND c.slug=sqlc.arg('creation_slug')
  AND (sqlc.arg('owner_slug')::text = '' OR u.slug = sqlc.arg('owner_slug'));

-- name: FindPipelineCreationProposal :one
SELECT c.*, u.slug AS member_slug
FROM pipeline_creation_proposals c
JOIN projects p ON p.id=c.project_id AND p.organization_id=c.organization_id
JOIN organizations o ON o.id=c.organization_id
JOIN organization_members m ON m.id=c.member_id AND m.organization_id=c.organization_id
JOIN users u ON u.id=m.user_id AND u.deleted_at IS NULL
WHERE o.slug=sqlc.arg('org_slug') AND p.slug=sqlc.arg('project_slug') AND c.pipeline_slug=sqlc.arg('pipeline_slug')
FOR UPDATE OF c;

-- name: ListPipelineCreationProposals :many
SELECT c.*, u.slug AS member_slug
FROM pipeline_creation_proposals c
JOIN projects p ON p.id=c.project_id AND p.organization_id=c.organization_id
JOIN organizations o ON o.id=c.organization_id
JOIN organization_members m ON m.id=c.member_id AND m.organization_id=c.organization_id
JOIN users u ON u.id=m.user_id AND u.deleted_at IS NULL
WHERE o.slug=sqlc.arg('org_slug') AND p.slug=sqlc.arg('project_slug')
  AND (sqlc.arg('owner_slug')::text = '' OR u.slug = sqlc.arg('owner_slug'))
  AND (
    sqlc.arg('cursor_slug')::text = ''
    OR (NOT sqlc.arg('backward')::boolean AND c.slug > sqlc.arg('cursor_slug'))
    OR (sqlc.arg('backward')::boolean AND c.slug < sqlc.arg('cursor_slug'))
  )
ORDER BY
    CASE WHEN NOT sqlc.arg('backward')::boolean THEN c.slug END ASC,
    CASE WHEN sqlc.arg('backward')::boolean THEN c.slug END DESC
LIMIT sqlc.arg('page_limit');

-- name: UpdatePipelineCreationProposalResult :execrows
UPDATE pipeline_creation_proposals c
SET status=sqlc.arg('status'), result=sqlc.narg('result'), failure_code=sqlc.arg('failure_code'), updated_at=clock_timestamp()
FROM organizations o, projects p
WHERE o.id=c.organization_id AND p.id=c.project_id AND p.organization_id=o.id
    AND o.slug=sqlc.arg('org_slug') AND p.slug=sqlc.arg('project_slug') AND c.slug=sqlc.arg('creation_slug')
    AND c.publish_attempt_id=sqlc.arg('publish_attempt_id')
    AND c.status NOT IN ('proposal_open', 'branch_pushed');

-- name: RequeuePipelineCreationProposal :execrows
UPDATE pipeline_creation_proposals c
SET status='publish_queued', result=NULL, failure_code='', request=sqlc.arg('request'),
    publish_attempt_id=sqlc.arg('publish_attempt_id'), updated_at=clock_timestamp()
FROM organizations o, projects p
WHERE o.id=c.organization_id AND p.id=c.project_id AND p.organization_id=o.id
    AND o.slug=sqlc.arg('org_slug') AND p.slug=sqlc.arg('project_slug') AND c.slug=sqlc.arg('creation_slug')
    AND c.publish_attempt_id=sqlc.arg('previous_attempt_id')::text AND c.status='publish_failed';

-- Serialize topology without upgrading concurrent run inserts' foreign-key locks.
-- name: LockPipelineTriggerTopology :one
SELECT e.protected FROM project_environments pe
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
FOR NO KEY UPDATE OF pe, e;

-- name: ListPipelineCompletionEdges :many
SELECT pt.slug, pt.pipeline_slug, pt.enabled, pt.completion_config
FROM pipeline_triggers pt
JOIN project_environments pe ON pe.id = pt.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND e.deleted_at IS NULL AND pe.deleted_at IS NULL
    AND pt.trigger_type = 'completion';

-- name: GetArtifactHandoffActivation :one
SELECT enabled FROM braidplane_admin.pipeline_artifact_activation WHERE singleton;

-- name: SetArtifactHandoffActivation :one
UPDATE braidplane_admin.pipeline_artifact_activation SET enabled = sqlc.arg('enabled')
WHERE singleton RETURNING enabled;

-- name: LockFTPArtifactQualificationBinding :one
WITH locked_ref AS MATERIALIZED (
    SELECT ref.id, ref.pipeline_spec_id
    FROM data_source_refs ref
    JOIN pipeline_specs ps ON ps.id = ref.pipeline_spec_id AND ps.deleted_at IS NULL
    JOIN projects p ON p.id = ps.project_id
    JOIN organizations o ON o.id = p.organization_id
    WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
        AND ps.slug = sqlc.arg('pipeline_slug') AND ref.slug = sqlc.arg('data_source_ref_slug')
    FOR SHARE OF ref
)
SELECT pe.id AS environment_id, ds.id AS source_id, b.updated_at AS binding_updated_at,
    ds.slug AS source_slug, ds.config, c.slug AS credential_slug, c.updated_at AS credential_updated_at
FROM locked_ref ref
JOIN data_source_bindings b ON b.data_source_ref_id = ref.id AND b.pipeline_spec_id = ref.pipeline_spec_id
JOIN project_environments pe ON pe.id = b.project_environment_id AND pe.project_id = b.project_id
    AND pe.organization_id = b.organization_id AND pe.deleted_at IS NULL
JOIN organizations o ON o.id = pe.organization_id
JOIN projects p ON p.id = pe.project_id AND p.organization_id = o.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id AND e.deleted_at IS NULL AND NOT e.protected
JOIN pipeline_specs ps ON ps.id = b.pipeline_spec_id AND ps.project_id = p.id AND ps.deleted_at IS NULL
JOIN data_sources ds ON ds.id = b.data_source_id AND ds.organization_id = o.id AND ds.type = 'ftp'
    AND ds.deleted_at IS NULL AND ds.is_active AND NOT ds.read_only
JOIN credentials c ON c.id = ds.credential_id AND c.organization_id = o.id
    AND c.kind = 'static_secret' AND c.status = 'active'
WHERE e.slug = sqlc.arg('environment_slug')
FOR SHARE OF b, pe, p, e, ps, ds, c;

-- name: SetFTPArtifactQualification :exec
INSERT INTO braidplane_admin.ftp_artifact_qualifications (project_environment_id, data_source_id,
    binding_revision, config_digest, credential_reference, directory)
VALUES (sqlc.arg('environment_id'), sqlc.arg('source_id'), sqlc.arg('binding_revision'),
    sqlc.arg('config_digest'), sqlc.arg('credential_reference'), sqlc.arg('directory'))
ON CONFLICT (project_environment_id, data_source_id, binding_revision) DO UPDATE
SET config_digest = EXCLUDED.config_digest, credential_reference = EXCLUDED.credential_reference,
    directory = EXCLUDED.directory;

-- name: PipelineArtifactHandoffsActive :one
SELECT public.pipeline_artifact_handoffs_active() AS active;

-- name: LoadPipelineCompletionSnapshot :one
SELECT snapshot.*,
    receipt.confirmed_at + INTERVAL '24 hours' AS artifact_expires_at,
    CASE
        WHEN pe.id IS NULL OR pe.deleted_at IS NOT NULL OR e.deleted_at IS NOT NULL THEN 'environment_missing'
        WHEN e.protected THEN 'protected_environment'
        WHEN (snapshot.state = 'pending' OR snapshot.artifact_delivery_id IS NOT NULL) AND pt.id IS NULL THEN 'trigger_deleted'
        WHEN (snapshot.state = 'pending' OR snapshot.artifact_delivery_id IS NOT NULL) AND NOT pt.enabled THEN 'trigger_disabled'
        WHEN snapshot.artifact_delivery_id IS NOT NULL AND pt.completion_config->>'execution_grant_enabled' <> 'true' THEN 'grant_revoked'
        WHEN (snapshot.state = 'pending' OR snapshot.artifact_delivery_id IS NOT NULL) AND pt.revision <> snapshot.trigger_revision THEN 'trigger_changed'
        WHEN (snapshot.state = 'pending' OR snapshot.artifact_delivery_id IS NOT NULL) AND (grant_record.trigger_id IS NULL OR grant_record.revoked_at IS NOT NULL) THEN 'grant_revoked'
        WHEN ps.id IS NULL OR ps.deleted_at IS NOT NULL THEN 'pipeline_missing'
        WHEN pv.id IS NULL THEN 'selected_version_missing'
        WHEN deployment.id IS NULL THEN 'selected_deployment_missing'
        WHEN cardinality(snapshot.ancestor_pipeline_slugs) <> snapshot.causal_depth THEN 'ancestor_context_missing'
        WHEN snapshot.downstream_pipeline_slug = ANY(snapshot.ancestor_pipeline_slugs) THEN 'ancestor_pipeline_repeated'
        WHEN resolution.digest IS NULL OR resolution.materialization <> snapshot.selected_materialization THEN 'execution_context_missing'
        WHEN snapshot.artifact_delivery_id IS NOT NULL AND NOT pipeline_artifact_handoffs_active() THEN 'artifact_disabled'
        WHEN snapshot.artifact_delivery_id IS NOT NULL AND receipt.id IS NULL THEN 'artifact_binding_refused'
        WHEN receipt.confirmed_at + INTERVAL '24 hours' <= clock_timestamp() THEN 'artifact_expired'
        ELSE ''
    END::text AS resource_refusal,
    jsonb_build_object(
        'Enabled', snapshot.trigger_configuration->'retry_enabled',
        'MaxAttempts', snapshot.trigger_configuration->'retry_max_attempts',
        'BackoffStrategy', snapshot.trigger_configuration->'retry_backoff_strategy',
        'InitialDelaySeconds', snapshot.trigger_configuration->'retry_initial_delay_seconds',
        'MaxDelaySeconds', snapshot.trigger_configuration->'retry_max_delay_seconds',
        'Jitter', snapshot.trigger_configuration->'retry_jitter',
        'RetryableFailureKinds', snapshot.trigger_configuration->'retryable_failure_kinds',
        'MaxElapsedSeconds', snapshot.trigger_configuration->'retry_max_elapsed_seconds') AS retry_policy,
    pipeline_completion_scoped_authority(snapshot.organization_id, snapshot.project_environment_id,
        snapshot.trigger_configuration, snapshot.state = 'accepted') AS current_authority
FROM pipeline_completion_snapshots snapshot
LEFT JOIN pipeline_artifact_deliveries receipt
    ON (receipt.organization_id, receipt.project_environment_id, receipt.id) =
       (snapshot.organization_id, snapshot.project_environment_id, snapshot.artifact_delivery_id)
JOIN organizations o ON o.id = snapshot.organization_id
JOIN projects p ON p.organization_id = o.id AND p.slug = sqlc.arg('project_slug')
LEFT JOIN project_environments pe ON pe.id = snapshot.project_environment_id AND pe.project_id = p.id
LEFT JOIN environments e ON e.id = pe.environment_id AND e.slug = sqlc.arg('environment_slug') AND e.organization_id = o.id
LEFT JOIN pipeline_triggers pt ON pt.id = snapshot.trigger_id AND pt.project_environment_id = snapshot.project_environment_id
LEFT JOIN pipeline_completion_trigger_revisions grant_record ON grant_record.project_environment_id = snapshot.project_environment_id
    AND grant_record.trigger_id = snapshot.trigger_id AND grant_record.revision = snapshot.trigger_revision
LEFT JOIN pipeline_specs ps ON ps.project_id = p.id AND ps.slug = snapshot.downstream_pipeline_slug
LEFT JOIN pipeline_versions pv ON pv.project_id = p.id AND pv.pipeline_slug = snapshot.downstream_pipeline_slug
    AND pv.id = snapshot.selected_version_id AND pv.spec_hash = snapshot.selected_version_hash
LEFT JOIN pipeline_deployment_resolutions resolution ON resolution.project_environment_id = snapshot.project_environment_id
    AND resolution.pipeline_slug = snapshot.downstream_pipeline_slug AND resolution.digest = snapshot.selected_resolution_digest
LEFT JOIN pipeline_deployments deployment ON deployment.id = snapshot.selected_deployment_id
    AND deployment.project_environment_id = snapshot.project_environment_id AND deployment.pipeline_slug = snapshot.downstream_pipeline_slug
WHERE o.slug = sqlc.arg('org_slug') AND snapshot.id = sqlc.arg('snapshot_id') AND e.slug = sqlc.arg('environment_slug')
FOR UPDATE OF snapshot;

-- name: ListPendingPipelineCompletionsForSystem :many
-- Worker-only bounded discovery; admission reloads and locks the tenant scope.
SELECT snapshot.id, o.slug AS org_slug, p.slug AS project_slug, e.slug AS environment_slug
FROM pipeline_completion_snapshots snapshot
JOIN organizations o ON o.id = snapshot.organization_id
JOIN project_environments pe ON pe.id = snapshot.project_environment_id
JOIN projects p ON p.id = pe.project_id AND p.organization_id = o.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE snapshot.state = 'pending' AND snapshot.next_evaluation_at <= clock_timestamp()
ORDER BY snapshot.next_evaluation_at, snapshot.id LIMIT 100;

-- name: DeferPipelineCompletionSnapshot :execrows
UPDATE pipeline_completion_snapshots snapshot
SET decision_reason = sqlc.arg('reason'), next_evaluation_at = clock_timestamp() + INTERVAL '1 minute'
FROM organizations o
WHERE snapshot.organization_id = o.id AND o.slug = sqlc.arg('org_slug')
    AND snapshot.id = sqlc.arg('snapshot_id') AND snapshot.state = 'pending';

-- name: AcceptPipelineCompletionSnapshot :execrows
UPDATE pipeline_completion_snapshots snapshot
SET state = 'accepted', decision_reason = NULL, child_run_slug = sqlc.arg('child_run_slug'),
    execution_args = sqlc.arg('execution_args')
FROM organizations o
WHERE snapshot.organization_id = o.id AND o.slug = sqlc.arg('org_slug')
    AND snapshot.id = sqlc.arg('snapshot_id') AND snapshot.state = 'pending';

-- name: ListPipelineCompletionRepairsForSystem :many
-- Repair queued attempts only. A running attempt may already have provider effects.
WITH candidates AS (
    SELECT id, organization_id, project_environment_id, execution_args, child_run_slug AS run_slug, artifact_delivery_id IS NOT NULL AS artifact
    FROM pipeline_completion_snapshots WHERE state = 'accepted'
    UNION ALL
    SELECT snapshot.id, snapshot.organization_id, snapshot.project_environment_id,
        retry.completion_execution_args, retry.run_slug, snapshot.artifact_delivery_id IS NOT NULL
    FROM pipeline_completion_snapshots snapshot
    JOIN pipeline_trigger_retry_attempts retry ON retry.project_environment_id = snapshot.project_environment_id
        AND retry.root_run_slug = snapshot.child_run_slug AND retry.source_type = 'completion'
    WHERE snapshot.state = 'accepted'
)
SELECT candidate.id, o.slug AS org_slug, p.slug AS project_slug, e.slug AS environment_slug, candidate.execution_args, candidate.artifact
FROM candidates candidate
JOIN organizations o ON o.id = candidate.organization_id
JOIN project_environments pe ON pe.id = candidate.project_environment_id
JOIN projects p ON p.id = pe.project_id AND p.organization_id = o.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_runs run ON run.project_environment_id = pe.id AND run.run_slug = candidate.run_slug
WHERE run.status = 'queued' AND candidate.execution_args IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM river_job job
        WHERE job.kind = 'pipeline_run_execution'
            AND job.args->>'organization_slug' = o.slug AND job.args->>'project_slug' = p.slug
            AND job.args->>'environment_slug' = e.slug AND job.args->>'run_slug' = candidate.run_slug
            AND job.state IN ('available', 'pending', 'retryable', 'running', 'scheduled'))
ORDER BY candidate.id, candidate.run_slug LIMIT 100;

-- name: ListCompletionRunFinalizationsForSystem :many
-- Immutable failed-attempt obligations drive policy decisions, never missing jobs.
SELECT snapshot.id, o.slug AS org_slug, p.slug AS project_slug, e.slug AS environment_slug,
    obligation.attempt_run_slug AS failed_run_slug
FROM pipeline_run_terminal_obligations obligation
JOIN pipeline_completion_snapshots snapshot ON snapshot.organization_id = obligation.organization_id
    AND snapshot.project_environment_id = obligation.project_environment_id AND snapshot.child_run_slug = obligation.root_run_slug
JOIN organizations o ON o.id = snapshot.organization_id
JOIN project_environments pe ON pe.id = snapshot.project_environment_id
JOIN projects p ON p.id = pe.project_id AND p.organization_id = o.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE snapshot.state = 'accepted' AND obligation.resolved_at IS NULL
    AND obligation.attempt_status = 'failed' AND NOT obligation.excluded AND NOT obligation.outcome_uncertain
    AND obligation.next_evaluation_at <= clock_timestamp()
    AND NOT EXISTS (SELECT 1 FROM pipeline_trigger_retry_attempts decision
        WHERE decision.project_environment_id = obligation.project_environment_id AND decision.root_run_slug = obligation.root_run_slug
            AND decision.retry_of_run_slug = obligation.attempt_run_slug)
ORDER BY obligation.next_evaluation_at, obligation.id LIMIT 100;

-- name: SaveCompletionRetryExecution :execrows
UPDATE pipeline_trigger_retry_attempts retry SET completion_execution_args = sqlc.arg('execution_args')
FROM pipeline_completion_snapshots snapshot JOIN organizations o ON o.id = snapshot.organization_id
WHERE retry.project_environment_id = snapshot.project_environment_id AND retry.root_run_slug = snapshot.child_run_slug
    AND snapshot.id = sqlc.arg('snapshot_id') AND o.slug = sqlc.arg('org_slug')
    AND retry.run_slug = sqlc.arg('run_slug') AND retry.source_type = 'completion';

-- name: HasOwnedStandingCompletionRun :one
SELECT EXISTS (
    SELECT 1 FROM owned_standing_completion_attempts owned
    JOIN river_job job ON job.id = owned.job_id
    WHERE owned.job_id = sqlc.arg('job_id')::bigint AND owned.snapshot_id = sqlc.arg('snapshot_id')::bigint
        AND owned.execution_args = sqlc.arg('execution_args')::jsonb
        AND (job.attempt, job.attempted_at) = (sqlc.arg('attempt')::integer, sqlc.arg('attempted_at')::timestamptz)
    FOR SHARE OF job
);

-- name: ReleaseStandingCompletionRepairWorker :execrows
-- The dispatcher locks the accepted snapshot for this queued attempt before replacing its job.
UPDATE pipeline_runs run SET worker_job_id = NULL
FROM pipeline_completion_snapshots snapshot
WHERE snapshot.id = sqlc.arg('snapshot_id')::bigint AND snapshot.state = 'accepted' AND snapshot.artifact_delivery_id IS NULL
    AND snapshot.trigger_configuration->'standing_delegated' = 'true'::jsonb
    AND (run.project_environment_id, run.source_root_run_slug) = (snapshot.project_environment_id, snapshot.child_run_slug)
    AND run.run_slug = sqlc.arg('run_slug')::text AND run.source_type = 'completion' AND run.status = 'queued'
    AND (run.pipeline_slug, run.pipeline_version_id, run.pipeline_version_spec_hash,
        run.deployment_id, run.deployment_revision, run.deployment_resolution_digest) =
        (snapshot.downstream_pipeline_slug, snapshot.selected_version_id, snapshot.selected_version_hash,
            snapshot.selected_deployment_id, snapshot.selected_deployment_revision, snapshot.selected_resolution_digest)
    AND NOT (run.timeline ? 'revision')
    AND ((run.source_attempt_number = 1 AND run.run_slug = snapshot.child_run_slug
            AND snapshot.execution_args = sqlc.arg('execution_args')::jsonb)
        OR (run.source_attempt_number > 1 AND EXISTS (
            SELECT 1 FROM pipeline_trigger_retry_attempts retry
            WHERE (retry.project_environment_id, retry.root_run_slug, retry.run_slug, retry.attempt_number, retry.retry_of_run_slug) =
                (run.project_environment_id, run.source_root_run_slug, run.run_slug, run.source_attempt_number, run.source_retry_of_run_slug)
                AND retry.source_type = 'completion' AND retry.completion_execution_args = sqlc.arg('execution_args')::jsonb
        )))
    AND (NOT EXISTS (SELECT 1 FROM river_job job WHERE job.id = run.worker_job_id)
        OR EXISTS (
            SELECT 1 FROM standing_completion_job_bindings binding
            JOIN river_job job ON job.id = binding.job_id
            WHERE binding.run_id = run.id AND binding.snapshot_id = snapshot.id
                AND job.state IN ('completed', 'cancelled', 'discarded')
                AND NOT (job.metadata ? 'cancel_attempted_at')
        ));

-- name: FenceCompletionRetryDecision :one
-- A row write makes repeatable-read contenders retry with a fresh decision view.
UPDATE pipeline_completion_snapshots snapshot SET state = state
FROM organizations o WHERE o.id = snapshot.organization_id AND o.slug = sqlc.arg('org_slug')
    AND snapshot.id = sqlc.arg('snapshot_id') AND snapshot.state = 'accepted'
RETURNING clock_timestamp() AS evaluated_at;

-- name: DeferCompletionRunFinalization :execrows
UPDATE pipeline_run_terminal_obligations obligation
SET next_evaluation_at = clock_timestamp() + INTERVAL '1 minute', finalization_reason = sqlc.arg('reason')
FROM pipeline_completion_snapshots snapshot JOIN organizations o ON o.id = snapshot.organization_id
WHERE o.id = obligation.organization_id AND o.slug = sqlc.arg('org_slug') AND snapshot.id = sqlc.arg('snapshot_id')
    AND obligation.project_environment_id = snapshot.project_environment_id AND obligation.root_run_slug = snapshot.child_run_slug
    AND obligation.attempt_run_slug = sqlc.arg('run_slug') AND obligation.resolved_at IS NULL;

-- name: CompletePipelineCompletionSnapshotsForSystem :exec
WITH finished AS (
    SELECT snapshot.id FROM pipeline_completion_snapshots snapshot
    WHERE snapshot.state = 'accepted' AND (EXISTS (
        SELECT 1 FROM pipeline_run_logical_closures closure
        WHERE (closure.organization_id, closure.project_environment_id, closure.root_run_slug) =
            (snapshot.organization_id, snapshot.project_environment_id, snapshot.child_run_slug)
    ) OR (snapshot.trigger_configuration->'standing_delegated' = 'true'::jsonb AND EXISTS (
        -- A canceled run never emits a logical closure or triggers a downstream run.
        SELECT 1 FROM pipeline_runs attempt
        JOIN pipeline_run_terminal_obligations terminal
            ON (terminal.organization_id, terminal.project_environment_id, terminal.root_run_slug, terminal.attempt_run_slug) =
                (snapshot.organization_id, attempt.project_environment_id, attempt.source_root_run_slug, attempt.run_slug)
        WHERE (attempt.project_environment_id, attempt.source_root_run_slug) =
            (snapshot.project_environment_id, snapshot.child_run_slug)
            AND attempt.source_type = 'completion' AND attempt.status = 'canceled'
            AND terminal.attempt_status = 'canceled' AND NOT terminal.outcome_uncertain
            AND NOT (attempt.timeline ? 'revision')
            AND NOT EXISTS (
                SELECT 1 FROM pipeline_runs newer
                WHERE (newer.project_environment_id, newer.source_root_run_slug) =
                    (attempt.project_environment_id, attempt.source_root_run_slug)
                    AND newer.source_type = 'completion' AND newer.source_attempt_number > attempt.source_attempt_number
            )
    )))
    ORDER BY snapshot.id LIMIT 100
)
UPDATE pipeline_completion_snapshots snapshot SET state = 'completed', completed_at = clock_timestamp()
FROM finished WHERE snapshot.id = finished.id;

-- name: RefusePipelineCompletionSnapshot :execrows
UPDATE pipeline_completion_snapshots snapshot
SET state = 'refused', decision_reason = sqlc.arg('reason'), completed_at = clock_timestamp()
FROM organizations o
WHERE snapshot.organization_id = o.id AND o.slug = sqlc.arg('org_slug')
    AND snapshot.id = sqlc.arg('snapshot_id') AND snapshot.state = 'pending';

-- name: PrunePipelineCompletionDetails :one
WITH pruned AS (
    DELETE FROM pipeline_completion_snapshots snapshot
    USING organizations o
    WHERE snapshot.organization_id = o.id AND o.slug = sqlc.arg('org_slug')
        AND snapshot.completed_at < sqlc.arg('cutoff') AND snapshot.state IN ('refused', 'completed')
        AND snapshot.trigger_configuration IS NOT NULL
    RETURNING snapshot.id
), pruned_revisions AS (
    UPDATE pipeline_completion_trigger_revisions revision
    SET configuration = NULL
    FROM organizations o
    WHERE revision.organization_id = o.id AND o.slug = sqlc.arg('org_slug')
        AND revision.revoked_at < sqlc.arg('cutoff') AND revision.configuration IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM pipeline_completion_snapshots snapshot
            WHERE snapshot.organization_id = revision.organization_id
                AND snapshot.project_environment_id = revision.project_environment_id
                AND snapshot.trigger_id = revision.trigger_id AND snapshot.trigger_revision = revision.revision
                AND snapshot.completed_at IS NULL)
    RETURNING revision.trigger_id
)
SELECT (SELECT count(*) FROM pruned) + (SELECT count(*) FROM pruned_revisions) AS pruned_count;

-- name: InspectRunRecency :one
SELECT COALESCE(expectation.id, 0)::bigint AS expectation_id,
    pe.id AS project_environment_id,
    COALESCE(expectation.revision, 0)::bigint AS revision,
    COALESCE(expectation.maximum_age_seconds, 0)::bigint AS maximum_age_seconds,
    COALESCE(expectation.enabled, false)::boolean AS enabled, expectation.enabled_at,
    COALESCE(d.id, 0)::bigint AS deployment_id,
    COALESCE(d.revision, 0)::bigint AS deployment_revision,
    COALESCE(d.current_version_id, 0)::bigint AS current_version_id,
    v.spec_hash AS version_spec_hash, d.current_resolution_digest, d.deployed_at,
    evidence.run_slug AS success_run_slug, evidence.succeeded_at,
    (pe.deleted_at IS NOT NULL OR e.deleted_at IS NOT NULL) AS scope_disabled
FROM project_environments pe
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
JOIN pipeline_specs ps ON ps.project_id = p.id AND ps.slug = sqlc.arg('pipeline_slug')
    AND ps.deleted_at IS NULL
LEFT JOIN pipeline_deployments d ON d.project_environment_id = pe.id AND d.pipeline_slug = ps.slug
LEFT JOIN pipeline_versions v ON v.id = d.current_version_id
LEFT JOIN LATERAL (
    SELECT x.* FROM pipeline_run_recency_expectations x
    WHERE x.project_environment_id = pe.id AND x.pipeline_slug = ps.slug
    ORDER BY x.revision DESC LIMIT 1
) expectation ON true
LEFT JOIN pipeline_run_recency_successes evidence
    ON evidence.project_environment_id = pe.id AND evidence.pipeline_slug = ps.slug
    AND evidence.deployment_id = d.id AND evidence.deployment_revision = d.revision
    AND evidence.pipeline_version_id = d.current_version_id
    AND evidence.deployment_resolution_digest IS NOT DISTINCT FROM d.current_resolution_digest
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug');

-- name: InspectRunRecencyEpisodes :many
SELECT episode.*, expectation.revision AS expectation_revision,
    expectation.maximum_age_seconds, expectation.enabled_at, v.spec_hash AS version_spec_hash
FROM pipeline_run_recency_episodes episode
JOIN pipeline_run_recency_expectations expectation ON expectation.id = episode.expectation_id
JOIN project_environments pe ON pe.id = expectation.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
JOIN pipeline_versions v ON v.id = episode.pipeline_version_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND expectation.pipeline_slug = sqlc.arg('pipeline_slug')
ORDER BY episode.id DESC LIMIT 21;

-- name: InspectPipelineLogicalRun :many
WITH target AS (
    SELECT p.organization_id, pr.project_environment_id, pr.pipeline_slug,
        COALESCE(NULLIF(pr.source_root_run_slug, ''), pr.run_slug)::text AS root_run_slug,
        CASE WHEN COALESCE(NULLIF(pr.source_root_run_slug, ''), pr.run_slug) = pr.run_slug THEN pr.created_at END AS root_created_at
    FROM pipeline_runs pr
    JOIN project_environments pe ON pe.id = pr.project_environment_id
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
    JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug') AND pr.run_slug = sqlc.arg('run_slug')
)
SELECT target.root_run_slug, closure.id IS NOT NULL AS closed,
    closure.status AS outcome, closure.final_attempt_run_slug, closure.decision_reason,
    (closure.id IS NULL AND EXISTS (
        SELECT 1 FROM pipeline_trigger_retry_attempts retry
        WHERE retry.project_environment_id = target.project_environment_id AND retry.root_run_slug = target.root_run_slug
            AND retry.pipeline_slug = target.pipeline_slug
            AND (target.root_created_at IS NULL OR retry.created_at >= target.root_created_at)
            AND retry.status IN ('queued', 'running')
    ))::boolean AS waiting_for_retry,
    attempt.pipeline_slug, attempt.run_slug, attempt.id AS run_id, attempt.source_attempt_number, attempt.status,
    attempt.pipeline_version_spec_hash, attempt.deployment_revision,
    EXISTS (
        SELECT 1 FROM pipeline_artifact_deliveries d
        WHERE d.organization_id = target.organization_id AND d.project_environment_id = target.project_environment_id
            AND d.producer_attempt_slug = target.root_run_slug
    ) AS has_artifact_delivery
FROM target
JOIN pipeline_runs attempt ON attempt.project_environment_id = target.project_environment_id
    AND attempt.pipeline_slug = target.pipeline_slug
    AND COALESCE(NULLIF(attempt.source_root_run_slug, ''), attempt.run_slug) = target.root_run_slug
    AND (target.root_created_at IS NULL OR attempt.created_at >= target.root_created_at)
LEFT JOIN pipeline_run_logical_closures closure ON closure.organization_id=target.organization_id AND closure.project_environment_id = target.project_environment_id
    AND closure.root_run_slug = target.root_run_slug
    AND (target.root_created_at IS NULL OR closure.closed_at >= target.root_created_at)
ORDER BY attempt.source_attempt_number, attempt.id
LIMIT 11;

-- name: ListPipelineRunCompletionDecisions :many
WITH target AS (
    SELECT p.organization_id, pr.project_environment_id,
        COALESCE(NULLIF(pr.source_root_run_slug, ''), pr.run_slug)::text AS root_run_slug,
        CASE WHEN COALESCE(NULLIF(pr.source_root_run_slug, ''), pr.run_slug) = pr.run_slug THEN pr.created_at END AS root_created_at
    FROM pipeline_runs pr
    JOIN project_environments pe ON pe.id = pr.project_environment_id
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
    JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
    WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug') AND pr.run_slug = sqlc.arg('run_slug')
)
SELECT COALESCE(snapshot.child_run_slug = target.root_run_slug, false)::boolean AS is_parent,
    snapshot.trigger_id, snapshot.trigger_slug, snapshot.trigger_revision, COALESCE(upstream.pipeline_slug, '')::text AS upstream_pipeline_slug,
    COALESCE(root_run.id, 0)::bigint AS root_run_id, COALESCE(upstream.id, 0)::bigint AS final_attempt_run_id,
    COALESCE(child.id, 0)::bigint AS child_run_id, COALESCE(child_final.id, 0)::bigint AS child_final_attempt_id,
    COALESCE(upstream.created_at <= snapshot.created_at AND root_run.id IS NOT NULL AND (snapshot.child_run_slug IS NULL OR (
        child.source_type = 'completion' AND child.pipeline_slug = snapshot.downstream_pipeline_slug
        AND child.created_at >= snapshot.created_at
        AND (snapshot.selected_version_hash IS NULL OR child.pipeline_version_spec_hash = snapshot.selected_version_hash)
    )), false)::boolean AS retained_run_identities_match,
    snapshot.root_run_slug, snapshot.final_attempt_run_slug, snapshot.downstream_pipeline_slug,
    COALESCE((snapshot.trigger_configuration->>'pipeline_id')::bigint, 0)::bigint AS downstream_pipeline_id,
    COALESCE(snapshot.trigger_configuration->'completion_config'->>'condition', '')::text AS condition,
    snapshot.state, snapshot.decision_reason, snapshot.child_run_slug,
    child.status AS child_status, child_closure.status AS child_outcome,
    snapshot.selected_version_hash, snapshot.selected_deployment_revision, snapshot.selected_resolution_digest,
    (snapshot.artifact_delivery_id IS NOT NULL
      OR snapshot.trigger_configuration#>'{completion_config,artifact_handoff,upstream_sink_step_slug}' IS NOT NULL
      OR COALESCE(starts_with(snapshot.decision_reason, 'artifact_'), false))::boolean AS artifact_bound,
    snapshot.artifact_delivery_id,
    COALESCE(target_source.slug, '')::text AS artifact_source_slug,
    child_closure.final_attempt_run_slug AS child_final_attempt_slug,
    COALESCE(CASE WHEN child_closure.final_attempt_run_slug IS NULL
        THEN child.timeline#>>'{failure,reason_code}' ELSE child_final.timeline#>>'{failure,reason_code}'
    END, '')::text AS child_failure_reason
FROM target
JOIN pipeline_completion_snapshots snapshot ON snapshot.organization_id=target.organization_id AND snapshot.project_environment_id = target.project_environment_id
    AND ((snapshot.root_run_slug = target.root_run_slug
            AND (target.root_created_at IS NULL OR snapshot.created_at >= target.root_created_at))
        OR snapshot.child_run_slug = target.root_run_slug)
LEFT JOIN pipeline_runs upstream ON upstream.project_environment_id = target.project_environment_id
    AND upstream.run_slug = snapshot.final_attempt_run_slug
LEFT JOIN pipeline_runs root_run ON root_run.project_environment_id = target.project_environment_id
    AND root_run.run_slug = snapshot.root_run_slug AND root_run.pipeline_slug = upstream.pipeline_slug
    AND root_run.created_at <= snapshot.created_at
LEFT JOIN pipeline_runs child ON child.project_environment_id = target.project_environment_id
    AND child.run_slug = snapshot.child_run_slug
LEFT JOIN pipeline_run_logical_closures child_closure ON child_closure.project_environment_id = target.project_environment_id
    AND child_closure.root_run_slug = snapshot.child_run_slug
LEFT JOIN pipeline_runs child_final ON child_final.project_environment_id = target.project_environment_id
    AND child_final.run_slug = child_closure.final_attempt_run_slug AND snapshot.artifact_delivery_id IS NOT NULL
LEFT JOIN pipeline_deployment_resolutions producer_plan ON producer_plan.project_environment_id = target.project_environment_id
    AND producer_plan.pipeline_slug = upstream.pipeline_slug AND producer_plan.digest = upstream.deployment_resolution_digest
    AND snapshot.artifact_delivery_id IS NULL
    AND snapshot.trigger_configuration#>'{completion_config,artifact_handoff,upstream_sink_step_slug}' IS NOT NULL
LEFT JOIN LATERAL (
    SELECT producer_target->>'data_source' AS slug
    FROM jsonb_array_elements(convert_from(producer_plan.materialization, 'UTF8')::jsonb->'targets') AS producer_target
    WHERE producer_target->>'role' = 'sink'
        AND producer_target->>'step' = snapshot.trigger_configuration#>>'{completion_config,artifact_handoff,upstream_sink_step_slug}'
    LIMIT 1
) target_source ON snapshot.artifact_delivery_id IS NULL
ORDER BY is_parent DESC, snapshot.id
LIMIT 101;

-- name: InspectPipelineArtifactDelivery :one
SELECT d.id AS receipt_id, d.producer_attempt_slug, d.sink_step_slug, d.size_bytes, d.sha256, d.confirmed_at,
    d.source_config_digest, COALESCE(source.slug, '')::text AS source_slug,
    COALESCE(source.id, 0)::bigint AS source_id,
    right(d.final_path, strpos(reverse(d.final_path) || '/', '/') - 1) AS basename,
    (d.permit_spent_at IS NOT NULL)::boolean AS permit_spent,
    run.status AS run_status, effect.state AS effect_state, run.pipeline_version_spec_hash, run.deployment_revision,
    d.deployment_resolution_digest
FROM pipeline_artifact_deliveries d
JOIN organizations o ON o.id = d.organization_id
JOIN projects p ON p.id = d.project_id AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = d.project_environment_id AND pe.project_id = p.id AND pe.organization_id = o.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_runs run ON run.project_environment_id = pe.id AND run.run_slug = d.producer_attempt_slug
JOIN pipeline_sink_effects effect ON effect.project_environment_id = pe.id AND effect.run_slug = d.producer_attempt_slug
    AND effect.sink_step_slug = d.sink_step_slug AND effect.idempotency_key = d.effect_key
LEFT JOIN pipeline_deployment_resolutions plan ON plan.project_environment_id = pe.id
    AND plan.pipeline_slug = run.pipeline_slug AND plan.digest = d.deployment_resolution_digest
LEFT JOIN LATERAL (
    SELECT target->>'data_source' AS slug
    FROM jsonb_array_elements(convert_from(plan.materialization, 'UTF8')::jsonb->'targets') AS target
    WHERE target->>'role' = 'sink' AND target->>'step' = d.sink_step_slug
    LIMIT 1
) historical ON true
LEFT JOIN data_sources source ON source.organization_id = o.id AND source.id = d.data_source_id
    AND source.slug = historical.slug AND source.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND d.producer_attempt_slug = sqlc.arg('run_slug');

-- name: FindPreviousSuccessfulPipelineRun :one
SELECT pr.run_slug, pr.started_at, pr.ended_at
FROM pipeline_runs pr
JOIN project_environments pe ON pe.id = pr.project_environment_id
JOIN projects p ON p.id = pe.project_id AND p.id = pr.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
WHERE o.slug = sqlc.arg('org_slug')
  AND p.slug = sqlc.arg('project_slug')
  AND e.slug = sqlc.arg('environment_slug')
  AND pr.pipeline_slug = sqlc.arg('pipeline_slug')
  AND pr.pipeline_version_id = sqlc.arg('pipeline_version_id')
  AND pr.status = 'succeeded'
  AND pr.ended_at < sqlc.arg('before_at')::timestamptz
  AND (pr.replay_of_run_slug IS NULL OR pr.source_attempt_number > 1)
  AND pr.backfill_series_slug IS NULL
ORDER BY pr.ended_at DESC, pr.id DESC
LIMIT 1;

-- name: ObservePipelineRunWorker :execrows
UPDATE pipeline_runs pr
SET timeline = jsonb_set(pr.timeline, '{worker_observed_at}', to_jsonb(GREATEST(
    (pr.timeline->>'worker_observed_at')::timestamptz, sqlc.arg('observed_at')::timestamptz)))
FROM project_environments pe
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
WHERE pr.project_environment_id = pe.id
    AND o.slug = sqlc.arg('org_slug')
    AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug')
    AND pr.run_slug = sqlc.arg('run_slug')
    AND pr.status = 'running'
    AND pr.timeline ? 'revision';

-- name: BindPipelineRunWorkerJob :execrows
UPDATE pipeline_runs pr
SET worker_job_id = sqlc.arg('worker_job_id')
FROM project_environments pe
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
WHERE pr.project_environment_id = pe.id
    AND o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND pr.run_slug = sqlc.arg('run_slug')
    AND pr.status IN ('queued', 'running')
    AND (pr.worker_job_id IS NULL OR pr.worker_job_id = sqlc.arg('worker_job_id'));

-- name: ListInterruptedPipelineRunsForSystem :many
-- Queue state fences recovery; silence or an absent queue row never proves worker loss.
SELECT o.slug AS org_slug, p.slug AS project_slug, e.slug AS environment_slug,
    pr.run_slug, job.state::text AS job_state,
    (standing_completion.run_id IS NOT NULL OR COALESCE(standing_webhook.owned, false)
        OR job.queue IN ('pipeline_run_delegated', 'pipeline_run_delegated_v2',
            'pipeline_webhook_replay_delegated', 'pipeline_webhook_replay_delegated_v2') OR EXISTS (
        SELECT 1 FROM queued_delegated_authorizations authority WHERE authority.job_id = job.id
    ) OR (job.kind = 'pipeline_schedule_fire_execution' AND pr.source_type = 'schedule'
        AND EXISTS (
            SELECT 1 FROM pipeline_schedule_fires fire
            JOIN pipeline_trigger_delegations standing ON (standing.pipeline_trigger_id, standing.trigger_revision) =
                (fire.pipeline_trigger_id, fire.trigger_revision)
            WHERE (fire.project_environment_id, fire.fire_slug) = (pr.project_environment_id, pr.run_slug)
                AND fire.pipeline_slug = pr.pipeline_slug AND fire.trigger_revision = pr.source_schedule_trigger_revision
                AND fire.scheduled_fire_at = pr.source_schedule_scheduled_fire_at
        )
    ) OR (job.kind = 'pipeline_trigger_retry_execution' AND job.queue = 'pipeline_retry' AND pr.source_type = 'schedule'
        AND EXISTS (
            SELECT 1 FROM pipeline_trigger_retry_attempts retry
            JOIN pipeline_triggers trigger ON (trigger.id, trigger.project_environment_id) =
                (retry.pipeline_trigger_id, retry.project_environment_id)
            JOIN pipeline_trigger_delegations standing ON (standing.pipeline_trigger_id, standing.trigger_revision) =
                (retry.pipeline_trigger_id, retry.trigger_revision)
            WHERE (retry.project_environment_id, retry.run_slug) = (pr.project_environment_id, pr.run_slug)
                AND retry.source_type = 'schedule' AND retry.status IN ('queued', 'running')
                AND (retry.pipeline_slug, retry.trigger_revision, trigger.slug) =
                    (pr.pipeline_slug, pr.source_schedule_trigger_revision, pr.source_schedule_trigger_slug)
                AND (retry.root_run_slug, retry.retry_of_run_slug, retry.attempt_number) =
                    (pr.source_root_run_slug, pr.source_retry_of_run_slug, pr.source_attempt_number)
                AND (retry.source_schedule_scheduled_fire_at, retry.source_schedule_actual_fire_at) =
                    (pr.source_schedule_scheduled_fire_at, pr.source_schedule_actual_fire_at)
                AND job.args @> jsonb_build_object('organization_slug', o.slug, 'project_slug', p.slug,
                    'environment_slug', e.slug, 'retry_attempt_slug', retry.attempt_slug)
                AND COALESCE(job.args->'finalize_only', 'false'::jsonb) = 'false'::jsonb
        )
    ))::boolean AS delegated,
    CASE WHEN standing_webhook.owned THEN job.id ELSE 0 END::bigint AS standing_webhook_job_id
FROM pipeline_runs pr
JOIN river_job job ON job.id = pr.worker_job_id
LEFT JOIN standing_completion_job_bindings standing_completion ON (standing_completion.run_id, standing_completion.job_id) = (pr.id, job.id)
JOIN project_environments pe ON pe.id = pr.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
LEFT JOIN LATERAL (
    SELECT true AS retained,
        (job.kind = 'pipeline_webhook_delivery' AND job.queue = 'pipeline_webhook_standing'
            AND pr.source_type = 'webhook' AND pr.source_environment_slug = e.slug
            AND (delivery.id, delivery.organization_id, delivery.project_id, delivery.project_environment_id) =
                (pr.source_webhook_delivery_id, o.id, p.id, pe.id)
            AND (delivery.pipeline_slug, delivery.run_slug, delivery.attempt_number) =
                (pr.pipeline_slug, pr.source_root_run_slug, pr.source_attempt_number)
            AND delivery.status IN ('accepted', 'running') AND delivery.delegated_replay_job_id IS NULL
            AND pr.run_slug = CASE WHEN delivery.attempt_number = 1 THEN delivery.run_slug
                ELSE delivery.run_slug || '-retry-' || delivery.attempt_number::text END
            AND job.args @> jsonb_build_object('receiver_id', delivery.receiver_id, 'delivery_id', delivery.delivery_id,
                'run_attempt', delivery.attempt_number, 'standing', true)
            AND COALESCE(job.args->'delegated', 'false'::jsonb) = 'false'::jsonb
            AND COALESCE(job.args->'finalize_only', 'false'::jsonb) = 'false'::jsonb
            AND COALESCE(job.args->'cleanup', 'false'::jsonb) = 'false'::jsonb
        ) AS owned
    FROM pipeline_webhook_deliveries delivery
    JOIN pipeline_trigger_delegations origin ON (origin.pipeline_trigger_id, origin.trigger_revision) =
        (delivery.pipeline_trigger_id, delivery.trigger_revision)
    WHERE delivery.id = pr.source_webhook_delivery_id
) standing_webhook ON true
WHERE pr.status IN ('queued', 'running')
    AND ((standing_completion.run_id IS NOT NULL AND (
            pr.status = 'running' OR (job.state = 'cancelled' AND job.metadata ? 'cancel_attempted_at')
        )) OR (
        job.queue <> 'pipeline_run_completion_standing_v1'
        AND COALESCE(job.args->'standing_completion', 'false'::jsonb) = 'false'::jsonb
        AND NOT EXISTS (
            SELECT 1 FROM pipeline_completion_snapshots snapshot
            WHERE pr.source_type = 'completion'
                AND (snapshot.organization_id, snapshot.project_environment_id, snapshot.child_run_slug) =
                    (o.id, pe.id, pr.source_root_run_slug)
                AND snapshot.trigger_configuration->'standing_delegated' = 'true'::jsonb
        )
    ))
    AND job.state IN ('available', 'retryable', 'scheduled', 'completed', 'cancelled', 'discarded')
    AND (job.state IN ('completed', 'cancelled', 'discarded') OR (pr.status = 'running' AND job.attempt > 0))
    AND ((job.queue <> 'pipeline_webhook_standing' AND NOT COALESCE(standing_webhook.retained, false))
        OR COALESCE(standing_webhook.owned, false))
    AND GREATEST(pr.started_at, COALESCE((pr.timeline->>'worker_observed_at')::timestamptz, pr.started_at)) < sqlc.arg('cutoff')::timestamptz
ORDER BY pr.id
LIMIT 100
FOR UPDATE OF pr, job SKIP LOCKED;

-- name: LockPipelineRunRecoveryFence :one
-- A retained queue row must prove ownership has ended; absence and silence do not.
SELECT pr.id
FROM pipeline_runs pr
JOIN river_job job ON job.id = pr.worker_job_id
JOIN project_environments pe ON pe.id = pr.project_environment_id
JOIN projects p ON p.id = pe.project_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND pr.run_slug = sqlc.arg('run_slug')
    AND pr.status = 'failed'
    AND job.state IN ('available', 'retryable', 'scheduled', 'completed', 'cancelled', 'discarded')
    AND job.attempt > 0
FOR UPDATE OF pr, job;

-- name: GetPipelineWebhookIntake :one
-- Queue-owned lookup: private receiver/delivery identity yields only retained source metadata.
SELECT pwd.id, pwd.receiver_id, pwd.delivery_id, pwd.payload_digest, pwd.payload_size_bytes,
    pwd.run_slug, pwd.received_at, pwd.trigger_revision, pwd.pipeline_slug, pwd.runtime_input_keys,
    o.slug AS org_slug, p.slug AS project_slug, e.slug AS environment_slug, pt.slug AS trigger_slug
FROM pipeline_webhook_deliveries pwd
JOIN organizations o ON o.id = pwd.organization_id
JOIN projects p ON p.id = pwd.project_id AND p.organization_id = o.id
JOIN project_environments pe ON pe.id = pwd.project_environment_id AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_triggers pt ON pt.id = pwd.pipeline_trigger_id AND pt.project_id = p.id
WHERE pwd.receiver_id = sqlc.arg('receiver_id') AND pwd.delivery_id = sqlc.arg('delivery_id');

-- name: BindExecutionRequestSource :execrows
UPDATE execution_requests r SET scope_data_source_id = d.id
FROM organizations o, data_sources d
WHERE r.id = sqlc.arg('request_id')::uuid AND r.organization_id = o.id AND d.organization_id = o.id
  AND o.slug = sqlc.arg('org_slug') AND d.slug = sqlc.arg('source_slug')
  AND d.deleted_at IS NULL AND r.state = 'pending' AND r.scope_data_source_id IS NULL;

-- name: BindReviewedBackendExecution :execrows
INSERT INTO execution_reviewed_backend_targets (
    request_id, project_id, project_updated_at, source_id, source_updated_at,
    connection_revision, source_config_digest, credential_id, credential_updated_at
)
SELECT request.id, project.id, project.updated_at, source.id, source.updated_at,
    source.connection_test_revision, sha256(convert_to(source.config::text, 'UTF8')), credential.id, credential.updated_at
FROM execution_requests AS request
JOIN organizations AS organization ON organization.id = request.organization_id
JOIN data_sources AS source ON source.organization_id = organization.id
JOIN credentials AS credential ON credential.id = source.credential_id AND credential.organization_id = organization.id
LEFT JOIN projects AS project ON project.organization_id = organization.id AND project.slug = sqlc.narg('project_slug')::text
LEFT JOIN users AS member ON member.id = request.initiating_user_id
WHERE request.id = sqlc.arg('request_id')::uuid AND organization.slug = sqlc.arg('org_slug')::text
    AND request.state = 'pending' AND request.cancel_requested_at IS NULL
    AND (
        (request.kind IN ('reviewed_backend_template_bootstrap', 'reviewed_backend_template_snapshot')
            AND member.id IS NOT NULL AND member.deleted_at IS NULL
            AND project.id IS NOT NULL AND project.updated_at = sqlc.narg('project_updated_at')::timestamptz)
        OR (request.kind = 'reviewed_backend_template_cleanup' AND sqlc.narg('project_slug')::text IS NULL
            AND sqlc.narg('project_updated_at')::timestamptz IS NULL)
    )
    AND source.slug = sqlc.arg('source_slug')::text AND source.type = 'github'
    AND source.is_active AND NOT source.read_only AND source.deleted_at IS NULL
    AND source.updated_at = sqlc.arg('source_updated_at')::timestamptz
    AND source.connection_test_revision = sqlc.arg('connection_revision')::bigint
    AND COALESCE(source.config #>> '{repository,id}', '') = ''
    AND credential.slug = sqlc.arg('credential_slug')::text
    AND credential.updated_at = sqlc.arg('credential_updated_at')::timestamptz
    AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
    AND credential.status = 'active' AND credential.revoked_at IS NULL;

-- name: CheckReviewedBackendDispatch :one
SELECT public.check_reviewed_backend_dispatch(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid);

-- name: ClaimedReviewedBackendAuthorization :one
SELECT public.claimed_reviewed_backend_authorization(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid);

-- name: ListCredentialCiphertexts :many
-- Operator-only census includes retained ciphertext for deleted/expired owners.
WITH payloads AS (
    SELECT 1::integer AS family, c.id AS record_id, o.slug::text AS tenant,
        c.slug::text AS resource, ''::text AS resource_aux,
        CASE WHEN c.credential_type = 'pipeline_webhook' THEN 'pipeline-webhook-secret' ELSE 'static-secret' END::text AS purpose,
        c.encrypted_payload AS ciphertext
    FROM credentials c JOIN organizations o ON o.id = c.organization_id
    WHERE octet_length(c.encrypted_payload) > 0
    UNION ALL
    SELECT 2, g.id, o.slug::text, c.slug::text, '', 'oauth-token-set', g.encrypted_token_set
    FROM credential_oauth_grants g JOIN credentials c ON c.id = g.credential_id
    JOIN organizations o ON o.id = c.organization_id
    WHERE octet_length(g.encrypted_token_set) > 0
    UNION ALL
    SELECT 3, i.id, o.slug::text, i.slug::text, '', 'oauth-install-snapshot', i.encrypted_pkce_verifier
    FROM credential_oauth_installs i JOIN organizations o ON o.id = i.organization_id
    WHERE octet_length(i.encrypted_pkce_verifier) > 0
    UNION ALL
    SELECT 4, a.data_source_id, o.slug::text, d.slug::text, '', 'http-oauth-app', a.encrypted_config
    FROM credential_http_oauth_apps a
    JOIN data_sources d ON d.id = a.data_source_id AND d.organization_id = a.organization_id
    JOIN organizations o ON o.id = a.organization_id
    WHERE octet_length(a.encrypted_config) > 0
    UNION ALL
    SELECT 5, h.id, o.slug::text, d.slug::text, '', 'gitlab-webhook-secret', h.encrypted_signing_token
    FROM gitlab_proof_webhooks h
    JOIN data_sources d ON d.id = h.data_source_id AND d.organization_id = h.organization_id
    JOIN organizations o ON o.id = h.organization_id
    WHERE octet_length(h.encrypted_signing_token) > 0
    UNION ALL
    SELECT 6, w.id, o.slug::text, w.receiver_id::text, w.delivery_id::text, 'pipeline-webhook-envelope', w.encrypted_envelope
    FROM pipeline_webhook_deliveries w JOIN organizations o ON o.id = w.organization_id
    WHERE octet_length(w.encrypted_envelope) > 0
)
SELECT family, record_id, tenant, resource, resource_aux, purpose, ciphertext FROM payloads
WHERE (family, record_id) > (sqlc.arg('after_family')::integer, sqlc.arg('after_id')::bigint)
ORDER BY family, record_id
LIMIT sqlc.arg('batch_size')::integer;

-- name: ReplaceCredentialCiphertext :one
-- Compare-and-swap preserves concurrent refresh/revocation and lifecycle versions.
WITH static_rekey AS (
    UPDATE credentials c SET encrypted_payload = sqlc.arg('replacement')::bytea
    FROM organizations o
    WHERE sqlc.arg('family')::integer = 1 AND c.id = sqlc.arg('record_id')::bigint
      AND o.id = c.organization_id AND o.slug = sqlc.arg('tenant')::text
      AND c.slug = sqlc.arg('resource')::text AND c.encrypted_payload = sqlc.arg('expected')::bytea
    RETURNING 1
), grant_rekey AS (
    UPDATE credential_oauth_grants g SET encrypted_token_set = sqlc.arg('replacement')::bytea
    FROM credentials c, organizations o
    WHERE sqlc.arg('family')::integer = 2 AND g.id = sqlc.arg('record_id')::bigint
      AND c.id = g.credential_id AND o.id = c.organization_id AND o.slug = sqlc.arg('tenant')::text
      AND c.slug = sqlc.arg('resource')::text AND g.encrypted_token_set = sqlc.arg('expected')::bytea
    RETURNING 1
), install_rekey AS (
    UPDATE credential_oauth_installs i SET encrypted_pkce_verifier = sqlc.arg('replacement')::bytea
    FROM organizations o
    WHERE sqlc.arg('family')::integer = 3 AND i.id = sqlc.arg('record_id')::bigint
      AND o.id = i.organization_id AND o.slug = sqlc.arg('tenant')::text
      AND i.slug = sqlc.arg('resource')::text AND i.encrypted_pkce_verifier = sqlc.arg('expected')::bytea
    RETURNING 1
), app_rekey AS (
    UPDATE credential_http_oauth_apps a SET encrypted_config = sqlc.arg('replacement')::bytea
    FROM data_sources d, organizations o
    WHERE sqlc.arg('family')::integer = 4 AND a.data_source_id = sqlc.arg('record_id')::bigint
      AND d.id = a.data_source_id AND d.organization_id = a.organization_id AND o.id = a.organization_id
      AND o.slug = sqlc.arg('tenant')::text AND d.slug = sqlc.arg('resource')::text
      AND a.encrypted_config = sqlc.arg('expected')::bytea
    RETURNING 1
), hook_rekey AS (
    UPDATE gitlab_proof_webhooks h SET encrypted_signing_token = sqlc.arg('replacement')::bytea
    FROM data_sources d, organizations o
    WHERE sqlc.arg('family')::integer = 5 AND h.id = sqlc.arg('record_id')::bigint
      AND d.id = h.data_source_id AND d.organization_id = h.organization_id AND o.id = h.organization_id
      AND o.slug = sqlc.arg('tenant')::text AND d.slug = sqlc.arg('resource')::text
      AND h.encrypted_signing_token = sqlc.arg('expected')::bytea
    RETURNING 1
), envelope_rekey AS (
    UPDATE pipeline_webhook_deliveries w SET encrypted_envelope = sqlc.arg('replacement')::bytea
    FROM organizations o
    WHERE sqlc.arg('family')::integer = 6 AND w.id = sqlc.arg('record_id')::bigint
      AND o.id = w.organization_id AND o.slug = sqlc.arg('tenant')::text
      AND w.receiver_id = sqlc.arg('resource')::text AND w.delivery_id = sqlc.arg('resource_aux')::text
      AND w.encrypted_envelope = sqlc.arg('expected')::bytea
    RETURNING 1
)
SELECT (SELECT count(*) FROM static_rekey) + (SELECT count(*) FROM grant_rekey)
    + (SELECT count(*) FROM install_rekey) + (SELECT count(*) FROM app_rekey)
    + (SELECT count(*) FROM hook_rekey) + (SELECT count(*) FROM envelope_rekey) AS changed;

-- name: BeginRetainedFile :one
SELECT begin_retained_file(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid, sqlc.arg('org_slug')::text, sqlc.arg('max_bytes')::bigint, sqlc.arg('expires_at')::timestamptz)::boolean;

-- name: AppendRetainedFileChunk :one
SELECT append_retained_file_chunk(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid, sqlc.arg('org_slug')::text, sqlc.arg('sequence')::integer, sqlc.arg('plain_bytes')::integer, sqlc.arg('ciphertext')::bytea)::boolean;

-- name: SealRetainedFile :one
SELECT seal_retained_file(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid, sqlc.arg('org_slug')::text, sqlc.arg('size_bytes')::bigint, sqlc.arg('sha256')::text)::boolean;

-- name: ReadRetainedFile :one
SELECT size_bytes::bigint, chunk_count::integer, sha256::text, expires_at::timestamptz
FROM read_retained_file(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid, sqlc.arg('org_slug')::text, sqlc.arg('source_request_id')::uuid);

-- name: ReadRetainedFileChunk :one
SELECT read_retained_file_chunk(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid, sqlc.arg('org_slug')::text, sqlc.arg('source_request_id')::uuid, sqlc.arg('sequence')::integer)::bytea;

-- name: DiscardRetainedFile :one
SELECT discard_retained_file(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid, sqlc.arg('org_slug')::text)::boolean;

-- name: RetainedFileCapabilitiesReady :one
SELECT COALESCE(
    to_regclass('public.retained_file_streams') IS NOT NULL
    AND to_regclass('public.retained_file_chunks') IS NOT NULL
    AND to_regclass('public.pipeline_checkpoint_files') IS NOT NULL
    AND has_function_privilege(current_user, to_regprocedure('public.begin_retained_file(uuid,uuid,text,bigint,timestamptz)'), 'EXECUTE')
    AND has_function_privilege(current_user, to_regprocedure('public.append_retained_file_chunk(uuid,uuid,text,integer,integer,bytea)'), 'EXECUTE')
    AND has_function_privilege(current_user, to_regprocedure('public.seal_retained_file(uuid,uuid,text,bigint,text)'), 'EXECUTE')
    AND has_function_privilege(current_user, to_regprocedure('public.read_retained_file(uuid,uuid,text,uuid)'), 'EXECUTE')
    AND has_function_privilege(current_user, to_regprocedure('public.read_retained_file_chunk(uuid,uuid,text,uuid,integer)'), 'EXECUTE')
    AND has_function_privilege(current_user, to_regprocedure('public.discard_retained_file(uuid,uuid,text)'), 'EXECUTE'), FALSE)::boolean AS ready;

-- name: PinCheckpointFile :execrows
WITH source_request AS MATERIALIZED (
    SELECT request.id FROM execution_requests request
    JOIN organizations organization ON organization.id=request.organization_id
    WHERE request.id=sqlc.arg('request_id') AND organization.slug=sqlc.arg('org_slug')
    FOR KEY SHARE OF request
)
INSERT INTO pipeline_checkpoint_files(checkpoint_id, step_slug, request_id)
SELECT pc.id, sqlc.arg('step_slug'), f.request_id
FROM pipeline_checkpoint pc
JOIN project_environments pe ON pe.id=pc.project_environment_id
JOIN projects p ON p.id=pe.project_id
JOIN organizations o ON o.id=p.organization_id
JOIN environments e ON e.id=pe.environment_id
JOIN retained_file_streams f ON f.organization_id=o.id
JOIN execution_requests r ON r.id=f.request_id AND r.state='succeeded'
JOIN source_request locked ON locked.id=r.id
WHERE o.slug=sqlc.arg('org_slug') AND p.slug=sqlc.arg('project_slug')
    AND e.slug=sqlc.arg('environment_slug') AND pc.run_slug=sqlc.arg('run_slug')
    AND f.request_id=sqlc.arg('request_id') AND f.sealed
    AND f.size_bytes=sqlc.arg('size_bytes') AND f.sha256=sqlc.arg('sha256')
    AND (f.expires_at > clock_timestamp() OR EXISTS (
        SELECT 1 FROM pipeline_checkpoint_file_retention pin WHERE pin.request_id=f.request_id AND pin.expires_at > clock_timestamp()))
ON CONFLICT(checkpoint_id, step_slug) DO UPDATE SET request_id=EXCLUDED.request_id;

-- name: ListCheckpointFiles :many
SELECT pin.step_slug, f.request_id, f.size_bytes, f.sha256
FROM pipeline_checkpoint_file_retention pin
JOIN pipeline_checkpoint pc ON pc.id=pin.checkpoint_id
JOIN project_environments pe ON pe.id=pc.project_environment_id
JOIN projects p ON p.id=pe.project_id
JOIN organizations o ON o.id=p.organization_id
JOIN environments e ON e.id=pe.environment_id
JOIN retained_file_streams f ON f.request_id=pin.request_id AND f.organization_id=o.id
WHERE o.slug=sqlc.arg('org_slug') AND p.slug=sqlc.arg('project_slug')
    AND e.slug=sqlc.arg('environment_slug') AND pc.run_slug=sqlc.arg('run_slug')
    AND pin.expires_at > clock_timestamp() AND f.sealed;

-- name: DeleteUnusedCheckpointFiles :exec
DELETE FROM pipeline_checkpoint_files pin
USING pipeline_checkpoint pc, project_environments pe, projects p, organizations o, environments e
WHERE pin.checkpoint_id=pc.id AND pc.project_environment_id=pe.id
    AND pe.project_id=p.id AND p.organization_id=o.id AND pe.environment_id=e.id
    AND o.slug=sqlc.arg('org_slug') AND p.slug=sqlc.arg('project_slug')
    AND e.slug=sqlc.arg('environment_slug') AND pc.run_slug=sqlc.arg('run_slug')
    AND NOT (pin.step_slug = ANY(sqlc.arg('steps')::text[]));

-- name: ListRuntimeVariableDefinitions :many
SELECT d.*
FROM runtime_variable_definitions d
JOIN organizations o ON o.id = d.organization_id
WHERE o.slug = sqlc.arg('org_slug')
ORDER BY d.key;

-- name: UpsertRuntimeVariableDefinition :one
INSERT INTO runtime_variable_definitions (
    organization_id, key, value_type, description, required, default_value
)
SELECT o.id, sqlc.arg('variable_key'), sqlc.arg('value_type'), sqlc.narg('description'),
    sqlc.arg('required'), sqlc.narg('default_value')
FROM organizations o
WHERE o.slug = sqlc.arg('org_slug')
ON CONFLICT (organization_id, key) DO UPDATE
SET value_type = excluded.value_type,
    description = excluded.description,
    required = excluded.required,
    default_value = excluded.default_value,
    updated_at = CURRENT_TIMESTAMP
RETURNING *;

-- name: DeleteRuntimeVariableDefinition :execrows
DELETE FROM runtime_variable_definitions d
USING organizations o
WHERE d.organization_id = o.id
    AND o.slug = sqlc.arg('org_slug')
    AND d.key = sqlc.arg('variable_key');

-- name: ListRuntimeVariableComparisonEnvironments :many
SELECT e.slug, e.protected
FROM environments e
JOIN organizations o ON o.id = e.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND e.deleted_at IS NULL
ORDER BY e.slug;

-- name: ListRuntimeVariableOverridesByOrganization :many
SELECT rv.*, e.slug AS environment_slug
FROM environment_runtime_variables rv
JOIN organizations o ON o.id = rv.organization_id
JOIN environments e ON e.id = rv.environment_id AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug') AND e.deleted_at IS NULL
ORDER BY e.slug, rv.key;

-- name: FindRuntimeVariableDefinition :one
SELECT d.*
FROM runtime_variable_definitions d
JOIN organizations o ON o.id = d.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND d.key = sqlc.arg('variable_key');

-- Advance the organization row version so an older deployment snapshot
-- detects runtime variable inserts even when it cannot see the new rows.
-- name: LockRuntimeVariableOrganization :one
UPDATE organizations o SET updated_at = o.updated_at
WHERE o.slug = sqlc.arg('org_slug')
RETURNING o.slug;

-- name: LockRuntimeVariableProtectedEnvironments :many
SELECT e.slug, e.protected
FROM environments e
JOIN organizations o ON o.id = e.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND e.deleted_at IS NULL
ORDER BY e.slug
FOR SHARE OF e;

-- name: ApproveReportingOutput :one
INSERT INTO reporting_outputs
    (organization_id, project_id, project_environment_id, pipeline_spec_id, slug, policy, approved_by)
VALUES (sqlc.arg('organization_id'), sqlc.arg('project_id'), sqlc.arg('project_environment_id'),
        sqlc.arg('pipeline_spec_id'), sqlc.arg('slug'), sqlc.arg('policy'), sqlc.arg('approved_by'))
RETURNING id;

-- name: WithdrawReportingOutput :one
INSERT INTO reporting_output_withdrawals (organization_id, output_id, withdrawn_by)
SELECT organization_id, id, sqlc.arg('withdrawn_by')::text FROM reporting_outputs
WHERE organization_id = sqlc.arg('organization_id') AND project_environment_id = sqlc.arg('project_environment_id')
    AND id = sqlc.arg('output_id') AND slug = sqlc.arg('slug')
RETURNING output_id;

-- name: ActiveReportingPolicy :one
SELECT o.policy FROM reporting_outputs o
WHERE o.organization_id = sqlc.arg('organization_id') AND o.id = sqlc.arg('output_id')
    AND o.project_environment_id = sqlc.arg('project_environment_id')
    AND NOT EXISTS (SELECT FROM reporting_output_withdrawals w WHERE w.output_id = o.id);

-- name: ReportingBindingActive :one
SELECT EXISTS (
    SELECT FROM data_sources d
    WHERE d.organization_id = sqlc.arg('organization_id')::integer
      AND d.id = sqlc.arg('source_id')::bigint AND d.deleted_at IS NULL AND d.is_active
      AND (sqlc.arg('query_id')::bigint = 0 OR EXISTS (
          SELECT FROM queries q WHERE q.data_source_id = d.id AND q.id = sqlc.arg('query_id')::bigint
            AND q.deleted_at IS NULL
      ))
)::boolean;

-- name: ResolveAuthorizationFacts :one
SELECT COALESCE(authorization_facts(
    sqlc.arg('org_slug')::text, sqlc.arg('user_slug')::text, sqlc.arg('key_slug')::text,
    sqlc.arg('kind')::text, sqlc.arg('resource_slug')::text, sqlc.arg('project_slug')::text,
    sqlc.arg('environment_slug')::text, sqlc.arg('data_source_slug')::text, sqlc.arg('parent_slug')::text
), '{}'::jsonb)::jsonb AS facts;

-- name: BindProposalExecutionTarget :execrows
INSERT INTO execution_proposal_targets (request_id, member_id, project_id, pipeline_id, pipeline_slug, attempt_id, authority_id, provider_digest)
SELECT req.id, m.id, a.project_id, s.id,
    sqlc.arg('pipeline_slug')::text, sqlc.arg('attempt_id')::text, a.id, proposal_authority_digest(a)
FROM execution_requests req
JOIN organization_members m ON (m.organization_id,m.user_id) = (req.organization_id,req.initiating_user_id)
JOIN active_pipeline_proposal_authorities a ON a.organization_id = req.organization_id AND a.id = sqlc.arg('authority_id')::bigint
LEFT JOIN pipeline_specs s ON s.project_id = a.project_id AND s.slug = sqlc.arg('pipeline_slug') AND s.deleted_at IS NULL
WHERE req.id = sqlc.arg('request_id')::uuid AND req.state = 'pending'
    AND a.project_slug = sqlc.arg('project_slug') AND a.git_data_source_slug = sqlc.arg('data_source_slug')
    AND sqlc.arg('attempt_id')::text <> ''
    AND ((a.authority_source = 'gitlab_oauth_connection') = (req.kind IN (
        'git_scoped_gitlab_draft', 'git_scoped_gitlab_creation', 'git_scoped_delegated_gitlab_draft', 'git_scoped_delegated_gitlab_creation')))
    AND (a.authority_source <> 'gitlab_oauth_connection' OR (
        gitlab_proposal_authority_matches(a, sqlc.arg('authority')::jsonb)
        AND a.git_credential_updated_at = nullif(sqlc.arg('credential_revision')::text, '')::timestamptz))
    AND ((req.kind IN ('git_scoped_proposal', 'git_scoped_delegated_github_draft', 'git_scoped_delegated_git_draft',
        'git_scoped_gitlab_draft', 'git_scoped_delegated_gitlab_draft') AND s.id IS NOT NULL)
        OR (req.kind IN ('git_scoped_creation_proposal', 'git_scoped_delegated_github_creation', 'git_scoped_delegated_git_creation',
            'git_scoped_gitlab_creation', 'git_scoped_delegated_gitlab_creation') AND s.id IS NULL));

-- name: BindDelegatedProposal :execrows
UPDATE execution_proposal_targets b SET delegated_job_id = q.job_id
FROM execution_requests req, active_pipeline_proposal_authorities a, queued_delegated_authorizations q
JOIN river_job j ON j.id = q.job_id
WHERE b.request_id = sqlc.arg('request_id')::uuid AND req.id = b.request_id
    AND req.state = 'pending'
    AND (a.organization_id, a.project_id, a.id) = (req.organization_id, b.project_id, b.authority_id)
    AND b.provider_digest = proposal_authority_digest(a)
    AND ((req.kind IN ('git_scoped_delegated_github_draft', 'git_scoped_delegated_git_draft', 'git_scoped_delegated_gitlab_draft')
            AND q.target_id = 'pipelines:' || b.pipeline_id::text AND j.args->>'creation_slug' IS NULL)
        OR (req.kind IN ('git_scoped_delegated_github_creation', 'git_scoped_delegated_git_creation', 'git_scoped_delegated_gitlab_creation')
            AND q.target_id = 'projects:' || b.project_id::text AND j.args->>'creation_slug' <> ''))
    AND q.job_id = sqlc.arg('job_id')::bigint AND b.delegated_job_id IS NULL
    AND q.organization_id = req.organization_id::text AND q.project_id = b.project_id::text
    AND q.principal_id = 'member:' || b.member_id::text
    AND q.operation_scope_key = sqlc.arg('operation_scope_key')::text
    AND j.kind = 'pipeline_git_publish_proposal' AND j.args->>'delegated' = 'true'
    AND ((req.kind IN ('git_scoped_delegated_github_draft', 'git_scoped_delegated_github_creation')
            AND j.queue = CASE WHEN b.pipeline_id IS NULL THEN 'pipeline_git_creation_delegated_v2' ELSE 'pipeline_git_delegated' END
            AND j.args #>> '{authority,authority_source}' = 'github_app_installation'
            AND encode(b.provider_digest, 'hex') = j.args #>> '{github_binding,authority_digest}')
        OR (req.kind IN ('git_scoped_delegated_git_draft', 'git_scoped_delegated_git_creation')
            AND j.queue = 'pipeline_git_branch_delegated_v2' AND a.authority_source = 'git_data_source_credential'
            AND a.publication_mode = 'repository_credential'
            AND j.args #>> '{authority,authority_source}' = a.authority_source
            AND j.args #>> '{authority,publication_mode}' = a.publication_mode
            AND j.args #>> '{authority,id}' = a.id::text
            AND j.args #>> '{authority,git_data_source_slug}' = a.git_data_source_slug
            AND j.args #>> '{authority,git_repository}' = a.git_repository
            AND j.args #>> '{authority,git_base_ref}' = 'refs/heads/' || a.git_base_branch
            AND j.args #>> '{authority,git_credential_slug}' = a.git_credential_slug
            AND (j.args #>> '{authority,git_credential_revision}')::timestamptz = a.git_credential_updated_at
            AND j.args #>> '{authority,git_configuration_hash}' = encode(sha256(convert_to(a.git_configuration::text, 'UTF8')), 'hex'))
        OR (req.kind IN ('git_scoped_delegated_gitlab_draft', 'git_scoped_delegated_gitlab_creation')
            AND j.queue = 'pipeline_gitlab_proposal_v1' AND gitlab_proposal_authority_matches(a, j.args->'authority')))
    AND q.request_digest = encode(sha256(convert_to(j.args::text, 'UTF8')), 'hex')
    AND j.args - ARRAY['delegated', 'member_slug', 'draft_spec_hash', 'github_binding'] = jsonb_strip_nulls(sqlc.arg('proposal_args')::jsonb);

-- name: ClaimedProposalAuthorization :one
SELECT claimed_proposal_authorization(sqlc.arg('request_id')::uuid,sqlc.arg('claim_token')::uuid)::jsonb AS facts;

-- name: BindDelegatedPipelineConnector :execrows
INSERT INTO execution_pipeline_connector_targets
    (request_id, job_id, run_id, source_id, config_digest, connection_revision, credential_id, credential_revision, read_only,
        github_installation_id, github_account_id, github_token_expires_at, gitlab_account_id, bigquery_account_id,
        completion_attempt, completion_attempted_at)
SELECT req.id, origin.job_id, run.id, source.id, sqlc.arg('config_digest')::text,
    source.connection_test_revision, credential.id, credential.updated_at, source.read_only,
    sqlc.narg('github_installation_id')::bigint, sqlc.narg('github_account_id')::bigint, sqlc.narg('github_token_expires_at')::timestamptz,
    sqlc.narg('gitlab_account_id')::text, sqlc.narg('bigquery_account_id')::text,
    sqlc.narg('completion_attempt')::integer, sqlc.narg('completion_attempted_at')::timestamptz
FROM execution_requests req
JOIN data_sources source ON (source.id, source.organization_id) = (req.data_source_id, req.organization_id)
JOIN credentials credential ON (credential.id, credential.organization_id) = (source.credential_id, req.organization_id)
LEFT JOIN credential_oauth_grants oauth ON oauth.credential_id = credential.id
CROSS JOIN pipeline_connector_origins_for_run(sqlc.arg('job_id')::bigint, NULL::bigint) origin
JOIN pipeline_runs run ON run.id = origin.run_id
JOIN projects project ON (project.id, project.organization_id) = (run.project_id, req.organization_id)
WHERE req.id = sqlc.arg('request_id')::uuid AND req.state = 'pending'
    AND ((req.kind IN ('delegated_pipeline_connector', 'delegated_pipeline_s3_preparation') AND source.type NOT IN ('github', 'gitlab', 'bigquery'))
        OR (req.kind = 'ftp_artifact_read' AND source.type = 'ftp' AND origin.related_kind = 'standing_completion'
            AND credential.kind = 'static_secret' AND credential.credential_type = 'ftp')
        OR (req.kind = 'delegated_pipeline_github_read' AND source.type = 'github'
            AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
            AND sqlc.narg('github_token_expires_at')::timestamptz > clock_timestamp()
            AND EXISTS (SELECT 1 FROM github_app_installations i JOIN github_app_repositories r ON
                (r.organization_id, r.installation_id) = (i.organization_id, i.id)
                WHERE i.organization_id = source.organization_id AND i.deleted_at IS NULL AND i.suspended_at IS NULL
                    AND i.installation_id = sqlc.narg('github_installation_id')::bigint
                    AND i.account_id = sqlc.narg('github_account_id')::bigint
                    AND r.removed_at IS NULL AND r.repository_id::text = source.config #>> '{repository,id}'
                    AND r.full_name = source.config #>> '{repository,full_name}'
                    AND 'https://github.com/' || r.full_name = source.config #>> '{repository,web_url}'))
        OR (req.kind = 'delegated_pipeline_gitlab_read' AND source.type = 'gitlab'
            AND credential.kind = 'oauth2_grant' AND oauth.provider = 'gitlab'
            AND oauth.access_token_expires_at > clock_timestamp()
            AND oauth.account->>'ID' ~ '^[1-9][0-9]*$' AND oauth.account->>'ID' = sqlc.narg('gitlab_account_id')::text
            AND oauth.scopes && ARRAY['read_api','api']::text[]
            AND oauth.scopes && ARRAY['read_repository','write_repository']::text[])
        OR (req.kind = 'delegated_pipeline_bigquery' AND source.type = 'bigquery'
            AND source.config->>'project_id' ~ '^[a-z0-9][a-z0-9-]*$'
            AND COALESCE(source.config->>'allow_private_hosts', 'false') = 'false'
            AND COALESCE(NULLIF(source.config->>'base_url',''), 'https://bigquery.googleapis.com') = 'https://bigquery.googleapis.com'
            AND COALESCE(NULLIF(source.config->>'token_url',''), 'https://oauth2.googleapis.com/token') = 'https://oauth2.googleapis.com/token'
            AND ((credential.kind = 'static_secret' AND credential.credential_type = 'bigquery' AND sqlc.narg('bigquery_account_id')::text IS NULL)
                OR (credential.kind = 'oauth2_grant' AND oauth.provider = 'bigquery'
                    AND btrim(oauth.account->>'ID') <> '' AND oauth.account->>'ID' = sqlc.narg('bigquery_account_id')::text
                    AND oauth.access_token_expires_at > clock_timestamp()
                    AND public.bigquery_grant_allows_mode(oauth.scopes, source.read_only)))))
    AND origin.organization_id = req.organization_id::text AND origin.project_id = run.project_id::text
    AND COALESCE(origin.related_kind IN ('standing_create', 'standing_update', 'standing_completion'), false) = sqlc.arg('standing_schedule')::boolean
    AND CASE WHEN origin.related_kind = 'standing_completion' THEN EXISTS (
        SELECT 1 FROM river_job job WHERE job.id = origin.job_id
            AND job.state = 'running' AND NOT (job.metadata ? 'cancel_attempted_at')
            AND (job.attempt, job.attempted_at) = (sqlc.narg('completion_attempt')::integer, sqlc.narg('completion_attempted_at')::timestamptz)
        FOR SHARE OF job
    ) ELSE sqlc.narg('completion_attempt')::integer IS NULL AND sqlc.narg('completion_attempted_at')::timestamptz IS NULL END
    AND run.status = 'running'
    AND source.slug = sqlc.arg('source_slug') AND source.type = sqlc.arg('source_type')
    AND source.is_active AND source.deleted_at IS NULL AND source.read_only = sqlc.arg('read_only')
    AND source.connection_test_revision = sqlc.arg('connection_revision')::bigint
    AND encode(sha256(convert_to(source.config::text, 'UTF8')), 'hex') = sqlc.arg('config_digest')::text
    AND credential.slug = sqlc.arg('credential_slug') AND credential.updated_at = sqlc.arg('credential_revision')::timestamptz
    AND credential.status = 'active' AND credential.revoked_at IS NULL;

-- name: ClaimedPipelineConnectorAuthorization :one
SELECT claimed_pipeline_connector_authorization(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid,
    sqlc.arg('job_id')::bigint, sqlc.arg('source_slug')::text, sqlc.arg('source_type')::text,
    sqlc.arg('config_digest')::text, sqlc.arg('credential_slug')::text, sqlc.arg('credential_revision')::timestamptz,
    sqlc.arg('read_only')::boolean, sqlc.arg('user_scope')::text, sqlc.arg('machine_scope')::text)::jsonb AS facts;

-- name: BindDelegatedSchema :execrows
INSERT INTO execution_schema_targets (request_id, job_id, standing_job_id, credential_updated_at, github_token_expires_at)
SELECT req.id, q.job_id, standing.job_id, c.updated_at, sqlc.narg('github_token_expires_at')::timestamptz
FROM execution_requests req
JOIN data_sources ds ON ds.id = req.scope_data_source_id AND ds.organization_id = req.organization_id
JOIN credentials c ON c.id = ds.credential_id AND c.organization_id = req.organization_id
LEFT JOIN credential_oauth_grants oauth ON oauth.credential_id = c.id
JOIN river_job job ON job.id = sqlc.arg('job_id')::bigint
LEFT JOIN queued_delegated_authorizations q ON q.job_id = job.id AND NOT sqlc.arg('standing_preflight')::boolean
LEFT JOIN owned_standing_preflight_schema_jobs standing ON standing.job_id = job.id AND sqlc.arg('standing_preflight')::boolean
WHERE req.id = sqlc.arg('request_id')::uuid AND req.state = 'pending'
    AND ((req.kind = 'delegated_schema_introspection' AND ds.type IN ('http', 'postgres'))
        OR (req.kind = 'delegated_mysql_schema_introspection' AND ds.type = 'mysql'
            AND job.args #>> '{provider,mysql}' = 'true')
        OR (req.kind = 'delegated_hubspot_schema_introspection' AND ds.type = 'hubspot'
            AND job.args #>> '{provider,hubspot}' = 'true')
        OR (req.kind = 'delegated_s3_schema_introspection' AND ds.type = 's3' AND c.kind = 'static_secret' AND c.credential_type = 's3'
            AND job.args #>> '{provider,s3}' = 'true')
        OR (req.kind = 'delegated_ftp_schema_introspection' AND ds.type = 'ftp' AND c.kind = 'static_secret' AND c.credential_type = 'ftp'
            AND job.args #>> '{provider,ftp}' = 'true')
        OR (req.kind = 'delegated_mongodb_schema_introspection' AND ds.type = 'mongodb' AND ds.is_active
            AND c.kind = 'static_secret' AND c.credential_type = 'mongodb'
            AND job.args #>> '{provider,mongodb}' = 'true')
        OR (req.kind = 'delegated_snowflake_schema_introspection' AND ds.type = 'snowflake' AND ds.is_active
            AND c.kind = 'static_secret' AND c.credential_type = 'snowflake'
            AND job.args #>> '{provider,snowflake}' = 'true')
        OR (req.kind = 'delegated_git_schema_introspection' AND ds.type = 'git' AND c.kind = 'static_secret' AND c.credential_type = 'git'
            AND btrim(ds.config->>'repo_url') ILIKE 'https://%' AND btrim(ds.config->>'default_branch') <> ''
            AND job.args #>> '{provider,git}' = 'true')
        OR (req.kind = 'delegated_git_ssh_schema_introspection' AND ds.type = 'git'
            AND c.kind = 'static_secret' AND c.credential_type = 'git'
            AND (btrim(ds.config->>'repo_url') ILIKE 'ssh://%' OR btrim(ds.config->>'repo_url') ~ '^[^/@[:space:]]+@[^/:[:space:]]+:') AND btrim(ds.config->>'default_branch') <> ''
            AND job.args #>> '{provider,git_ssh}' = 'true')
        OR (req.kind = 'delegated_github_schema_introspection' AND ds.type = 'github' AND ds.is_active
            AND c.kind = 'static_secret' AND c.credential_type = 'git'
            AND sqlc.narg('github_token_expires_at')::timestamptz > clock_timestamp()
            AND EXISTS (SELECT 1 FROM github_app_installations i JOIN github_app_repositories r ON
                (r.organization_id, r.installation_id) = (i.organization_id, i.id)
                WHERE i.organization_id = ds.organization_id AND i.deleted_at IS NULL AND i.suspended_at IS NULL
                    AND i.installation_id::text = job.args #>> '{provider,github,installation_id}'
                    AND i.account_id::text = job.args #>> '{provider,github,account_id}'
                    AND r.removed_at IS NULL AND r.repository_id::text = ds.config #>> '{repository,id}'
                    AND r.full_name = ds.config #>> '{repository,full_name}'
                    AND 'https://github.com/' || r.full_name = ds.config #>> '{repository,web_url}'))
        OR (req.kind = 'delegated_gitlab_schema_introspection' AND ds.type = 'gitlab' AND ds.is_active
            AND c.kind = 'oauth2_grant' AND oauth.provider = 'gitlab' AND oauth.access_token_expires_at > clock_timestamp()
            AND oauth.account->>'ID' ~ '^[1-9][0-9]*$'
            AND oauth.account->>'ID' = job.args #>> '{provider,gitlab_account_id}'
            AND oauth.scopes && ARRAY['read_api','api']::text[]
            AND oauth.scopes && ARRAY['read_repository','write_repository']::text[])
        OR (req.kind = 'delegated_workspace_schema_introspection' AND ds.type = 'google_workspace' AND ds.is_active
            AND c.kind = 'oauth2_grant' AND oauth.provider = 'google_workspace' AND oauth.access_token_expires_at > clock_timestamp()
            AND COALESCE(NULLIF(ds.config->>'access_mode', ''), 'selected_files') = 'selected_files'
            AND btrim(oauth.account->>'ID') <> '' AND oauth.account->>'ID' = job.args #>> '{provider,workspace_account_id}'
            AND oauth.scopes @> ARRAY['openid','https://www.googleapis.com/auth/drive.file']::text[]
            AND oauth.scopes && ARRAY['email','https://www.googleapis.com/auth/userinfo.email']::text[]
            AND oauth.scopes <@ ARRAY['openid','email','https://www.googleapis.com/auth/userinfo.email','profile',
                'https://www.googleapis.com/auth/userinfo.profile','https://www.googleapis.com/auth/drive.file']::text[])
        OR (req.kind = 'delegated_bigquery_schema_introspection' AND ds.type = 'bigquery' AND ds.is_active
            AND job.args #>> '{provider,bigquery}' = 'true'
            AND btrim(ds.config->>'project_id') <> '' AND btrim(ds.config->>'project_id') = ds.config->>'project_id'
            AND COALESCE(ds.config->>'allow_private_hosts', 'false') = 'false'
            AND COALESCE(NULLIF(ds.config->>'base_url',''), 'https://bigquery.googleapis.com') = 'https://bigquery.googleapis.com'
            AND COALESCE(NULLIF(ds.config->>'token_url',''), 'https://oauth2.googleapis.com/token') = 'https://oauth2.googleapis.com/token'
            AND ((c.kind = 'static_secret' AND c.credential_type = 'bigquery' AND COALESCE(job.args #>> '{provider,bigquery_account_id}', '') = '')
                OR (c.kind = 'oauth2_grant' AND oauth.provider = 'bigquery' AND oauth.access_token_expires_at > clock_timestamp()
                    AND btrim(oauth.account->>'ID') <> '' AND oauth.account->>'ID' = job.args #>> '{provider,bigquery_account_id}'
                    AND public.bigquery_grant_allows_mode(oauth.scopes, ds.read_only)))))
    AND (standing.organization_id = req.organization_id AND standing.data_source_id = ds.id
        OR (q.organization_id = req.organization_id::text AND q.target_id = 'datasources:' || ds.id::text
            AND job.kind = 'data_source_schema_import' AND job.queue = 'data_source_schema_import_delegated_v2'
            AND q.request_digest = encode(sha256(convert_to(job.args::text, 'UTF8')), 'hex')))
    AND ds.schema_import_status = 'importing' AND ds.schema_import_attempt_id = job.args->>'attempt_id'
    AND ds.type = sqlc.arg('source_type')::text AND ds.config = sqlc.arg('expected_config')::jsonb
    AND ds.connection_test_revision = (job.args #>> '{provider,connection_revision}')::bigint + CASE
        WHEN c.kind = 'oauth2_grant' AND c.updated_at <> (split_part(job.args #>> '{provider,credential_version}', '/', 2))::timestamptz
        THEN 1 ELSE 0 END
    AND encode(sha256(convert_to(ds.config::text, 'UTF8')), 'hex') = job.args #>> '{provider,config_digest}'
    AND c.slug = sqlc.arg('credential_slug')::text AND c.updated_at = sqlc.arg('credential_updated_at')::timestamptz
    AND c.slug = split_part(job.args #>> '{provider,credential_version}', '/', 1)
    AND c.status = 'active';

-- name: ClaimedSchemaAuthorization :one
SELECT claimed_schema_authorization(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid,
    sqlc.arg('user_scope')::text, sqlc.arg('machine_scope')::text)::jsonb AS facts;

-- name: ClaimedStandingSchemaAuthorization :one
-- A reviewed pin is a trigger update with its own consent scope.
SELECT COALESCE(
    public.claimed_standing_schema_authorization(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid,
        sqlc.arg('user_refresh_scope')::text, sqlc.arg('machine_refresh_scope')::text,
        sqlc.arg('user_create_scope')::text, sqlc.arg('user_update_scope')::text,
        sqlc.arg('machine_create_scope')::text, sqlc.arg('machine_update_scope')::text),
    public.claimed_standing_schema_authorization(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid,
        sqlc.arg('user_refresh_scope')::text, sqlc.arg('machine_refresh_scope')::text,
        sqlc.arg('user_create_scope')::text, sqlc.arg('user_reviewed_pin_scope')::text,
        sqlc.arg('machine_create_scope')::text, sqlc.arg('machine_reviewed_pin_scope')::text)
)::jsonb AS facts;

-- name: BindDelegatedSavedQuery :execrows
INSERT INTO execution_saved_query_targets (request_id, query_id, query_updated_at, query_digest, config_digest, connection_revision,
    credential_id, credential_updated_at, grant_id, credential_hash, issuer, audience, principal_id, operation_scope_key,
    github_installation_id, github_account_id, github_token_expires_at, gitlab_account_id, workspace_account_id, bigquery_account_id)
SELECT req.id, q.id, q.updated_at, sha256(convert_to(q.data::text, 'UTF8')), sha256(convert_to(ds.config::text, 'UTF8')),
    ds.connection_test_revision, c.id, c.updated_at, sqlc.arg('grant_id'), sqlc.arg('credential_hash'),
    sqlc.arg('issuer'), sqlc.arg('audience'), sqlc.arg('principal_id'), sqlc.arg('operation_scope_key'),
    sqlc.narg('github_installation_id')::bigint, sqlc.narg('github_account_id')::bigint, sqlc.narg('github_token_expires_at')::timestamptz,
    sqlc.narg('gitlab_account_id')::text, sqlc.narg('workspace_account_id')::text, sqlc.narg('bigquery_account_id')::text
FROM execution_requests req
JOIN data_sources ds ON ds.id = req.data_source_id AND ds.organization_id = req.organization_id
JOIN queries q ON q.data_source_id = ds.id AND q.slug = sqlc.arg('query_slug')::text
JOIN credentials c ON c.id = ds.credential_id AND c.organization_id = req.organization_id
LEFT JOIN credential_oauth_grants oauth ON oauth.credential_id = c.id
WHERE req.id = sqlc.arg('request_id')::uuid AND req.state = 'pending'
    AND ((req.kind = 'delegated_saved_query' AND ds.type = 'http')
        OR (req.kind = 'delegated_mysql_saved_query' AND ds.type = 'mysql')
        OR (req.kind = 'delegated_postgres_saved_query' AND ds.type = 'postgres')
        OR (req.kind = 'delegated_hubspot_saved_query' AND ds.type = 'hubspot')
        OR (req.kind = 'delegated_s3_saved_query' AND ds.type = 's3' AND c.kind = 'static_secret' AND c.credential_type = 's3')
        OR (req.kind = 'delegated_ftp_saved_query' AND ds.type = 'ftp' AND c.kind = 'static_secret' AND c.credential_type = 'ftp')
        OR (req.kind = 'delegated_mongodb_saved_query' AND ds.type = 'mongodb' AND c.kind = 'static_secret' AND c.credential_type = 'mongodb')
        OR (req.kind = 'delegated_snowflake_saved_query' AND ds.type = 'snowflake' AND c.kind = 'static_secret' AND c.credential_type = 'snowflake')
        OR (req.kind = 'delegated_git_saved_query' AND ds.type = 'git' AND c.kind = 'static_secret' AND c.credential_type = 'git'
            AND btrim(ds.config->>'repo_url') ILIKE 'https://%' AND btrim(ds.config->>'default_branch') <> '')
        OR (req.kind = 'delegated_git_ssh_saved_query' AND ds.type = 'git'
            AND c.kind = 'static_secret' AND c.credential_type = 'git'
            AND (btrim(ds.config->>'repo_url') ILIKE 'ssh://%' OR btrim(ds.config->>'repo_url') ~ '^[^/@[:space:]]+@[^/:[:space:]]+:') AND btrim(ds.config->>'default_branch') <> '')
        OR (req.kind = 'delegated_github_saved_query' AND ds.type = 'github'
            AND c.kind = 'static_secret' AND c.credential_type = 'git'
            AND sqlc.narg('github_token_expires_at')::timestamptz > clock_timestamp()
            AND EXISTS (SELECT 1 FROM github_app_installations i JOIN github_app_repositories r ON
                (r.organization_id, r.installation_id) = (i.organization_id, i.id)
                WHERE i.organization_id = ds.organization_id AND i.deleted_at IS NULL AND i.suspended_at IS NULL
                    AND i.installation_id = sqlc.narg('github_installation_id')::bigint
                    AND i.account_id = sqlc.narg('github_account_id')::bigint
                    AND r.removed_at IS NULL AND r.repository_id::text = ds.config #>> '{repository,id}'
                    AND r.full_name = ds.config #>> '{repository,full_name}'
                    AND 'https://github.com/' || r.full_name = ds.config #>> '{repository,web_url}'))
        OR (req.kind = 'delegated_gitlab_saved_query' AND ds.type = 'gitlab'
            AND c.kind = 'oauth2_grant' AND c.revoked_at IS NULL AND oauth.provider = 'gitlab'
            AND oauth.access_token_expires_at > clock_timestamp()
            AND oauth.account->>'ID' ~ '^[1-9][0-9]*$'
            AND oauth.account->>'ID' = sqlc.narg('gitlab_account_id')::text
            AND oauth.scopes && ARRAY['read_api','api']::text[]
            AND oauth.scopes && ARRAY['read_repository','write_repository']::text[])
        OR (req.kind = 'delegated_workspace_saved_query' AND ds.type = 'google_workspace'
            AND c.kind = 'oauth2_grant' AND c.revoked_at IS NULL AND oauth.provider = 'google_workspace'
            AND oauth.access_token_expires_at > clock_timestamp()
            AND COALESCE(NULLIF(ds.config->>'access_mode', ''), 'selected_files') = 'selected_files'
            AND btrim(oauth.account->>'ID') <> '' AND oauth.account->>'ID' = sqlc.narg('workspace_account_id')::text
            AND oauth.scopes @> ARRAY['openid','https://www.googleapis.com/auth/drive.file']::text[]
            AND oauth.scopes && ARRAY['email','https://www.googleapis.com/auth/userinfo.email']::text[]
            AND oauth.scopes <@ ARRAY['openid','email','https://www.googleapis.com/auth/userinfo.email','profile',
                'https://www.googleapis.com/auth/userinfo.profile','https://www.googleapis.com/auth/drive.file']::text[])
        OR (req.kind = 'delegated_bigquery_saved_query' AND ds.type = 'bigquery' AND c.revoked_at IS NULL
            AND ds.config->>'project_id' ~ '^[a-z0-9][a-z0-9-]*$'
            AND COALESCE(ds.config->>'allow_private_hosts', 'false') = 'false'
            AND COALESCE(NULLIF(ds.config->>'base_url',''), 'https://bigquery.googleapis.com') = 'https://bigquery.googleapis.com'
            AND COALESCE(NULLIF(ds.config->>'token_url',''), 'https://oauth2.googleapis.com/token') = 'https://oauth2.googleapis.com/token'
            AND ((c.kind = 'static_secret' AND c.credential_type = 'bigquery' AND sqlc.narg('bigquery_account_id')::text IS NULL)
                OR (c.kind = 'oauth2_grant' AND oauth.provider = 'bigquery' AND oauth.access_token_expires_at > clock_timestamp()
                    AND btrim(oauth.account->>'ID') <> '' AND oauth.account->>'ID' = sqlc.narg('bigquery_account_id')::text
                    AND public.bigquery_grant_allows_mode(oauth.scopes, ds.read_only))))
        OR (req.kind = 'delegated_stripe_saved_query' AND ds.type = 'stripe' AND ds.read_only))
    AND req.organization_id::text = sqlc.arg('organization_id')::text AND 'queries:' || q.id::text = sqlc.arg('target_id')::text
    AND ds.is_active AND ds.deleted_at IS NULL AND ds.config = sqlc.arg('expected_config')::jsonb
    AND ds.connection_test_revision = sqlc.arg('connection_revision')::bigint
    AND q.deleted_at IS NULL AND q.updated_at = sqlc.arg('query_updated_at')::timestamptz
    AND q.data->>'statement' = sqlc.arg('statement')::text
    AND c.slug = sqlc.arg('credential_slug')::text AND c.updated_at = sqlc.arg('credential_updated_at')::timestamptz
    AND c.status = 'active';

-- name: ClaimedSavedQueryAuthorization :one
SELECT claimed_saved_query_authorization(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid,
    sqlc.arg('user_scope')::text, sqlc.arg('machine_scope')::text)::jsonb AS facts;

-- name: CreateRoleGrant :one
WITH target AS (
    SELECT t.*, count(*) OVER () AS matches
    FROM authorization_target_locators t
    JOIN organizations o ON o.id = t.organization_id
    WHERE o.slug = sqlc.arg('org_slug') AND t.kind = sqlc.arg('target_kind')::text
      AND t.slug = sqlc.arg('target_slug')::text
      AND (t.kind <> 'roles' OR EXISTS (
          SELECT 1 FROM roles active WHERE active.id = t.id AND active.deleted_at IS NULL
      ))
      AND (sqlc.arg('project_slug')::text = '' OR t.project_slug = sqlc.arg('project_slug'))
      AND (sqlc.arg('environment_slug')::text = '' OR t.environment_slug = sqlc.arg('environment_slug'))
      AND (sqlc.arg('data_source_slug')::text = '' OR t.data_source_slug = sqlc.arg('data_source_slug'))
      AND (sqlc.arg('parent_slug')::text = '' OR t.parent_slug = sqlc.arg('parent_slug'))
), subject AS (
    SELECT m.organization_id, m.id AS member_id, NULL::bigint AS api_key_id
    FROM organization_members m JOIN users u ON u.id = m.user_id
    WHERE sqlc.arg('subject_kind')::text = 'member' AND u.slug = sqlc.arg('subject_slug')::text
      AND u.deleted_at IS NULL AND u.verified_at IS NOT NULL
    UNION ALL
    SELECT k.organization_id, NULL, k.id FROM api_keys k
    WHERE sqlc.arg('subject_kind')::text = 'api_key' AND k.slug = sqlc.arg('subject_slug')
      AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at > statement_timestamp())
)
INSERT INTO authorization_scoped_grants (organization_id, member_id, api_key_id, role_id, scope, target_kind, target_id)
SELECT t.organization_id, s.member_id, s.api_key_id, r.id, sqlc.arg('scope')::text, t.kind, t.id
FROM target t JOIN subject s ON s.organization_id = t.organization_id
JOIN roles r ON r.organization_id = t.organization_id AND r.slug = sqlc.arg('role_slug') AND r.deleted_at IS NULL
WHERE t.matches = 1
RETURNING slug;

-- name: ListRoleGrants :many
SELECT g.id, g.slug, g.scope, g.target_kind, r.slug AS role_slug,
       CASE WHEN g.member_id IS NULL THEN 'api_key' ELSE 'member' END::text AS subject_kind,
       COALESCE(u.slug, k.slug)::text AS subject_slug, COALESCE(t.slug, '')::text AS target_slug,
       CASE WHEN g.scope = 'resource' THEN COALESCE(t.project_slug, '') ELSE '' END::text AS project_slug,
       CASE WHEN g.scope = 'resource' THEN COALESCE(t.environment_slug, '') ELSE '' END::text AS environment_slug,
       COALESCE(t.data_source_slug, '')::text AS data_source_slug, COALESCE(t.parent_slug, '')::text AS parent_slug
FROM authorization_scoped_grants g
JOIN organizations o ON o.id = g.organization_id
JOIN roles r ON (r.organization_id, r.id) = (g.organization_id, g.role_id)
LEFT JOIN organization_members m ON (m.organization_id, m.id) = (g.organization_id, g.member_id)
LEFT JOIN users u ON u.id = m.user_id
LEFT JOIN api_keys k ON (k.organization_id, k.id) = (g.organization_id, g.api_key_id)
LEFT JOIN authorization_target_locators t ON (t.organization_id, t.kind, t.id) = (g.organization_id, g.target_kind, g.target_id)
WHERE o.slug = sqlc.arg('org_slug')
    AND (sqlc.arg('subject_kind')::text = ''
        OR (sqlc.arg('subject_kind') = 'member' AND g.member_id IS NOT NULL)
        OR (sqlc.arg('subject_kind') = 'api_key' AND g.api_key_id IS NOT NULL))
    AND (sqlc.arg('subject_slug')::text = '' OR COALESCE(u.slug, k.slug) = sqlc.arg('subject_slug'))
    AND (sqlc.narg('cursor_id')::bigint IS NULL
        OR (NOT sqlc.arg('backward')::boolean AND g.id > sqlc.narg('cursor_id'))
        OR (sqlc.arg('backward')::boolean AND g.id < sqlc.narg('cursor_id')))
ORDER BY
    CASE WHEN NOT sqlc.arg('backward')::boolean THEN g.id END ASC,
    CASE WHEN sqlc.arg('backward')::boolean THEN g.id END DESC
LIMIT sqlc.narg('page_limit')::bigint;

-- name: RevokeRoleGrant :one
DELETE FROM authorization_scoped_grants g USING organizations o, roles r
WHERE o.id = g.organization_id AND o.slug = sqlc.arg('org_slug') AND g.slug = sqlc.arg('grant_slug')
  AND (r.organization_id, r.id) = (g.organization_id, g.role_id)
RETURNING r.slug AS role_slug;

-- name: CreateMCPOAuthUserGrant :one
INSERT INTO mcp_oauth_grants (issuer, audience, client_id, user_id, member_id, authentication_version, expires_at,
    operation_scope_keys, instance_inventory)
SELECT sqlc.arg('issuer'), sqlc.arg('audience'), sqlc.arg('client_id'),
    CASE WHEN m.id IS NULL THEN u.id END, m.id, u.authentication_version,
    clock_timestamp() + sqlc.arg('lifetime_seconds')::integer * interval '1 second',
    COALESCE(sqlc.arg('operation_scope_keys')::text[], '{}'), sqlc.arg('instance_inventory')::boolean
FROM users u
LEFT JOIN organizations o ON o.slug = sqlc.arg('organization_slug')::text
LEFT JOIN organization_members m ON m.user_id = u.id AND m.organization_id = o.id
WHERE u.slug = sqlc.arg('user_slug')::text
    AND u.verified_at IS NOT NULL AND u.deleted_at IS NULL
    AND u.authentication_version = sqlc.arg('authentication_version')::bigint
    AND (sqlc.arg('organization_slug')::text = '' OR m.id IS NOT NULL)
    AND (NOT sqlc.arg('instance_inventory')::boolean OR
         (sqlc.arg('organization_slug')::text = '' AND u.role = 'super_admin'))
FOR SHARE OF u
RETURNING grant_id;

-- name: CreateMCPOAuthCredential :one
INSERT INTO mcp_oauth_credentials (credential_hash, grant_id, kind, redirect_uri, challenge, expires_at)
SELECT sqlc.arg('credential_hash'), g.grant_id, sqlc.arg('kind'), sqlc.arg('redirect_uri'),
    sqlc.arg('challenge'), LEAST(g.expires_at, clock_timestamp() + sqlc.arg('lifetime_seconds')::integer * interval '1 second')
FROM mcp_oauth_grants g
WHERE g.grant_id = sqlc.arg('grant_id') AND g.revoked_at IS NULL AND g.expires_at > clock_timestamp()
RETURNING expires_at;

-- name: LockMCPOAuthGrant :one
SELECT g.grant_id
FROM mcp_oauth_credentials c
JOIN mcp_oauth_grants g ON g.grant_id = c.grant_id
WHERE c.credential_hash = sqlc.arg('credential_hash') AND c.kind = sqlc.arg('kind')
    AND g.issuer = sqlc.arg('issuer') AND g.audience = sqlc.arg('audience')
    AND g.client_id = sqlc.arg('client_id') AND g.revoked_at IS NULL AND g.expires_at > clock_timestamp()
    AND (g.machine_client_id IS NOT NULL) = sqlc.arg('machine')::boolean
FOR UPDATE OF g;

-- name: LockMCPTenantGrantUse :one
WITH eligible AS MATERIALIZED (
    SELECT g.grant_id, g.member_id, g.machine_client_id, g.issuer, g.audience
    FROM mcp_oauth_grants g
    JOIN mcp_oauth_credentials t ON t.grant_id = g.grant_id
    WHERE g.grant_id = sqlc.arg('grant_id')::bigint
        AND g.issuer = sqlc.arg('issuer')::text AND g.audience = sqlc.arg('audience')::text
        AND g.revoked_at IS NULL AND g.expires_at > clock_timestamp()
        AND t.credential_hash = sqlc.arg('credential_hash')::text AND t.kind = 'access'
        AND t.expires_at > clock_timestamp()
), member_principal AS MATERIALIZED (
    SELECT e.grant_id, m.organization_id, m.id AS member_id, NULL::bigint AS api_key_id, m.role_id
    FROM eligible e JOIN organization_members m ON m.id = e.member_id
    JOIN users u ON u.id = m.user_id
    FOR SHARE OF u, m
), machine_principal AS MATERIALIZED (
    SELECT e.grant_id, k.organization_id, NULL::integer AS member_id, k.id AS api_key_id, k.role_id
    FROM eligible e JOIN mcp_oauth_machine_clients c
        ON (c.issuer, c.audience, c.client_id) = (e.issuer, e.audience, e.machine_client_id)
    JOIN api_keys k ON k.id = c.api_key_id
    FOR SHARE OF c, k
), principal AS MATERIALIZED (
    SELECT * FROM member_principal UNION ALL SELECT * FROM machine_principal
), scoped_roles AS MATERIALIZED (
    SELECT sg.role_id FROM principal p
    JOIN authorization_scoped_grants sg ON sg.organization_id = p.organization_id
        AND (sg.member_id = p.member_id OR sg.api_key_id = p.api_key_id)
    FOR SHARE OF sg
), locked_roles AS MATERIALIZED (
    SELECT r.id FROM roles r JOIN role_permissions rp ON rp.role_id = r.id
    WHERE r.id IN (SELECT role_id FROM principal UNION SELECT role_id FROM scoped_roles)
    ORDER BY r.id, rp.permission_id
    FOR SHARE OF r, rp
)
SELECT g.grant_id FROM principal p
JOIN mcp_oauth_grants g ON g.grant_id = p.grant_id
JOIN mcp_oauth_credentials t ON t.grant_id = g.grant_id AND t.credential_hash = sqlc.arg('credential_hash')::text
WHERE (SELECT count(*) FROM locked_roles) > 0
FOR SHARE OF g, t;

-- name: CheckActiveMCPOAuthGrant :one
SELECT g.grant_id FROM mcp_oauth_grants g
WHERE g.grant_id = sqlc.arg('grant_id') AND (
    EXISTS (SELECT 1 FROM active_mcp_oauth_user_grants u WHERE u.grant_id = g.grant_id) OR
    EXISTS (SELECT 1 FROM active_mcp_oauth_machine_grants m WHERE m.grant_id = g.grant_id)
);

-- name: ReadMCPOAuthCredential :one
SELECT redirect_uri, challenge, used_at IS NOT NULL AS used, expires_at > clock_timestamp() AS unexpired
FROM mcp_oauth_credentials WHERE credential_hash = sqlc.arg('credential_hash') AND grant_id = sqlc.arg('grant_id');

-- name: ConsumeMCPOAuthCredential :execrows
UPDATE mcp_oauth_credentials SET used_at = clock_timestamp()
WHERE credential_hash = sqlc.arg('credential_hash') AND grant_id = sqlc.arg('grant_id')
    AND kind IN ('code', 'refresh') AND used_at IS NULL AND expires_at > clock_timestamp();

-- name: AuthenticateMCPOAuthAccessToken :one
SELECT g.*
FROM mcp_oauth_credentials c
JOIN active_mcp_oauth_user_grants g ON g.grant_id = c.grant_id
WHERE c.credential_hash = sqlc.arg('credential_hash') AND c.kind = 'access'
    AND g.issuer = sqlc.arg('issuer') AND g.audience = sqlc.arg('audience')
    AND c.expires_at > clock_timestamp();

-- name: RevokeMCPOAuthGrant :exec
UPDATE mcp_oauth_grants SET revoked_at = clock_timestamp()
WHERE grant_id = sqlc.arg('grant_id') AND revoked_at IS NULL;

-- name: SaveQueuedDelegatedAuthorization :execrows
INSERT INTO queued_delegated_authorizations (
    job_id, cleanup_job_id, webhook_delivery_id, grant_id, credential_hash, issuer, audience, principal_id,
    organization_id, target_id, project_id, environment_id,
    additional_targets_digest, operation_scope_key, request_digest
) SELECT
    j.id, CASE WHEN delivery.id IS NULL THEN j.id END, delivery.id,
    sqlc.arg('grant_id'), sqlc.arg('credential_hash'),
    sqlc.arg('issuer'), sqlc.arg('audience'), sqlc.arg('principal_id'),
    sqlc.arg('organization_id'), sqlc.arg('target_id'), sqlc.arg('project_id'),
    sqlc.arg('environment_id'), sqlc.arg('additional_targets_digest'), sqlc.arg('operation_scope_key'),
    sqlc.arg('request_digest')
FROM river_job j
LEFT JOIN pipeline_webhook_deliveries delivery
    ON j.kind = 'pipeline_webhook_delivery' AND delivery.receiver_id = j.args->>'receiver_id'
    AND delivery.delivery_id = j.args->>'delivery_id' AND delivery.delegated_replay_job_id = j.id
WHERE j.id = sqlc.arg('job_id')::bigint AND j.args->>'delegated' = 'true'
    AND (j.kind <> 'pipeline_webhook_delivery' OR delivery.id IS NOT NULL)
    AND (j.kind <> 'project_git_cleanup' OR (
        j.queue = public.project_git_cleanup_job_queue(j.args)
        AND sqlc.arg('request_digest') = encode(sha256(convert_to(j.args::text, 'UTF8')), 'hex')
        AND EXISTS (
            SELECT 1 FROM projects p JOIN organizations org ON org.id = p.organization_id
            JOIN data_sources source ON source.id = p.pipeline_backend_data_source_id AND source.organization_id = org.id
            WHERE org.slug = j.args->>'organization_slug' AND org.id::text = sqlc.arg('organization_id')
                AND p.slug = j.args->>'project_slug' AND p.id::text = sqlc.arg('project_id')
                AND 'projects:' || p.id = sqlc.arg('target_id')
                AND source.slug = j.args->>'data_source_slug' AND source.id::text = j.args->>'source_id'
        )
    ))
ON CONFLICT (job_id) DO NOTHING;

-- name: SaveFreshQueuedDelegatedAuthorizations :execrows
WITH requested AS (
    SELECT args, count(*) AS matching_jobs
    FROM jsonb_array_elements(sqlc.arg('requests')::jsonb) AS payload(args)
    GROUP BY args
), inserted AS (
    SELECT job.id, job.args, count(*) OVER (PARTITION BY job.args) AS matching_jobs
    FROM river_job job
    WHERE job.id = ANY(sqlc.arg('job_ids')::bigint[])
        AND job.kind NOT IN ('pipeline_webhook_delivery', 'project_git_cleanup') AND job.args->>'delegated' = 'true'
)
INSERT INTO queued_delegated_authorizations (
    job_id, cleanup_job_id, grant_id, credential_hash, issuer, audience, principal_id,
    organization_id, target_id, project_id, environment_id,
    additional_targets_digest, operation_scope_key, request_digest
) SELECT
    j.id, j.id, sqlc.arg('grant_id'), sqlc.arg('credential_hash'),
    sqlc.arg('issuer'), sqlc.arg('audience'), sqlc.arg('principal_id'),
    sqlc.arg('organization_id'), sqlc.arg('target_id'), sqlc.arg('project_id'),
    sqlc.arg('environment_id'), '', sqlc.arg('operation_scope_key'),
    encode(sha256(convert_to(j.args::text, 'UTF8')), 'hex')
FROM inserted j JOIN requested r ON j.args = r.args AND j.matching_jobs = r.matching_jobs;

-- name: FindQueuedDelegatedAuthorization :one
SELECT * FROM queued_delegated_authorizations WHERE job_id = sqlc.arg('job_id');

-- name: ResolveQueuedDeletedProjectCleanupFacts :one
SELECT public.queued_deleted_project_git_cleanup_facts(sqlc.arg('job_id')::bigint,
    sqlc.arg('attempt')::integer, sqlc.arg('attempted_at')::timestamptz, sqlc.arg('org_slug')::text,
    sqlc.arg('project_slug')::text, sqlc.arg('user_slug')::text, sqlc.arg('key_slug')::text, sqlc.arg('operation_scope_key')::text)::jsonb AS facts;

-- name: ReserveProjectGitCleanupCredential :execrows
INSERT INTO execution_project_git_cleanup_targets (job_id, attempt, attempted_at, credential_updated_at, credential_preparation_reserved, gitlab_connection_revision)
SELECT job.id, job.attempt, job.attempted_at, sqlc.arg('credential_updated_at')::timestamptz, true, sqlc.narg('gitlab_connection_revision')::bigint
FROM river_job job
JOIN queued_delegated_authorizations binding ON binding.job_id = job.id AND binding.cleanup_job_id = job.id
WHERE job.id = sqlc.arg('job_id')::bigint
    AND (job.attempt, job.attempted_at) = (sqlc.arg('attempt')::integer, sqlc.arg('attempted_at')::timestamptz)
    AND job.kind = 'project_git_cleanup' AND job.queue = public.project_git_cleanup_job_queue(job.args) AND job.state = 'running'
    AND NOT (job.metadata ? 'cancel_attempted_at') AND job.args->>'delegated' = 'true'
    AND num_nonnulls(job.args #>> '{provider,github_installation_id}', job.args #>> '{provider,gitlab_account_id}') = 1
    AND binding.request_digest = encode(sha256(convert_to(job.args::text, 'UTF8')), 'hex')
ON CONFLICT (job_id) DO UPDATE SET
    request_id = NULL,
    attempt = EXCLUDED.attempt,
    attempted_at = EXCLUDED.attempted_at,
    credential_updated_at = EXCLUDED.credential_updated_at,
    github_token_expires_at = NULL,
    gitlab_token_expires_at = NULL,
    gitlab_connection_revision = EXCLUDED.gitlab_connection_revision,
    credential_preparation_reserved = true
WHERE execution_project_git_cleanup_targets.attempt < EXCLUDED.attempt
    AND execution_project_git_cleanup_targets.provider_access_started_at IS NULL;

-- name: FindProjectGitCleanupCredentialReservation :one
SELECT credential_updated_at, gitlab_connection_revision
FROM execution_project_git_cleanup_targets
WHERE (job_id, attempt, attempted_at) =
    (sqlc.arg('job_id')::bigint, sqlc.arg('attempt')::integer, sqlc.arg('attempted_at')::timestamptz)
    AND credential_preparation_reserved AND request_id IS NULL AND provider_access_started_at IS NULL;

-- name: FindPriorProjectGitCleanupGitLabCredential :one
SELECT credential_updated_at, gitlab_connection_revision
FROM execution_project_git_cleanup_targets
WHERE job_id = sqlc.arg('job_id')::bigint AND attempt < sqlc.arg('attempt')::integer
    AND gitlab_connection_revision IS NOT NULL AND provider_access_started_at IS NULL;

-- name: AdvanceProjectGitCleanupGitLabCredential :execrows
UPDATE execution_project_git_cleanup_targets
SET credential_updated_at = sqlc.arg('renewed_at')::timestamptz,
    gitlab_connection_revision = gitlab_connection_revision + 1
WHERE (job_id, attempt, attempted_at) =
    (sqlc.arg('job_id')::bigint, sqlc.arg('attempt')::integer, sqlc.arg('attempted_at')::timestamptz)
    AND credential_preparation_reserved AND request_id IS NULL AND provider_access_started_at IS NULL
    AND credential_updated_at = sqlc.arg('previous_at')::timestamptz
    AND gitlab_connection_revision = sqlc.arg('previous_connection_revision')::bigint
    AND sqlc.arg('renewed_at')::timestamptz > credential_updated_at;

-- name: BindDelegatedProjectGitCleanup :execrows
INSERT INTO execution_project_git_cleanup_targets (job_id, request_id, attempt, attempted_at, credential_updated_at, github_token_expires_at, gitlab_token_expires_at, gitlab_connection_revision)
SELECT job.id, req.id, job.attempt, job.attempted_at, credential.updated_at, sqlc.narg('github_token_expires_at')::timestamptz, sqlc.narg('gitlab_token_expires_at')::timestamptz,
    CASE WHEN sqlc.narg('gitlab_token_expires_at')::timestamptz IS NOT NULL THEN source.connection_test_revision END
FROM execution_requests req
JOIN river_job job ON job.id = sqlc.arg('job_id')::bigint
JOIN queued_delegated_authorizations binding ON binding.job_id = job.id AND binding.cleanup_job_id = job.id
JOIN organizations org ON org.id = req.organization_id AND org.id::text = binding.organization_id
JOIN data_sources source ON source.organization_id = org.id AND source.id::text = job.args->>'source_id'
JOIN credentials credential ON (credential.organization_id, credential.id) = (source.organization_id, source.credential_id)
WHERE req.id = sqlc.arg('request_id')::uuid AND req.kind = public.project_git_cleanup_request_kind(job.args) AND req.state = 'pending'
    AND job.args->>'organization_slug' = org.slug AND job.args = sqlc.arg('cleanup_args')::jsonb
    AND job.kind = 'project_git_cleanup' AND job.queue = public.project_git_cleanup_job_queue(job.args) AND job.args->>'delegated' = 'true'
    AND job.state = 'running' AND NOT (job.metadata ? 'cancel_attempted_at')
    AND (job.attempt, job.attempted_at) = (sqlc.arg('attempt')::integer, sqlc.arg('attempted_at')::timestamptz)
    AND binding.request_digest = encode(sha256(convert_to(job.args::text, 'UTF8')), 'hex')
    AND binding.additional_targets_digest <> '' AND source.slug = job.args->>'data_source_slug'
    AND source.type = job.args #>> '{provider,provider}'
    AND CASE WHEN job.args #>> '{provider,gitlab_account_id}' IS NOT NULL THEN
            source.type = 'gitlab' AND credential.kind = 'oauth2_grant'
            AND sqlc.narg('github_token_expires_at')::timestamptz IS NULL
            AND public.project_git_cleanup_gitlab_lease_matches(
                source.config, org.id, source.organization_gitlab_connection_id, credential.id, job.args->'provider', sqlc.narg('gitlab_token_expires_at')::timestamptz)
        ELSE credential.kind = 'static_secret' AND credential.credential_type = 'git'
            AND sqlc.narg('gitlab_token_expires_at')::timestamptz IS NULL
            AND public.project_git_cleanup_provider_matches(source.type::text, source.config, org.id, job.args->'provider')
            AND CASE WHEN job.args #>> '{provider,github_installation_id}' IS NULL
                THEN sqlc.narg('github_token_expires_at')::timestamptz IS NULL ELSE sqlc.narg('github_token_expires_at')::timestamptz > clock_timestamp() END
        END
    AND (num_nonnulls(sqlc.narg('github_token_expires_at')::timestamptz, sqlc.narg('gitlab_token_expires_at')::timestamptz) = 0
        OR EXISTS (SELECT 1 FROM execution_project_git_cleanup_targets reservation
            WHERE (reservation.job_id, reservation.attempt, reservation.attempted_at) = (job.id, job.attempt, job.attempted_at)
                AND reservation.credential_preparation_reserved AND reservation.request_id IS NULL
                AND reservation.provider_access_started_at IS NULL
                AND (sqlc.narg('gitlab_token_expires_at')::timestamptz IS NULL
                    OR (reservation.gitlab_connection_revision, reservation.credential_updated_at) =
                       (source.connection_test_revision, credential.updated_at))))
    AND source.deleted_at IS NULL AND source.is_active AND NOT source.read_only
    AND (sqlc.narg('gitlab_token_expires_at')::timestamptz IS NOT NULL
        OR source.connection_test_revision::text = job.args->>'connection_revision')
    AND encode(sha256(convert_to(source.config::text, 'UTF8')), 'hex') = job.args #>> '{provider,config_digest}'
    AND credential.id::text = job.args->>'credential_id' AND credential.updated_at = sqlc.arg('credential_updated_at')::timestamptz
    AND credential.slug = sqlc.arg('credential_slug')::text
    AND credential.slug = split_part(job.args #>> '{provider,credential_version}', '/', 1)
    AND credential.status = 'active' AND credential.revoked_at IS NULL
    AND binding.project_id <> '' AND binding.target_id = 'projects:' || binding.project_id AND binding.environment_id = ''
    AND NOT EXISTS (SELECT 1 FROM projects p WHERE p.organization_id = org.id
        AND (p.id::text = binding.project_id OR p.slug = job.args->>'project_slug'))
ON CONFLICT (job_id) DO UPDATE SET
    request_id = EXCLUDED.request_id,
    attempt = EXCLUDED.attempt,
    attempted_at = EXCLUDED.attempted_at,
    credential_updated_at = EXCLUDED.credential_updated_at,
    github_token_expires_at = EXCLUDED.github_token_expires_at,
    gitlab_token_expires_at = EXCLUDED.gitlab_token_expires_at,
    gitlab_connection_revision = EXCLUDED.gitlab_connection_revision,
    credential_preparation_reserved = false
WHERE execution_project_git_cleanup_targets.provider_access_started_at IS NULL AND (
    execution_project_git_cleanup_targets.attempt < EXCLUDED.attempt OR
    ((execution_project_git_cleanup_targets.attempt, execution_project_git_cleanup_targets.attempted_at) = (EXCLUDED.attempt, EXCLUDED.attempted_at)
        AND execution_project_git_cleanup_targets.credential_preparation_reserved
        AND execution_project_git_cleanup_targets.request_id IS NULL
        AND num_nonnulls(EXCLUDED.github_token_expires_at, EXCLUDED.gitlab_token_expires_at) = 1)
);

-- name: ClaimedProjectGitCleanupAuthorization :one
SELECT public.claimed_project_git_cleanup_authorization(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid,
    sqlc.arg('job_id')::bigint, sqlc.arg('attempt')::integer, sqlc.arg('attempted_at')::timestamptz,
    sqlc.arg('cleanup_args')::jsonb, sqlc.arg('user_scope')::text, sqlc.arg('machine_scope')::text)::jsonb AS facts;

-- name: NormalizeQueuedDelegatedRequest :one
SELECT sqlc.arg('queued_request')::jsonb::text AS normalized;

-- name: FindPipelineProposalRefreshBinding :one
SELECT repository_binding::text, config_digest::text, credential_slug::varchar, credential_updated_at::timestamptz,
    provider::text, repository_id::text, github_account_id::bigint, github_installation_id::bigint, github_repository_name::text
FROM pipeline_proposal_refresh_bindings
WHERE organization_slug = sqlc.arg('org_slug') AND project_slug = sqlc.arg('project_slug')
    AND source_slug = sqlc.arg('data_source_slug');

-- name: BindDelegatedProposalRefresh :execrows
INSERT INTO execution_proposal_refresh_targets (request_id, job_id, credential_updated_at)
SELECT req.id, job.id, binding.credential_updated_at
FROM execution_requests req
JOIN river_job job ON job.id = sqlc.arg('job_id')::bigint
JOIN queued_delegated_authorizations q ON q.job_id = job.id
JOIN pipeline_proposal_refresh_bindings binding ON binding.organization_id = req.organization_id
    AND binding.project_slug = job.args->>'project_slug' AND binding.source_slug = job.args->>'data_source_slug'
JOIN users u ON u.id = req.initiating_user_id AND u.slug = job.args->>'member_slug'
WHERE req.id = sqlc.arg('request_id')::uuid AND req.kind = 'git_delegated_proposal_refresh'
    AND job.kind = 'pipeline_git_refresh_proposal' AND job.queue = 'pipeline_git_refresh_delegated_v2'
    AND q.request_digest = encode(sha256(convert_to(job.args::text, 'UTF8')), 'hex')
    AND job.args = sqlc.arg('queued_args')::jsonb
    AND binding.organization_slug = job.args->>'organization_slug' AND binding.repository_binding = job.args->>'repository_binding'
    AND binding.credential_slug = split_part(job.args->>'credential_version', '/', 1)
    AND binding.config_digest = sqlc.arg('config_digest')::text AND binding.provider = sqlc.arg('provider')::text
    AND binding.credential_slug = sqlc.arg('credential_slug')::text AND binding.credential_updated_at = sqlc.arg('credential_updated_at')::timestamptz;

-- name: ClaimedProposalRefreshAuthorization :one
SELECT public.claimed_proposal_refresh_authorization(
    sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid, sqlc.arg('operation_scope')::text
)::jsonb AS facts;

-- name: CanSelectMCPOAuthInstanceInventory :one
SELECT EXISTS (
    SELECT 1 FROM users u
    WHERE u.slug = sqlc.arg('user_slug') AND u.authentication_version = sqlc.arg('authentication_version')::bigint
        AND u.role = 'super_admin' AND u.verified_at IS NOT NULL AND u.deleted_at IS NULL
) AS allowed;

-- name: ListMCPOAuthUserClients :many
SELECT DISTINCT a.client_id COLLATE "C" AS client_id
FROM active_mcp_oauth_user_grants a
JOIN mcp_oauth_grants g ON g.grant_id = a.grant_id
WHERE a.issuer = sqlc.arg('issuer') AND a.audience = sqlc.arg('audience')
    AND a.user_slug = sqlc.arg('user_slug') AND a.organization_slug = sqlc.arg('organization_slug')
    AND a.instance_inventory = sqlc.arg('instance_inventory')::boolean
    AND g.authentication_version = sqlc.arg('authentication_version')::bigint
    AND a.client_id COLLATE "C" > sqlc.arg('after_client_id')::text COLLATE "C"
    AND EXISTS (
        SELECT 1 FROM mcp_oauth_credentials c
        WHERE c.grant_id = g.grant_id AND c.kind IN ('code', 'refresh')
            AND c.used_at IS NULL AND c.expires_at > clock_timestamp()
    )
ORDER BY client_id
LIMIT sqlc.arg('row_limit')::integer;

-- name: LockMCPOAuthBrowserUser :one
SELECT u.id FROM users u
WHERE u.slug = sqlc.arg('user_slug') AND u.authentication_version = sqlc.arg('authentication_version')::bigint
    AND u.verified_at IS NOT NULL AND u.deleted_at IS NULL
FOR SHARE;

-- name: DisconnectMCPOAuthUserClient :exec
UPDATE mcp_oauth_grants g SET revoked_at = clock_timestamp()
FROM active_mcp_oauth_user_grants a
WHERE g.grant_id = a.grant_id AND g.revoked_at IS NULL
    AND a.issuer = sqlc.arg('issuer') AND a.audience = sqlc.arg('audience') AND a.client_id = sqlc.arg('client_id')
    AND a.user_slug = sqlc.arg('user_slug') AND a.organization_slug = sqlc.arg('organization_slug')
    AND a.instance_inventory = sqlc.arg('instance_inventory')::boolean;

-- name: RegisterMCPOAuthMachineClient :one
INSERT INTO mcp_oauth_machine_clients (issuer, audience, client_id, client_secret_hash, api_key_id, api_key_token_hash, expires_at, operation_scope_keys)
SELECT sqlc.arg('issuer'), sqlc.arg('audience'), sqlc.arg('client_id'), sqlc.arg('client_secret_hash'),
    k.id, k.token_hash, LEAST(k.expires_at, clock_timestamp() + sqlc.arg('lifetime_seconds')::integer * interval '1 second'),
    COALESCE(sqlc.arg('operation_scope_keys')::text[], '{}')
FROM api_keys k JOIN organizations o ON o.id = k.organization_id
JOIN roles r ON r.id = k.role_id AND r.organization_id = k.organization_id
WHERE o.slug = sqlc.arg('organization_slug') AND k.slug = sqlc.arg('api_key_slug')
    AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at > clock_timestamp())
    AND r.deleted_at IS NULL
RETURNING expires_at;

-- name: ReadMCPOAuthMachineClientSecretHash :one
SELECT client_secret_hash FROM active_mcp_oauth_machine_clients
WHERE issuer = sqlc.arg('issuer') AND audience = sqlc.arg('audience') AND client_id = sqlc.arg('client_id');

-- name: CreateMCPOAuthMachineGrant :one
INSERT INTO mcp_oauth_grants (issuer, audience, client_id, machine_client_id, expires_at, operation_scope_keys)
SELECT c.issuer, c.audience, c.client_id, c.client_id,
    LEAST(c.expires_at, clock_timestamp() + sqlc.arg('lifetime_seconds')::integer * interval '1 second'), c.operation_scope_keys
FROM active_mcp_oauth_machine_clients c
WHERE c.issuer = sqlc.arg('issuer') AND c.audience = sqlc.arg('audience') AND c.client_id = sqlc.arg('client_id')
RETURNING grant_id;

-- name: AuthenticateMCPOAuthMachineAccessToken :one
SELECT g.*
FROM mcp_oauth_credentials c
JOIN active_mcp_oauth_machine_grants g ON g.grant_id = c.grant_id
WHERE c.credential_hash = sqlc.arg('credential_hash') AND c.kind = 'access'
    AND g.issuer = sqlc.arg('issuer') AND g.audience = sqlc.arg('audience')
    AND g.organization_slug = sqlc.arg('organization_slug') AND c.expires_at > clock_timestamp();

-- name: ResolveMCPOAuthMachineAccessToken :one
SELECT g.*
FROM mcp_oauth_credentials c
JOIN active_mcp_oauth_machine_grants g ON g.grant_id = c.grant_id
WHERE c.credential_hash = sqlc.arg('credential_hash') AND c.kind = 'access'
    AND g.issuer = sqlc.arg('issuer') AND g.audience = sqlc.arg('audience')
    AND c.expires_at > clock_timestamp();

-- name: DisconnectMCPOAuthMachineClient :execrows
UPDATE mcp_oauth_machine_clients c SET revoked_at = COALESCE(c.revoked_at, clock_timestamp())
FROM api_keys k JOIN organizations o ON o.id = k.organization_id
WHERE k.id = c.api_key_id AND o.slug = sqlc.arg('organization_slug') AND k.slug = sqlc.arg('api_key_slug')
    AND c.issuer = sqlc.arg('issuer') AND c.audience = sqlc.arg('audience') AND c.client_id = sqlc.arg('client_id');

-- name: CheckMCPOAuthMachineAdminSession :one
SELECT u.id FROM users u
JOIN organization_members m ON m.user_id = u.id
JOIN organizations o ON o.id = m.organization_id
WHERE u.slug = sqlc.arg('user_slug') AND o.slug = sqlc.arg('organization_slug')
    AND u.authentication_version = sqlc.arg('authentication_version')
    AND u.verified_at IS NOT NULL AND u.deleted_at IS NULL
FOR SHARE OF u, m;

-- name: CreateMCPOAuthPendingConsent :exec
INSERT INTO mcp_oauth_pending_consents (nonce_hash, grant_id, session_hash, redirect_uri, challenge, client_state, expires_at)
VALUES (sqlc.arg('nonce_hash'), sqlc.arg('grant_id'), sqlc.arg('session_hash'),
    sqlc.arg('redirect_uri'), sqlc.arg('challenge'), sqlc.arg('client_state'),
    clock_timestamp() + sqlc.arg('lifetime_seconds')::integer * interval '1 second');

-- name: ConsumeMCPOAuthPendingConsent :one
WITH eligible AS MATERIALIZED (
    SELECT p.nonce_hash
    FROM mcp_oauth_pending_consents p
    JOIN active_mcp_oauth_user_grants a ON a.grant_id = p.grant_id
    JOIN mcp_oauth_grants g ON g.grant_id = a.grant_id
    WHERE p.nonce_hash = sqlc.arg('nonce_hash') AND p.session_hash = sqlc.arg('session_hash')
        AND p.expires_at > clock_timestamp()
        AND a.issuer = sqlc.arg('issuer') AND a.audience = sqlc.arg('audience')
        AND a.user_slug = sqlc.arg('user_slug') AND a.organization_slug = sqlc.arg('organization_slug')
        AND a.instance_inventory = sqlc.arg('instance_inventory')::boolean
        AND g.authentication_version = sqlc.arg('authentication_version')::bigint
        AND g.revoked_at IS NULL AND g.expires_at > clock_timestamp()
    FOR UPDATE OF g
)
DELETE FROM mcp_oauth_pending_consents p
USING eligible
WHERE p.nonce_hash = eligible.nonce_hash AND p.expires_at > clock_timestamp()
RETURNING p.grant_id, p.redirect_uri, p.challenge, p.client_state;

-- name: NarrowMCPOAuthUserGrantScopes :execrows
UPDATE mcp_oauth_grants g SET operation_scope_keys = ARRAY(
    SELECT key FROM unnest(g.operation_scope_keys) WITH ORDINALITY AS existing(key, position)
    WHERE key = ANY(sqlc.arg('allowed_scope_keys')::text[])
    ORDER BY position
)
WHERE g.grant_id = sqlc.arg('grant_id') AND g.machine_client_id IS NULL
    AND g.revoked_at IS NULL AND g.expires_at > clock_timestamp();

-- name: DeleteExpiredMCPOAuthMachineClients :execrows
DELETE FROM mcp_oauth_machine_clients WHERE expires_at <= statement_timestamp();

-- name: DeleteInactiveMCPOAuthGrants :execrows
DELETE FROM mcp_oauth_grants WHERE expires_at <= statement_timestamp() OR revoked_at IS NOT NULL;

-- name: CreatePipelineReconciliationReport :one
WITH saved AS (
    INSERT INTO pipeline_reconciliation_reports (id, organization_id, project_id, grant_id, encrypted_access, size_bytes, sha256, expires_at)
    SELECT sqlc.arg('report_id')::uuid, org.id, project.id, grant_row.grant_id, sqlc.arg('encrypted_access'),
        sqlc.arg('size_bytes'), sqlc.arg('sha256'), LEAST(grant_row.expires_at, statement_timestamp() + interval '1 hour')
    FROM organizations org
    JOIN projects project ON project.organization_id = org.id AND project.slug = sqlc.arg('project_slug')
    JOIN mcp_oauth_grants grant_row ON grant_row.grant_id = sqlc.arg('grant_id')
    WHERE org.slug = sqlc.arg('org_slug')
        AND cardinality(sqlc.arg('encrypted_chunks')::bytea[]) > 0
        AND (EXISTS (SELECT 1 FROM active_mcp_oauth_user_grants active WHERE active.grant_id = grant_row.grant_id AND active.organization_slug = org.slug)
            OR EXISTS (SELECT 1 FROM active_mcp_oauth_machine_grants active WHERE active.grant_id = grant_row.grant_id AND active.organization_slug = org.slug))
    RETURNING id, expires_at
), chunks AS (
    INSERT INTO pipeline_reconciliation_report_chunks (report_id, sequence, ciphertext)
    SELECT saved.id, (chunk.position - 1)::integer, chunk.body
    FROM saved CROSS JOIN unnest(sqlc.arg('encrypted_chunks')::bytea[]) WITH ORDINALITY AS chunk(body, position)
)
SELECT expires_at FROM saved;

-- name: ReadPipelineReconciliationReportChunk :one
SELECT report.encrypted_access, report.size_bytes, report.sha256, report.expires_at, chunk.ciphertext
FROM pipeline_reconciliation_reports report
JOIN pipeline_reconciliation_report_chunks chunk ON chunk.report_id = report.id AND chunk.sequence = sqlc.arg('sequence')
JOIN projects project ON (project.organization_id, project.id) = (report.organization_id, report.project_id)
JOIN organizations org ON org.id = report.organization_id
WHERE report.id = sqlc.arg('report_id')::uuid AND report.grant_id = sqlc.arg('grant_id')
    AND org.slug = sqlc.arg('org_slug') AND project.slug = sqlc.arg('project_slug')
    AND report.expires_at > statement_timestamp()
    AND (EXISTS (SELECT 1 FROM active_mcp_oauth_user_grants active WHERE active.grant_id = report.grant_id AND active.organization_slug = org.slug)
         OR EXISTS (SELECT 1 FROM active_mcp_oauth_machine_grants active WHERE active.grant_id = report.grant_id AND active.organization_slug = org.slug));

-- name: DeleteExpiredMCPOAuthTransientRecords :one
WITH consent AS (
    DELETE FROM mcp_oauth_pending_consents WHERE expires_at <= statement_timestamp() RETURNING 1
), unused_codes AS (
    -- Used codes and refresh tokens still detect reuse while their grant is live.
    -- Access and refresh tokens of live grants can still be presented for revocation.
    DELETE FROM mcp_oauth_credentials
    WHERE kind = 'code' AND used_at IS NULL AND expires_at <= statement_timestamp()
    RETURNING 1
), reconciliation_reports AS (
    DELETE FROM pipeline_reconciliation_reports WHERE expires_at <= statement_timestamp()
)
SELECT ((SELECT count(*) FROM consent) + (SELECT count(*) FROM unused_codes))::bigint;

-- name: EnsurePipelineExecutionControl :exec
INSERT INTO pipeline_execution_controls (project_id, project_environment_id, pipeline_slug)
SELECT p.id, pe.id, ps.slug
FROM organizations o
JOIN projects p ON p.organization_id = o.id
JOIN project_environments pe ON pe.project_id = p.id AND pe.deleted_at IS NULL
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id AND e.deleted_at IS NULL
JOIN pipeline_specs ps ON ps.project_id = p.id AND ps.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND ps.slug = sqlc.arg('pipeline_slug')
ON CONFLICT DO NOTHING;

-- name: SetPipelineExecutionControl :execrows
UPDATE pipeline_execution_controls ctl
SET paused = sqlc.arg('paused')::boolean, revision = ctl.revision + 1,
    changed_at = clock_timestamp(), changed_by_type = sqlc.arg('actor_type'),
    pause_snapshot = CASE WHEN sqlc.arg('paused')::boolean THEN pg_current_snapshot() END,
    changed_by_slug = sqlc.narg('actor_slug')
FROM organizations o
JOIN projects p ON p.organization_id = o.id
JOIN project_environments pe ON pe.project_id = p.id AND pe.deleted_at IS NULL
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id AND e.deleted_at IS NULL
JOIN pipeline_specs ps ON ps.project_id = p.id AND ps.deleted_at IS NULL
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
    AND e.slug = sqlc.arg('environment_slug') AND ps.slug = sqlc.arg('pipeline_slug')
    AND ctl.project_environment_id = pe.id AND ctl.pipeline_slug = ps.slug
    AND ctl.revision = sqlc.arg('expected_revision') AND ctl.paused <> sqlc.arg('paused')::boolean;

-- name: InspectPipelineExecutionControl :one
WITH scope AS (
    SELECT pe.id AS environment_id, ps.slug AS pipeline_slug
    FROM organizations o
    JOIN projects p ON p.organization_id = o.id
    JOIN project_environments pe ON pe.project_id = p.id AND pe.deleted_at IS NULL
    JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id AND e.deleted_at IS NULL
    JOIN pipeline_specs ps ON ps.project_id = p.id AND ps.deleted_at IS NULL
    WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug') AND ps.slug = sqlc.arg('pipeline_slug')
), target AS (
    SELECT scope.*, COALESCE(ctl.paused, false)::boolean AS paused,
        COALESCE(ctl.revision, 0)::bigint AS revision, ctl.changed_at, ctl.changed_by_type, ctl.changed_by_slug, ctl.pause_snapshot
    FROM scope
    LEFT JOIN pipeline_execution_controls ctl
        ON ctl.project_environment_id = scope.environment_id AND ctl.pipeline_slug = scope.pipeline_slug
), attempts AS (
    SELECT pr.id, pr.run_slug, pr.source_type, pr.status, pr.started_at, pr.ended_at, pr.worker_job_id,
        pr.timeline, COALESCE(NULLIF(pr.timeline->>'sink_replay_identity', ''), pr.replay_of_run_slug, pr.run_slug) AS effect_identity,
        CASE WHEN pr.status = 'queued' THEN 'queued' WHEN pr.status = 'running' THEN 'active' ELSE 'finished' END AS phase
    FROM target t
    JOIN pipeline_runs pr ON pr.project_environment_id = t.environment_id AND pr.pipeline_slug = t.pipeline_slug
    WHERE pr.status IN ('queued', 'running') OR (t.paused AND pr.finished_xid >= pg_snapshot_xmin(t.pause_snapshot)
        AND NOT pg_visible_in_snapshot(pr.finished_xid, t.pause_snapshot))
), evidence AS (
    SELECT a.*,
        CASE WHEN a.phase = 'queued' THEN false ELSE
            COALESCE(a.timeline->'failure'->'outcome_uncertain' = 'true'::jsonb, false)
                OR EXISTS (SELECT 1 FROM pipeline_sink_effects se
                    WHERE se.project_environment_id = t.environment_id AND se.run_slug = a.effect_identity
                        AND se.state = 'in_progress')
        END AS outcome_uncertain
    FROM attempts a CROSS JOIN target t
), counts AS (
    SELECT count(*) FILTER (WHERE phase = 'queued') AS queued_count,
        count(*) FILTER (WHERE phase = 'active') AS active_count,
        count(*) FILTER (WHERE phase = 'finished') AS finished_count,
        count(*) FILTER (WHERE outcome_uncertain) AS uncertain_count
    FROM evidence
), visible AS (
    SELECT a.*, row_number() OVER (PARTITION BY phase ORDER BY outcome_uncertain DESC, started_at DESC, id DESC) AS position
    FROM evidence a
)
SELECT t.paused, t.revision, t.changed_at, t.changed_by_type, t.changed_by_slug,
    c.queued_count, c.active_count, c.finished_count, c.uncertain_count,
    COALESCE((
        SELECT jsonb_agg(jsonb_build_object(
            'run_slug', a.run_slug, 'source_type', a.source_type,
            'phase', a.phase, 'status', a.status, 'started_at', a.started_at,
            'ended_at', a.ended_at, 'last_observed_at', a.timeline->'worker_observed_at',
            'has_worker_job', a.worker_job_id IS NOT NULL,
            'outcome_uncertain', a.outcome_uncertain,
            'known_completed_write', a.phase <> 'queued' AND EXISTS (SELECT 1 FROM pipeline_sink_effects se
                WHERE se.project_environment_id = t.environment_id AND se.run_slug = a.effect_identity
                    AND se.state = 'succeeded')
        ) ORDER BY array_position(ARRAY['active', 'queued', 'finished'], a.phase), a.position)
        FROM visible a WHERE a.position <= 50
    ), '[]'::jsonb)::jsonb AS attempts
FROM target t CROSS JOIN counts c;

-- name: MarkFTPArtifactSubmitted :one
SELECT public.mark_ftp_artifact_submitted(
    sqlc.arg(delivery_id)::uuid, sqlc.arg(request_id)::uuid,
    sqlc.arg(org_slug)::text, sqlc.arg(source_slug)::text, sqlc.arg(project_environment_id)::bigint,
    sqlc.arg(submission_token)::uuid
)::boolean;

-- name: SpendFTPArtifactPermit :one
SELECT public.spend_ftp_artifact_permit(
    sqlc.arg(delivery_id)::uuid, sqlc.arg(request_id)::uuid, sqlc.arg(claim)::uuid,
    sqlc.arg(org_slug)::text, sqlc.arg(source_slug)::text, sqlc.arg(expected_config)::jsonb,
    sqlc.arg(config_digest)::text, sqlc.arg(credential_slug)::text, sqlc.arg(credential_revision)::timestamptz,
    sqlc.arg(statement)::jsonb, sqlc.arg(target)::text, sqlc.arg(staging)::text, sqlc.arg(size_bytes)::bigint, sqlc.arg(sha256)::text
)::boolean;

-- name: ConfirmFTPArtifactDelivery :one
SELECT public.confirm_ftp_artifact_delivery(
    sqlc.arg(delivery_id)::uuid, sqlc.arg(request_id)::uuid,
    sqlc.arg(org_slug)::text, sqlc.arg(project_environment_id)::bigint
)::boolean;

-- name: FTPArtifactSubmissionToken :one
SELECT COALESCE((
    SELECT d.submission_token FROM pipeline_artifact_deliveries AS d
    JOIN organizations AS org ON org.id = d.organization_id
    JOIN data_sources AS source ON source.id = d.data_source_id AND source.organization_id = org.id
    WHERE d.id = sqlc.arg(delivery_id)::uuid AND d.publish_request_id = sqlc.arg(request_id)::uuid
      AND org.slug = sqlc.arg(org_slug)::text AND source.slug = sqlc.arg(source_slug)::text AND d.submitted_at IS NOT NULL
      AND d.project_environment_id = sqlc.arg(project_environment_id)::bigint
), '00000000-0000-0000-0000-000000000000'::uuid)::uuid;

-- name: CheckFTPArtifactRead :one
SELECT public.check_ftp_artifact_read(
    sqlc.arg(request_id)::uuid, sqlc.arg(claim)::uuid, sqlc.arg(receipt_id)::uuid, sqlc.arg(project_environment_id)::bigint,
    sqlc.arg(query_id)::bigint, sqlc.arg(query_updated_at)::timestamptz, sqlc.arg(statement)::jsonb,
    sqlc.arg(config_digest)::text, sqlc.arg(target)::text, sqlc.arg(size_bytes)::bigint, sqlc.arg(sha256)::text,
    sqlc.arg(completion_snapshot_id)::bigint
)::boolean;

-- name: FTPArtifactProducerAuthority :one
SELECT COALESCE(public.ftp_artifact_producer_authority(sqlc.arg('request_id')::uuid, sqlc.arg('claim')::uuid,
    sqlc.arg('job_id')::bigint, sqlc.arg('user_scope')::text, sqlc.arg('machine_scope')::text), '{}'::jsonb)::jsonb;

-- name: FTPArtifactCompletionAuthority :one
SELECT COALESCE(public.ftp_artifact_completion_authority(
    sqlc.arg('request_id')::uuid, sqlc.arg('claim')::uuid, sqlc.arg('snapshot_id')::bigint,
    sqlc.arg('attempt_slug')::text, sqlc.arg('receipt_id')::uuid, sqlc.arg('query_id')::bigint
), '{}'::jsonb)::jsonb;

-- name: CreateFTPArtifactIntent :execrows
INSERT INTO pipeline_artifact_deliveries (
    id, organization_id, project_id, project_environment_id, producer_attempt_slug, sink_step_slug, effect_key,
    producer_version_id, deployment_id, deployment_resolution_digest, write_query_id, write_query_updated_at,
    data_source_id, source_config_digest, credential_id, credential_updated_at, final_path, staging_path,
    size_bytes, sha256, publish_request_id, storage_kind, artifact_format
)
SELECT sqlc.arg(delivery_id)::uuid, org.id, pe.project_id, pe.id, run.run_slug, effect.sink_step_slug, effect.idempotency_key,
    run.pipeline_version_id, run.deployment_id, run.deployment_resolution_digest, q.id, q.updated_at,
    source.id, sqlc.arg(config_digest)::text, credential.id, credential.updated_at, sqlc.arg(final_path)::text,
    sqlc.arg(staging_path)::text, sqlc.arg(size_bytes)::bigint, sqlc.arg(sha256)::text, sqlc.arg(publish_request_id)::uuid, 'ftp', 'csv'
FROM organizations AS org
JOIN project_environments AS pe ON pe.organization_id = org.id
JOIN environments AS env ON env.organization_id = org.id AND env.id = pe.environment_id
JOIN pipeline_runs AS run ON run.project_id = pe.project_id AND run.project_environment_id = pe.id
JOIN pipeline_sink_effects AS effect ON effect.project_environment_id = pe.id AND effect.run_slug = run.run_slug
JOIN data_sources AS source ON source.organization_id = org.id
JOIN credentials AS credential ON credential.id = source.credential_id AND credential.organization_id = org.id
JOIN queries AS q ON q.data_source_id = source.id
WHERE org.slug = sqlc.arg(org_slug)::text AND pe.id = sqlc.arg(project_environment_id)::bigint
    AND pe.deleted_at IS NULL AND env.deleted_at IS NULL AND NOT env.protected
    AND run.run_slug = sqlc.arg(attempt_slug)::text AND run.status = 'running'
    AND run.source_attempt_number = 1 AND (run.source_root_run_slug IS NULL OR run.source_root_run_slug = run.run_slug)
    AND run.replay_of_run_slug IS NULL AND run.pipeline_version_id IS NOT NULL AND run.deployment_id IS NOT NULL
    AND run.deployment_resolution_digest IS NOT NULL
    AND effect.sink_step_slug = sqlc.arg(sink_step_slug)::text AND effect.idempotency_key = sqlc.arg(effect_key)::text
    AND effect.state = 'in_progress'
    AND source.slug = sqlc.arg(source_slug)::text AND source.type = 'ftp' AND source.is_active
    AND source.deleted_at IS NULL AND NOT source.read_only AND source.config = sqlc.arg(expected_config)::jsonb
    AND credential.slug = sqlc.arg(credential_slug)::text AND credential.updated_at = sqlc.arg(credential_revision)::timestamptz
    AND credential.kind = 'static_secret' AND credential.status = 'active'
    AND q.id = sqlc.arg(write_query_id)::bigint AND q.updated_at = sqlc.arg(write_query_revision)::timestamptz
    AND q.deleted_at IS NULL AND q.data = sqlc.arg(statement)::jsonb
ON CONFLICT DO NOTHING;

-- name: FindArtifactDelivery :one
SELECT d.* FROM pipeline_artifact_deliveries AS d
JOIN organizations AS org ON org.id = d.organization_id
WHERE d.id = sqlc.arg(delivery_id)::uuid AND org.slug = sqlc.arg(org_slug)::text
    AND d.project_environment_id = sqlc.arg(project_environment_id)::bigint;

-- name: QualifiedFTPArtifactStorage :one
SELECT environment_id, binding_revision, config_digest, credential_reference, directory
FROM public.qualified_ftp_artifact_storage(
    sqlc.arg('org_slug')::text, sqlc.arg('project_slug')::text,
    sqlc.arg('environment_slug')::text, sqlc.arg('source_slug')::text, sqlc.arg('binding_revision')::text
);

-- name: ArtifactProducerCompletionAuthority :one
SELECT COALESCE((
    SELECT jsonb_build_object('authority', authority.facts, 'writer_content', writer->'content', 'reader_content', reader->'content',
        'trigger_slug', t.slug, 'trigger_revision', t.revision, 'consumer_pipeline', t.pipeline_slug,
        'read_query', read_query.slug, 'read_query_id', read_query.id, 'data_source', artifact_source.slug,
        'standing_origin', CASE WHEN origin.principal_id IS NOT NULL THEN jsonb_build_object(
            'TriggerID', t.id, 'UpstreamPipelineID', producer_spec.id, 'DownstreamPipelineID', t.pipeline_id,
            'UpstreamPipeline', producer_spec.slug) END)
    FROM pipeline_triggers t
    LEFT JOIN pipeline_trigger_delegations origin ON (origin.pipeline_trigger_id, origin.trigger_revision) = (t.id, t.revision)
    JOIN project_environments pe ON pe.id = t.project_environment_id AND pe.project_id = t.project_id AND pe.deleted_at IS NULL
    JOIN organizations o ON o.id = pe.organization_id AND o.slug = sqlc.arg('org_slug')
    JOIN projects p ON p.id = pe.project_id AND p.organization_id = o.id AND p.slug = sqlc.arg('project_slug')
    JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id AND e.slug = sqlc.arg('environment_slug')
        AND e.deleted_at IS NULL AND NOT e.protected
    JOIN pipeline_completion_trigger_revisions grant_record ON grant_record.project_environment_id = pe.id
        AND grant_record.trigger_id = t.id AND grant_record.revision = t.revision AND grant_record.revoked_at IS NULL
    JOIN pipeline_specs producer_spec ON producer_spec.project_id = pe.project_id
        AND producer_spec.slug = sqlc.arg('pipeline_slug')::text AND producer_spec.deleted_at IS NULL
    JOIN pipeline_deployment_resolutions producer_plan ON producer_plan.project_environment_id = pe.id
        AND producer_plan.pipeline_slug = producer_spec.slug AND producer_plan.digest = sqlc.arg('producer_digest')::text
    JOIN pipeline_versions consumer_version ON consumer_version.project_id = pe.project_id AND consumer_version.id = t.pinned_pipeline_version_id
        AND consumer_version.pipeline_slug = t.pipeline_slug
    JOIN pipeline_deployments consumer ON consumer.project_environment_id = pe.id AND consumer.pipeline_slug = t.pipeline_slug
    JOIN LATERAL (
        SELECT dr.materialization
        FROM pipeline_deployment_resolutions dr
        JOIN pipeline_compiled_plans cp ON cp.project_id = dr.project_id AND cp.pipeline_slug = dr.pipeline_slug
            AND cp.digest = dr.compiled_digest AND cp.authored_spec_hash = consumer_version.spec_hash
        WHERE dr.project_environment_id = pe.id AND dr.pipeline_slug = consumer.pipeline_slug AND NOT dr.trigger_only
        ORDER BY dr.created_at DESC, dr.id DESC LIMIT 1
    ) consumer_plan ON true
    JOIN LATERAL jsonb_array_elements(convert_from(producer_plan.materialization, 'UTF8')::jsonb->'targets') AS producer_target
        ON producer_target->>'role' = 'sink' AND producer_target->>'step' = sqlc.arg('sink_slug')::text
    JOIN LATERAL jsonb_array_elements(convert_from(consumer_plan.materialization, 'UTF8')::jsonb->'targets') AS consumer_target
        ON consumer_target->>'role' = 'query'
        AND consumer_target->>'step' = t.completion_config#>>'{artifact_handoff,downstream_query_step_slug}'
        AND consumer_target->>'data_source' = producer_target->>'data_source'
        AND consumer_target->>'config_digest' = producer_target->>'config_digest'
    JOIN LATERAL jsonb_array_elements(convert_from(producer_plan.materialization, 'UTF8')::jsonb#>'{compiled_plan,operations}') AS writer
        ON writer->>'role' = 'sink' AND writer->>'step' = producer_target->>'step'
    JOIN LATERAL jsonb_array_elements(convert_from(consumer_plan.materialization, 'UTF8')::jsonb#>'{compiled_plan,operations}') AS reader
        ON reader->>'role' = 'query' AND reader->>'step' = consumer_target->>'step'
    JOIN data_sources artifact_source ON artifact_source.organization_id = o.id AND artifact_source.slug = producer_target->>'data_source'
    JOIN queries write_query ON write_query.data_source_id = artifact_source.id AND write_query.slug = writer->>'slug'
        AND write_query.deleted_at IS NULL AND write_query.updated_at = (writer->>'revision')::timestamptz
        AND write_query.data = writer#>'{content,data}'
    JOIN queries read_query ON read_query.data_source_id = artifact_source.id AND read_query.slug = reader->>'slug'
        AND read_query.deleted_at IS NULL AND read_query.id <> write_query.id AND read_query.updated_at = (reader->>'revision')::timestamptz
        AND read_query.data = reader#>'{content,data}'
    JOIN LATERAL public.qualified_ftp_artifact_storage(o.slug, p.slug, e.slug,
        producer_target->>'data_source', producer_target->>'binding_revision') AS producer_storage
        ON producer_storage.config_digest = producer_target->>'config_digest'
    JOIN LATERAL public.qualified_ftp_artifact_storage(o.slug, p.slug, e.slug,
        consumer_target->>'data_source', consumer_target->>'binding_revision') AS consumer_storage
        ON consumer_storage.config_digest = consumer_target->>'config_digest'
        AND consumer_storage.directory = producer_storage.directory
        AND consumer_storage.credential_reference = producer_storage.credential_reference
    CROSS JOIN LATERAL (SELECT CASE WHEN origin.principal_id IS NULL
        THEN public.pipeline_completion_scoped_authority(o.id, pe.id, to_jsonb(t), false) END AS facts) authority
    WHERE (origin.principal_id IS NOT NULL OR authority.facts->>'valid' = 'true')
        AND t.enabled AND t.trigger_type = 'completion' AND t.version_policy = 'pinned'
        AND t.completion_config->>'condition' = 'success' AND t.completion_config->>'execution_grant_enabled' = 'true'
        AND t.completion_config->>'upstream_pipeline_slug' = sqlc.arg('pipeline_slug')::text
        AND t.completion_config#>>'{artifact_handoff,upstream_sink_step_slug}' = sqlc.arg('sink_slug')::text
        AND NOT EXISTS (
            SELECT 1 FROM (VALUES (producer_plan.pipeline_slug, producer_target), (consumer.pipeline_slug, consumer_target)) AS endpoint(pipeline_slug, target)
            WHERE NOT EXISTS (
                SELECT 1 FROM pipeline_specs ps
                JOIN data_source_refs ref ON ref.pipeline_spec_id = ps.id AND ref.slug = endpoint.target->>'reference'
                JOIN data_source_bindings b ON b.pipeline_spec_id = ps.id AND b.data_source_ref_id = ref.id
                    AND b.project_environment_id = pe.id AND b.organization_id = o.id AND b.project_id = p.id
                JOIN data_sources ds ON ds.id = b.data_source_id AND ds.organization_id = o.id
                    AND ds.slug = endpoint.target->>'data_source'
                WHERE ps.project_id = p.id AND ps.slug = endpoint.pipeline_slug AND ps.deleted_at IS NULL
                    AND b.updated_at = NULLIF(endpoint.target->>'binding_revision', '')::timestamptz
                FOR SHARE OF b
            )
        )
        AND consumer_version.spec_jsonb @> jsonb_build_object('steps', jsonb_build_array(jsonb_build_object(
            'slug', consumer_target->>'step', 'query', jsonb_build_object('artifact_input', true))))
    ORDER BY t.id
    LIMIT 1
), '{}'::jsonb)::jsonb;

-- name: FindRetainedCompletionResolution :one
SELECT r.digest, r.compiled_digest, r.materialization
FROM pipeline_deployment_resolutions r
JOIN pipeline_compiled_plans cp ON (cp.project_id, cp.pipeline_slug, cp.digest) =
    (r.project_id, r.pipeline_slug, r.compiled_digest)
JOIN project_environments pe ON pe.id = r.project_environment_id AND pe.project_id = r.project_id
JOIN projects p ON p.id = pe.project_id AND p.organization_id = pe.organization_id
JOIN organizations o ON o.id = pe.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
    AND pe.deleted_at IS NULL AND e.deleted_at IS NULL AND NOT e.protected
    AND r.pipeline_slug = sqlc.arg('pipeline_slug') AND cp.authored_spec_hash = sqlc.arg('version_hash') AND NOT r.trigger_only
ORDER BY r.created_at DESC, r.id DESC
LIMIT 1;

-- name: LoadArtifactCompletionPlans :one
SELECT producer_resolution.materialization AS producer_plan, producer_resolution.digest AS producer_digest,
    consumer_resolution.materialization AS consumer_plan, consumer_resolution.digest AS consumer_digest
FROM organizations o
JOIN projects p ON p.organization_id = o.id AND p.slug = sqlc.arg('project_slug')
JOIN project_environments pe ON pe.project_id = p.id AND pe.organization_id = o.id AND pe.deleted_at IS NULL
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
    AND e.slug = sqlc.arg('environment_slug') AND e.deleted_at IS NULL AND NOT e.protected
JOIN pipeline_deployments producer ON producer.project_environment_id = pe.id AND producer.pipeline_slug = sqlc.arg('producer_slug')::text
JOIN pipeline_deployment_resolutions producer_resolution ON producer_resolution.project_environment_id = pe.id
    AND producer_resolution.pipeline_slug = producer.pipeline_slug AND producer_resolution.digest = producer.current_resolution_digest
JOIN pipeline_deployments consumer ON consumer.project_environment_id = pe.id AND consumer.pipeline_slug = sqlc.arg('consumer_slug')::text
JOIN pipeline_versions consumer_version ON consumer_version.project_id = p.id AND consumer_version.pipeline_slug = consumer.pipeline_slug
    AND consumer_version.spec_hash = sqlc.arg('consumer_version')::text
JOIN LATERAL (
    SELECT dr.materialization, dr.digest
    FROM pipeline_deployment_resolutions dr
    JOIN pipeline_compiled_plans cp ON cp.project_id = dr.project_id AND cp.pipeline_slug = dr.pipeline_slug
        AND cp.digest = dr.compiled_digest AND cp.authored_spec_hash = consumer_version.spec_hash
    WHERE dr.project_environment_id = pe.id AND dr.pipeline_slug = consumer.pipeline_slug AND NOT dr.trigger_only
    ORDER BY dr.created_at DESC, dr.id DESC
    LIMIT 1
) consumer_resolution ON true
WHERE o.slug = sqlc.arg('org_slug');

-- Instance inventory is pre-tenant and intentionally projects only operator-facing metadata.
-- name: ListInventoryUsers :many
SELECT slug, full_name, role, (verified_at IS NOT NULL) AS verified, created_at
FROM users
WHERE deleted_at IS NULL
    AND slug > sqlc.arg('after_slug')::text
    AND (sqlc.arg('filter_slug')::text = '' OR slug = sqlc.arg('filter_slug'))
    AND (sqlc.arg('exact_email')::text = '' OR email = sqlc.arg('exact_email'))
ORDER BY slug
LIMIT sqlc.arg('page_limit')::integer;

-- name: ListInventoryOrganizations :many
SELECT slug, name, created_at
FROM organizations
WHERE slug > sqlc.arg('after_slug')::text
ORDER BY slug
LIMIT sqlc.arg('page_limit')::integer;

-- name: ListInventoryProjects :many
SELECT p.slug, p.name, p.created_at
FROM projects p
JOIN organizations o ON o.id = p.organization_id
WHERE o.slug = sqlc.arg('org_slug')
    AND p.slug > sqlc.arg('after_slug')::text
ORDER BY p.slug
LIMIT sqlc.arg('page_limit')::integer;

-- name: ListInventoryDataSources :many
SELECT ds.slug, ds.name, ds.type, ds.is_active, ds.schema_import_status
FROM data_sources ds
JOIN organizations o ON o.id = ds.organization_id
WHERE o.slug = sqlc.arg('org_slug')
    AND ds.deleted_at IS NULL
    AND ds.slug > sqlc.arg('after_slug')::text
ORDER BY ds.slug
LIMIT sqlc.arg('page_limit')::integer;

-- name: ListInventoryPipelines :many
SELECT p.slug AS project_slug, ps.slug, ps.name, ps.sync_status
FROM pipeline_specs ps
JOIN projects p ON p.id = ps.project_id
JOIN organizations o ON o.id = p.organization_id
WHERE o.slug = sqlc.arg('org_slug')
    AND ps.deleted_at IS NULL
    AND (p.slug, ps.slug) > (sqlc.arg('after_project')::text, sqlc.arg('after_slug')::text)
ORDER BY p.slug, ps.slug
LIMIT sqlc.arg('page_limit')::integer;

-- name: ListInventoryDeployments :many
SELECT p.slug AS project_slug, e.slug AS environment_slug, pd.pipeline_slug, pd.revision,
    pv.spec_hash AS version_spec_hash, COALESCE(pec.paused, false)::boolean AS paused, pd.deployed_at
FROM pipeline_deployments pd
JOIN project_environments pe ON pe.id = pd.project_environment_id AND pe.project_id = pd.project_id
JOIN projects p ON p.id = pe.project_id AND p.organization_id = pe.organization_id
JOIN organizations o ON o.id = p.organization_id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
JOIN pipeline_specs ps ON ps.project_id = p.id AND ps.slug = pd.pipeline_slug
JOIN pipeline_versions pv ON pv.id = pd.current_version_id
    AND pv.project_id = p.id AND pv.pipeline_slug = pd.pipeline_slug
LEFT JOIN pipeline_execution_controls pec ON pec.project_environment_id = pe.id
    AND pec.project_id = p.id AND pec.pipeline_slug = pd.pipeline_slug
WHERE o.slug = sqlc.arg('org_slug')
    AND pe.deleted_at IS NULL AND e.deleted_at IS NULL AND ps.deleted_at IS NULL
    AND (p.slug, e.slug, pd.pipeline_slug) > (
        sqlc.arg('after_project')::text, sqlc.arg('after_environment')::text, sqlc.arg('after_pipeline')::text
    )
ORDER BY p.slug, e.slug, pd.pipeline_slug
LIMIT sqlc.arg('page_limit')::integer;

-- name: LockDeploymentPreviewBinding :one
WITH locked_ref AS MATERIALIZED (
    -- Confirmation visits refs in step order. Waiting could deadlock with sync's slug order.
    SELECT ref.id, ref.pipeline_spec_id, ps.project_id, p.organization_id
    FROM data_source_refs ref
    JOIN pipeline_specs ps ON ps.id = ref.pipeline_spec_id AND ps.deleted_at IS NULL
    JOIN projects p ON p.id = ps.project_id
    JOIN organizations o ON o.id = p.organization_id
    WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
        AND ps.slug = sqlc.arg('pipeline_slug') AND ref.slug = sqlc.arg('reference_slug')
    FOR NO KEY UPDATE OF ref NOWAIT
)
SELECT ds.slug, b.updated_at
FROM locked_ref ref
JOIN data_source_bindings b ON b.data_source_ref_id = ref.id AND b.pipeline_spec_id = ref.pipeline_spec_id
    AND b.project_id = ref.project_id AND b.organization_id = ref.organization_id
JOIN project_environments pe ON pe.id = b.project_environment_id
    AND pe.project_id = ref.project_id AND pe.organization_id = ref.organization_id AND pe.deleted_at IS NULL
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = ref.organization_id AND e.deleted_at IS NULL
JOIN data_sources ds ON ds.id = b.data_source_id AND ds.organization_id = ref.organization_id AND ds.deleted_at IS NULL
WHERE e.slug = sqlc.arg('environment_slug')
FOR SHARE OF b, ds, pe, e;

-- name: LockDeploymentPreviewOperation :one
SELECT q.updated_at
FROM queries q
JOIN data_sources ds ON ds.id = q.data_source_id AND ds.deleted_at IS NULL
JOIN organizations o ON o.id = ds.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('data_source_slug')
    AND q.slug = sqlc.arg('operation_slug') AND q.deleted_at IS NULL
FOR SHARE OF q;

-- name: LockReviewedCompiledDeploymentCredential :one
SELECT c.id
FROM credentials c
JOIN data_sources ds ON ds.credential_id = c.id AND ds.organization_id = c.organization_id
JOIN organizations o ON o.id = ds.organization_id
WHERE o.slug = sqlc.arg('org_slug') AND ds.slug = sqlc.arg('data_source_slug')
    AND ds.deleted_at IS NULL AND c.status = 'active'
FOR SHARE OF c NOWAIT;

-- name: LockDeploymentPreviewRuntimeVariables :one
SELECT o.slug FROM organizations o WHERE o.slug = sqlc.arg('org_slug') FOR SHARE;

-- name: SaveStandingTriggerDelegation :execrows
INSERT INTO pipeline_trigger_delegations (
    pipeline_trigger_id, trigger_revision, operation, operation_scope_key, issuer, audience,
    user_grant_id, machine_client_id, principal_id,
    pinned_deployment_id, pinned_deployment_revision, pinned_resolution_digest
)
SELECT trigger.id, trigger.revision, sqlc.arg('operation'), sqlc.arg('operation_scope_key'),
    sqlc.arg('issuer'), sqlc.arg('audience'), sqlc.narg('user_grant_id'),
    sqlc.narg('machine_client_id'), sqlc.arg('principal_id'),
    pin.deployment_id, pin.deployment_revision, pin.resolution_digest
FROM pipeline_triggers trigger
LEFT JOIN LATERAL (
    SELECT deployment.id AS deployment_id, captured.deployment_revision, resolution.digest AS resolution_digest
    FROM pipeline_deployments deployment
    JOIN pipeline_deployment_version_pins captured ON captured.deployment_id = deployment.id
        AND captured.pipeline_version_id = trigger.pinned_pipeline_version_id
        AND captured.deployment_revision <= deployment.revision
    JOIN pipeline_deployment_resolutions resolution ON resolution.id = captured.resolution_id
        AND (resolution.project_id, resolution.project_environment_id, resolution.pipeline_slug) =
            (deployment.project_id, deployment.project_environment_id, deployment.pipeline_slug)
    WHERE (deployment.project_id, deployment.project_environment_id, deployment.pipeline_slug) =
        (trigger.project_id, trigger.project_environment_id, trigger.pipeline_slug)
        AND trigger.trigger_type IN ('schedule', 'webhook') AND trigger.version_policy = 'pinned'
        AND sqlc.narg('reviewed_deployment_id')::bigint IS NULL
    UNION ALL
    SELECT deployment.id, deployment.revision, resolution.digest
    FROM pipeline_deployments deployment
    JOIN pipeline_deployment_resolutions resolution
        ON (resolution.project_id, resolution.project_environment_id, resolution.pipeline_slug) =
            (deployment.project_id, deployment.project_environment_id, deployment.pipeline_slug)
        AND resolution.digest = sqlc.narg('reviewed_resolution_digest')::text
    JOIN pipeline_compiled_plans compiled
        ON (compiled.project_id, compiled.pipeline_slug, compiled.digest) =
            (resolution.project_id, resolution.pipeline_slug, resolution.compiled_digest)
    JOIN pipeline_versions version ON (version.id, version.project_id, version.pipeline_slug, version.spec_hash) =
        (trigger.pinned_pipeline_version_id, deployment.project_id, deployment.pipeline_slug, compiled.authored_spec_hash)
    WHERE (deployment.project_id, deployment.project_environment_id, deployment.pipeline_slug) =
        (trigger.project_id, trigger.project_environment_id, trigger.pipeline_slug)
        AND trigger.trigger_type IN ('schedule', 'webhook') AND trigger.version_policy = 'pinned'
        AND (deployment.id, deployment.revision) =
            (sqlc.narg('reviewed_deployment_id')::bigint, sqlc.narg('reviewed_deployment_revision')::bigint)
) pin ON true
JOIN project_environments pe ON (pe.id, pe.project_id) = (trigger.project_environment_id, trigger.project_id)
JOIN projects p ON (p.id, p.organization_id) = (pe.project_id, pe.organization_id)
JOIN organizations o ON o.id = pe.organization_id
JOIN environments e ON (e.id, e.organization_id) = (pe.environment_id, pe.organization_id)
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
    AND trigger.slug = sqlc.arg('trigger_slug') AND trigger.revision = sqlc.arg('trigger_revision')
    AND trigger.enabled AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
    AND COALESCE(trigger.trigger_type = 'completion'
        AND jsonb_typeof(trigger.completion_config->'artifact_handoff') = 'object', false) = sqlc.arg('artifact_handoff')::boolean
    AND (sqlc.narg('reviewed_deployment_id')::bigint IS NULL OR (pin.deployment_id IS NOT NULL AND NOT e.protected))
    AND (trigger.trigger_type NOT IN ('schedule', 'webhook') OR trigger.version_policy <> 'pinned' OR pin.deployment_id IS NOT NULL);

-- name: LockStandingCompletionRevision :one
WITH owner AS MATERIALIZED (
    SELECT trigger.id, d.issuer, d.audience, d.user_grant_id, d.machine_client_id
    FROM pipeline_triggers trigger
    JOIN pipeline_trigger_delegations d ON (d.pipeline_trigger_id, d.trigger_revision) = (trigger.id, trigger.revision)
    JOIN project_environments pe ON (pe.id, pe.project_id) = (trigger.project_environment_id, trigger.project_id)
    JOIN projects p ON (p.id, p.organization_id) = (pe.project_id, pe.organization_id)
    JOIN organizations o ON o.id = pe.organization_id
    JOIN environments e ON (e.id, e.organization_id) = (pe.environment_id, pe.organization_id)
    WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
        AND e.slug = sqlc.arg('environment_slug') AND trigger.slug = sqlc.arg('trigger_slug')
        AND (trigger.id, trigger.revision, trigger.pipeline_id) =
            (sqlc.arg('trigger_id')::bigint, sqlc.arg('trigger_revision')::bigint, sqlc.arg('pipeline_id')::bigint)
        AND trigger.trigger_type = 'completion' AND trigger.enabled
        AND trigger.completion_config->'execution_grant_enabled' = 'true'::jsonb
        AND NOT e.protected AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
    FOR SHARE OF trigger, d, pe, e
), user_origin AS MATERIALIZED (
    SELECT owner.id FROM owner
    JOIN mcp_oauth_grants g ON (g.grant_id, g.issuer, g.audience) = (owner.user_grant_id, owner.issuer, owner.audience)
    WHERE g.revoked_at IS NULL
    FOR SHARE OF g
), machine_origin AS MATERIALIZED (
    SELECT owner.id FROM owner
    JOIN mcp_oauth_machine_clients c ON (c.client_id, c.issuer, c.audience) = (owner.machine_client_id, owner.issuer, owner.audience)
    JOIN api_keys k ON k.id = c.api_key_id
    WHERE c.revoked_at IS NULL AND k.revoked_at IS NULL
    FOR SHARE OF c, k
)
SELECT id FROM user_origin UNION ALL SELECT id FROM machine_origin;

-- name: FindStandingTriggerDelegation :one
SELECT d.operation, d.operation_scope_key, d.principal_id,
    COALESCE(trigger.trigger_type = 'completion'
        AND jsonb_typeof(trigger.completion_config->'artifact_handoff') = 'object', false)::boolean AS artifact_handoff,
    trigger.id AS trigger_id, trigger.pipeline_id, trigger.project_environment_id,
    COALESCE(u.user_slug, '')::text AS user_slug, COALESCE(m.api_key_slug, '')::text AS api_key_slug,
    COALESCE(u.operation_scope_keys, m.operation_scope_keys, '{}'::text[]) AS operation_scope_keys,
    (trigger.revision = d.trigger_revision AND trigger.enabled
        AND trigger.pipeline_slug = sqlc.arg('pipeline_slug')::text
        AND pe.deleted_at IS NULL AND e.deleted_at IS NULL) AS current_revision
FROM pipeline_trigger_delegations d
JOIN pipeline_triggers trigger ON trigger.id = d.pipeline_trigger_id
JOIN project_environments pe ON (pe.id, pe.project_id) = (trigger.project_environment_id, trigger.project_id)
JOIN projects p ON (p.id, p.organization_id) = (pe.project_id, pe.organization_id)
JOIN organizations o ON o.id = pe.organization_id
JOIN environments e ON (e.id, e.organization_id) = (pe.environment_id, pe.organization_id)
LEFT JOIN active_mcp_oauth_user_grants u
    ON (u.grant_id, u.issuer, u.audience) = (d.user_grant_id, d.issuer, d.audience)
    AND u.organization_slug = o.slug AND d.principal_id = 'member:' || u.member_id::text
    AND d.operation_scope_key = ANY(u.operation_scope_keys)
LEFT JOIN active_mcp_oauth_machine_clients m
    ON (m.issuer, m.audience, m.client_id) = (d.issuer, d.audience, d.machine_client_id)
    AND m.organization_slug = o.slug AND d.principal_id = 'api_key:' || m.api_key_id::text
    AND d.operation_scope_key = ANY(m.operation_scope_keys)
WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
    AND trigger.slug = sqlc.arg('trigger_slug') AND d.trigger_revision = sqlc.arg('trigger_revision');

-- name: BindStandingPreflightSchemaJob :execrows
WITH inserted AS (
INSERT INTO standing_preflight_schema_jobs
    (job_id, pipeline_trigger_id, trigger_revision, scheduled_fire_at, preflight_job_id, data_source_id, request_digest, refresh_scope_key)
SELECT child.id, pf.pipeline_trigger_id, pf.trigger_revision, pf.scheduled_fire_at, parent.id, ds.id,
    sha256(convert_to(child.args::text, 'UTF8')), sqlc.arg('refresh_scope_key')::text
FROM pipeline_schedule_preflights pf
JOIN pipeline_triggers trigger ON (trigger.id, trigger.revision) = (pf.pipeline_trigger_id, pf.trigger_revision)
JOIN pipeline_trigger_delegations origin ON (origin.pipeline_trigger_id, origin.trigger_revision) = (trigger.id, trigger.revision)
JOIN project_environments pe ON (pe.id, pe.project_id) = (trigger.project_environment_id, trigger.project_id)
JOIN projects project ON (project.id, project.organization_id) = (pe.project_id, pe.organization_id)
JOIN organizations org ON org.id = pe.organization_id
JOIN environments env ON (env.id, env.organization_id) = (pe.environment_id, pe.organization_id)
JOIN river_job parent ON parent.id = pf.worker_job_id
JOIN river_job child ON child.id = sqlc.arg('child_job_id')::bigint
JOIN data_sources ds ON (ds.id, ds.organization_id) = (sqlc.arg('data_source_id')::bigint, org.id)
WHERE org.slug = sqlc.arg('org_slug') AND project.slug = sqlc.arg('project_slug')
    AND env.slug = sqlc.arg('environment_slug') AND trigger.slug = sqlc.arg('trigger_slug')
    AND trigger.pipeline_slug = sqlc.arg('pipeline_slug') AND pf.pipeline_slug = trigger.pipeline_slug
    AND trigger.revision = sqlc.arg('trigger_revision') AND pf.scheduled_fire_at = sqlc.arg('scheduled_fire_at')
    AND trigger.enabled AND trigger.trigger_type = 'schedule' AND trigger.schedule_preflight_lead_minutes IS NOT NULL
    AND pe.deleted_at IS NULL AND env.deleted_at IS NULL AND ds.deleted_at IS NULL
    AND pf.completed_at IS NULL AND pf.scheduled_fire_at > clock_timestamp()
    AND parent.id = sqlc.arg('preflight_job_id')::bigint AND parent.state = 'running'
    AND parent.kind = 'pipeline_schedule_preflight'
    AND NOT (parent.metadata ? 'cancel_attempted_at')
    AND parent.args @> jsonb_build_object('organization_slug', org.slug, 'project_slug', project.slug,
        'environment_slug', env.slug, 'trigger_slug', trigger.slug, 'trigger_revision', trigger.revision)
    AND CASE WHEN pg_input_is_valid(parent.args->>'scheduled_fire_at', 'timestamp with time zone')
        THEN (parent.args->>'scheduled_fire_at')::timestamptz = pf.scheduled_fire_at ELSE false END
    AND child.kind = 'data_source_schema_import' AND child.queue = 'data_source_schema_import_standing_v1'
    AND NOT (child.metadata ? 'cancel_attempted_at')
    AND child.args = sqlc.arg('request')::jsonb AND child.args->>'delegated' = 'true' AND child.args->>'standing_preflight' = 'true'
    AND child.args->>'organization_slug' = org.slug AND child.args->>'data_source_slug' = ds.slug
    AND ds.schema_import_status = 'importing' AND ds.schema_import_attempt_id = child.args->>'attempt_id'
ON CONFLICT DO NOTHING
RETURNING data_source_id, job_id
)
UPDATE data_sources source
SET schema_import_standing_job_id = inserted.job_id
FROM inserted WHERE source.id = inserted.data_source_id;

-- name: HasStandingPreflightSchemaJob :one
SELECT EXISTS (SELECT 1 FROM standing_preflight_schema_jobs WHERE job_id = sqlc.arg('job_id')::bigint);

-- name: HasCurrentStandingPreflightSchemaAttempt :one
SELECT EXISTS (
    SELECT 1
    FROM standing_preflight_schema_jobs bound
    JOIN river_job child ON child.id = bound.job_id
    JOIN data_sources ds ON ds.id = bound.data_source_id
    JOIN organizations org ON org.id = ds.organization_id
    WHERE bound.job_id = sqlc.arg('job_id')::bigint
        AND child.kind = 'data_source_schema_import' AND child.queue = 'data_source_schema_import_standing_v1'
        AND child.state = 'running'
        AND child.args = sqlc.arg('request')::jsonb AND child.args->>'delegated' = 'true'
        AND child.args->>'standing_preflight' = 'true'
        AND sha256(convert_to(child.args::text, 'UTF8')) = bound.request_digest
        AND child.args->>'organization_slug' = org.slug AND child.args->>'data_source_slug' = ds.slug
        AND ds.deleted_at IS NULL AND ds.schema_import_status = 'importing'
        AND ds.schema_import_attempt_id = child.args->>'attempt_id'
);

-- name: LookupOwnedStandingPreflightSchemaJob :one
SELECT org_slug, project_slug, environment_slug, trigger_slug, pipeline_slug, trigger_revision,
    data_source_slug, data_source_id, refresh_scope_key
FROM owned_standing_preflight_schema_jobs
WHERE job_id = sqlc.arg('job_id')::bigint AND request_args = sqlc.arg('request')::jsonb;

-- name: HasOwnedStandingScheduleRun :one
SELECT EXISTS (
    SELECT 1 FROM standing_schedule_run_owners owner
    WHERE owner.organization_slug = sqlc.arg('org_slug') AND owner.project_slug = sqlc.arg('project_slug')
        AND owner.environment_slug = sqlc.arg('environment_slug') AND owner.trigger_slug = sqlc.arg('trigger_slug')
        AND owner.trigger_revision = sqlc.arg('trigger_revision') AND owner.pipeline_slug = sqlc.arg('pipeline_slug')
        AND owner.run_slug = sqlc.arg('run_slug') AND owner.job_id = sqlc.arg('job_id')::bigint
);

-- name: FindOwnedStandingSchedulePin :one
SELECT owner.pinned_version_hash, d.pinned_deployment_id, d.pinned_deployment_revision, d.pinned_resolution_digest
FROM standing_schedule_run_owners owner
JOIN pipeline_trigger_delegations d ON (d.pipeline_trigger_id, d.trigger_revision) = (owner.trigger_id, owner.trigger_revision)
WHERE owner.organization_slug = sqlc.arg('org_slug') AND owner.project_slug = sqlc.arg('project_slug')
    AND owner.environment_slug = sqlc.arg('environment_slug') AND owner.trigger_slug = sqlc.arg('trigger_slug')
    AND owner.trigger_revision = sqlc.arg('trigger_revision') AND owner.pipeline_slug = sqlc.arg('pipeline_slug')
    AND owner.run_slug = sqlc.arg('run_slug') AND owner.job_id = sqlc.arg('job_id')::bigint;

-- name: FindOwnedStandingScheduleRetry :one
-- An owning worker may fence a refused attempt even when its original resolution is unavailable.
SELECT owner.deployment_id, owner.deployment_revision, owner.deployment_resolution_digest, owner.pipeline_version_spec_hash
FROM standing_schedule_retry_owners owner
WHERE owner.organization_slug = sqlc.arg('org_slug') AND owner.project_slug = sqlc.arg('project_slug')
    AND owner.environment_slug = sqlc.arg('environment_slug') AND owner.trigger_slug = sqlc.arg('trigger_slug')
    AND owner.trigger_revision = sqlc.arg('trigger_revision') AND owner.pipeline_slug = sqlc.arg('pipeline_slug')
    AND owner.attempt_slug = sqlc.arg('attempt_slug') AND owner.run_slug = sqlc.arg('run_slug')
    AND owner.job_id = sqlc.arg('job_id')::bigint;

-- name: RequeueOwnedUnstartedStandingScheduleRetry :execrows
WITH unstarted AS (
    UPDATE pipeline_runs run
    SET status = 'queued',
        started_at = (run.timeline #>> '{events,0,at}')::timestamptz,
        timeline = jsonb_set(run.timeline, '{status}', '"queued"'::jsonb) #- '{events,-1}'
    FROM standing_schedule_retry_owners owner
    WHERE run.id = owner.run_id AND owner.job_id = sqlc.arg('job_id')::bigint
        AND owner.attempt_slug = sqlc.arg('attempt_slug') AND owner.run_slug = sqlc.arg('run_slug')
        AND owner.attempt_status = 'running' AND run.status = 'running'
        AND run.pipeline_version_id IS NULL AND run.deployment_id IS NULL
        AND COALESCE(run.timeline->'revision', '0'::jsonb) = '0'::jsonb
        AND run.timeline #>> '{events,0,type}' = 'run_queued'
        AND run.timeline #>> '{events,-1,type}' = 'run_started'
        AND pg_input_is_valid(run.timeline #>> '{events,0,at}', 'timestamp with time zone')
    RETURNING owner.project_environment_id, owner.attempt_slug
)
UPDATE pipeline_trigger_retry_attempts attempt
SET status = 'queued', started_at = NULL, updated_at = NOW()
FROM unstarted
WHERE (attempt.project_environment_id, attempt.attempt_slug) = (unstarted.project_environment_id, unstarted.attempt_slug)
    AND attempt.status = 'running';

-- name: ExcludeRefusedStandingRetryObligations :exec
WITH refused AS (
    SELECT o.id AS organization_id, attempt.project_environment_id, attempt.root_run_slug
    FROM pipeline_trigger_retry_attempts attempt
    JOIN pipeline_trigger_delegations d
        ON (d.pipeline_trigger_id, d.trigger_revision) = (attempt.pipeline_trigger_id, attempt.trigger_revision)
    JOIN project_environments pe ON pe.id = attempt.project_environment_id
    JOIN projects p ON (p.id, p.organization_id) = (pe.project_id, pe.organization_id)
    JOIN organizations o ON o.id = pe.organization_id
    JOIN environments e ON (e.id, e.organization_id) = (pe.environment_id, pe.organization_id)
    JOIN pipeline_runs run ON (run.project_environment_id, run.run_slug) = (pe.id, attempt.run_slug)
        AND run.source_type = 'schedule' AND run.source_root_run_slug = attempt.root_run_slug
        AND run.status = 'canceled'
    WHERE o.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug') AND e.slug = sqlc.arg('environment_slug')
        AND attempt.attempt_slug = sqlc.arg('attempt_slug') AND attempt.source_type = 'schedule'
), locked AS MATERIALIZED (
    SELECT refused.*, pg_advisory_xact_lock(hashtextextended(
        project_environment_id::text || ':' || root_run_slug, 0))
    FROM refused
)
UPDATE pipeline_run_terminal_obligations o
SET excluded = true, exclusion_reason = 'standing_schedule_retry_refused'
FROM locked
WHERE (o.organization_id, o.project_environment_id, o.root_run_slug) =
    (locked.organization_id, locked.project_environment_id, locked.root_run_slug)
    AND o.source_type = 'schedule' AND NOT o.excluded AND o.resolved_at IS NULL;

-- name: BindDelegatedGitBranch :execrows
INSERT INTO execution_git_branch_targets (
    request_id, source_id, config_digest, connection_revision, credential_id, credential_updated_at,
    grant_id, credential_hash, issuer, audience, principal_id, operation_scope_key,
    github_installation_id, github_account_id, github_token_expires_at, gitlab_account_id, operation
)
SELECT req.id, ds.id, sha256(convert_to(ds.config::text, 'UTF8')), ds.connection_test_revision, c.id, c.updated_at,
    sqlc.arg('grant_id')::bigint, sqlc.arg('credential_hash')::text, sqlc.arg('issuer')::text,
    sqlc.arg('audience')::text, sqlc.arg('principal_id')::text, sqlc.arg('operation_scope_key')::text,
    sqlc.narg('github_installation_id')::bigint, sqlc.narg('github_account_id')::bigint,
    sqlc.narg('github_token_expires_at')::timestamptz, sqlc.narg('gitlab_account_id')::text, sqlc.arg('operation')::text
FROM execution_requests req
JOIN data_sources ds ON ds.organization_id = req.organization_id AND ds.slug = sqlc.arg('source_slug')::text
JOIN credentials c ON c.organization_id = ds.organization_id AND c.id = ds.credential_id
WHERE req.id = sqlc.arg('request_id')::uuid AND req.kind = 'delegated_git_branch_list'
    AND req.organization_id::text = sqlc.arg('organization_id')::text
    AND 'datasources:' || ds.id::text = sqlc.arg('target_id')::text
    AND ds.deleted_at IS NULL AND ds.type = sqlc.arg('source_type')::text
    AND ((sqlc.arg('operation')::text = 'listDataSourceBranches' AND ds.is_active)
        OR (sqlc.arg('operation')::text = 'selectDataSourceProviderRepository'
            AND ds.type IN ('github', 'gitlab') AND COALESCE(btrim(ds.config #>> '{repository,id}'), '') <> '')
        OR (sqlc.arg('operation')::text = 'attachDataSourceOrganizationGitLabConnection'
            AND ds.type = 'gitlab' AND ds.organization_gitlab_connection_id IS NOT NULL
            AND COALESCE(btrim(ds.config #>> '{repository,id}'), '') <> ''))
    AND ds.config = sqlc.arg('config')::jsonb AND ds.connection_test_revision = sqlc.arg('connection_revision')::bigint
    AND c.slug = sqlc.arg('credential_slug')::text AND c.updated_at = sqlc.arg('credential_updated_at')::timestamptz
    AND c.status = 'active' AND c.revoked_at IS NULL;

-- name: ClaimedGitBranchAuthorization :one
SELECT claimed_git_branch_authorization(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid,
    sqlc.arg('user_scope')::text, sqlc.arg('machine_scope')::text, sqlc.arg('operation')::text)::jsonb AS facts;

-- name: BindDelegatedProjectGitSource :execrows
INSERT INTO execution_odcs_source_targets (
    request_id, project_id, source_id, repository, branch, pipeline_directory, config_digest, connection_revision, credential_id,
    credential_updated_at, grant_id, credential_hash, issuer, audience, principal_id, operation_scope_key,
    github_installation_id, github_account_id, github_token_expires_at, gitlab_account_id, operation, expected_project_updated_at
)
SELECT req.id, p.id, ds.id, sqlc.arg('repository')::text, sqlc.arg('branch')::text, sqlc.arg('pipeline_directory')::text,
    sha256(convert_to(ds.config::text, 'UTF8')), ds.connection_test_revision, c.id, c.updated_at,
    sqlc.arg('grant_id')::bigint, sqlc.arg('credential_hash')::text, sqlc.arg('issuer')::text,
    sqlc.arg('audience')::text, sqlc.arg('principal_id')::text, sqlc.arg('operation_scope_key')::text,
    sqlc.narg('github_installation_id')::bigint, sqlc.narg('github_account_id')::bigint,
    sqlc.narg('github_token_expires_at')::timestamptz, sqlc.narg('gitlab_account_id')::text, sqlc.arg('operation')::text,
    sqlc.narg('expected_project_updated_at')::timestamptz
FROM execution_requests req
JOIN projects p ON p.organization_id = req.organization_id AND p.slug = sqlc.arg('project_slug')::text
JOIN data_sources ds ON ds.organization_id = p.organization_id AND ds.slug = sqlc.arg('source_slug')::text
JOIN credentials c ON c.organization_id = ds.organization_id AND c.id = ds.credential_id
WHERE req.id = sqlc.arg('request_id')::uuid AND req.kind = 'delegated_odcs_source_snapshot'
    AND req.organization_id::text = sqlc.arg('organization_id')::text
    AND 'projects:' || p.id::text = sqlc.arg('project_target_id')::text
    AND 'datasources:' || ds.id::text = sqlc.arg('source_target_id')::text
    AND ((sqlc.arg('operation')::text = 'setProjectPipelineBackend' AND sqlc.arg('pipeline_directory')::text <> ''
            AND ((sqlc.narg('expected_project_updated_at')::timestamptz IS NULL AND p.pipeline_backend_data_source_id IS NULL)
                OR p.updated_at = sqlc.narg('expected_project_updated_at')::timestamptz)
            AND NOT ds.read_only
            AND (ds.type = 'git' OR (ds.type = 'github' AND c.kind = 'static_secret' AND c.credential_type = 'git'
                AND sqlc.narg('github_token_expires_at')::timestamptz > clock_timestamp()
                AND EXISTS (SELECT 1 FROM github_app_installations i JOIN github_app_repositories r ON
                    (r.organization_id, r.installation_id) = (i.organization_id, i.id)
                    WHERE i.organization_id = p.organization_id AND i.deleted_at IS NULL AND i.suspended_at IS NULL
                        AND i.installation_id = sqlc.narg('github_installation_id')::bigint
                        AND i.account_id = sqlc.narg('github_account_id')::bigint
                        AND r.removed_at IS NULL AND r.repository_id::text = ds.config #>> '{repository,id}'
                        AND r.full_name = ds.config #>> '{repository,full_name}'
                        AND 'https://github.com/' || r.full_name = ds.config #>> '{repository,web_url}'))
                OR (ds.type = 'gitlab' AND c.kind = 'oauth2_grant'
                AND COALESCE(btrim(ds.config #>> '{repository,id}'), '') <> ''
                AND EXISTS (SELECT 1 FROM credential_oauth_grants oauth
                    WHERE oauth.credential_id = c.id AND oauth.provider = 'gitlab'
                        AND oauth.account->>'ID' = sqlc.narg('gitlab_account_id')::text
                        AND oauth.access_token_expires_at > clock_timestamp()
                        AND oauth.scopes && ARRAY['read_api','api']::text[]
                        AND 'write_repository' = ANY(oauth.scopes)))))
        OR (sqlc.arg('operation')::text IN ('importODCSArtifacts', 'reconcilePipelines')
            AND sqlc.narg('expected_project_updated_at')::timestamptz IS NULL
            AND p.pipeline_backend_data_source_id = ds.id
            AND p.pipeline_backend_repo = sqlc.arg('repository')::text
            AND p.pipeline_backend_tracked_branch = sqlc.arg('branch')::text
            AND (sqlc.arg('pipeline_directory')::text = '' OR p.pipeline_backend_pipeline_dir = sqlc.arg('pipeline_directory')::text)))
    AND ds.is_active AND ds.deleted_at IS NULL AND ds.type = sqlc.arg('source_type')::text
    AND ds.config = sqlc.arg('config')::jsonb AND ds.connection_test_revision = sqlc.arg('connection_revision')::bigint
    AND c.slug = sqlc.arg('credential_slug')::text AND c.updated_at = sqlc.arg('credential_updated_at')::timestamptz
    AND c.status = 'active' AND c.revoked_at IS NULL;

-- name: ClaimedProjectGitSourceAuthorization :one
SELECT claimed_project_git_source_authorization(sqlc.arg('request_id')::uuid, sqlc.arg('claim_token')::uuid,
    sqlc.arg('user_scope')::text, sqlc.arg('machine_scope')::text, sqlc.arg('pipeline_directory')::text,
    sqlc.arg('project_permission')::text)::jsonb AS facts;

-- name: ResolvePostgresCaptureBinding :one
-- Resolve the run's logical reference before opening a setup connection.
-- Enrollment still locks the binding and checks it again under the slot lock.
SELECT b.id AS binding_id, b.organization_id, b.project_environment_id, b.data_source_id, b.data_source_ref_id
FROM organizations org
JOIN projects p ON p.organization_id = org.id
JOIN project_environments pe ON pe.organization_id = org.id AND pe.project_id = p.id
JOIN environments e ON e.id = pe.environment_id AND e.organization_id = org.id
JOIN pipeline_specs spec ON spec.project_id = p.id
JOIN pipeline_versions v ON v.project_id = p.id AND v.pipeline_slug = spec.slug
JOIN data_source_refs ref ON ref.pipeline_spec_id = spec.id
JOIN data_source_bindings b ON b.organization_id = org.id AND b.project_environment_id = pe.id
    AND b.pipeline_spec_id = spec.id AND b.data_source_ref_id = ref.id
JOIN data_sources d ON d.id = b.data_source_id AND d.organization_id = org.id
WHERE org.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
  AND e.slug = sqlc.arg('environment_slug') AND e.deleted_at IS NULL AND pe.deleted_at IS NULL
  AND spec.slug = sqlc.arg('pipeline_slug') AND spec.deleted_at IS NULL
  AND v.id = sqlc.arg('pipeline_version_id')::bigint
  AND ref.slug = sqlc.arg('ref_slug') AND ref.data_source_type = 'postgres'
  AND d.type = 'postgres' AND d.is_active AND d.deleted_at IS NULL;

-- name: EnrollPostgresCapture :one
INSERT INTO postgres_capture_owners (
    system_id, slot_name, organization_id, project_id, project_environment_id,
    pipeline_slug, pipeline_version_id, data_source_id, data_source_ref_id, binding_id,
    source_step_slug, source_digest
)
SELECT sqlc.arg('system_id'), sqlc.arg('slot_name'), b.organization_id, b.project_id,
       b.project_environment_id, p.slug, v.id, b.data_source_id, b.data_source_ref_id, b.id,
       sqlc.arg('source_step_slug'), sqlc.arg('source_digest')
FROM data_source_bindings b
JOIN pipeline_specs p ON p.id = b.pipeline_spec_id AND p.deleted_at IS NULL
JOIN pipeline_versions v ON v.project_id = b.project_id AND v.pipeline_slug = p.slug
JOIN data_sources d ON d.id = b.data_source_id
JOIN project_environments pe ON pe.id = b.project_environment_id
JOIN environments e ON e.id = pe.environment_id
WHERE b.id = sqlc.arg('binding_id')
  AND b.organization_id = sqlc.arg('organization_id')
  AND b.project_environment_id = sqlc.arg('project_environment_id')
  AND b.data_source_id = sqlc.arg('data_source_id')
  AND b.data_source_ref_id = sqlc.arg('data_source_ref_id')
  AND v.id = sqlc.arg('pipeline_version_id')
  AND d.type = 'postgres' AND d.is_active AND d.deleted_at IS NULL
  AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
FOR SHARE OF b, p, v, d, pe, e
ON CONFLICT (system_id, slot_name) DO NOTHING
RETURNING generation;

-- name: InspectPostgresCaptureRecovery :one
WITH eligible AS MATERIALIZED (
    SELECT b.id, p.slug
    FROM data_source_bindings b
    JOIN pipeline_specs p ON p.id = b.pipeline_spec_id AND p.deleted_at IS NULL
    JOIN data_sources d ON d.id = b.data_source_id
    JOIN project_environments pe ON pe.id = b.project_environment_id
    JOIN environments e ON e.id = pe.environment_id
    WHERE b.organization_id = sqlc.arg('organization_id')
      AND b.project_environment_id = sqlc.arg('project_environment_id')
      AND b.data_source_id = sqlc.arg('data_source_id')
      AND b.data_source_ref_id = sqlc.arg('data_source_ref_id')
      AND d.type = 'postgres' AND d.is_active AND d.deleted_at IS NULL
      AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
    FOR SHARE OF b, p, d, pe, e
)
SELECT pg_catalog.sha256(pg_catalog.uuid_send(o.claim_token))::bytea AS token_digest, c.end_lsn
FROM postgres_capture_owners o
JOIN postgres_capture_checkpoints c ON c.generation = o.generation AND c.organization_id = o.organization_id
JOIN eligible ON eligible.id = o.binding_id AND eligible.slug = o.pipeline_slug
WHERE o.organization_id = sqlc.arg('organization_id')
  AND o.project_environment_id = sqlc.arg('project_environment_id')
  AND o.pipeline_version_id = sqlc.arg('pipeline_version_id')::bigint
  AND o.data_source_id = sqlc.arg('data_source_id')
  AND o.data_source_ref_id = sqlc.arg('data_source_ref_id')
  AND o.source_step_slug = sqlc.arg('source_step_slug')
  AND o.system_id = sqlc.arg('system_id') AND o.slot_name = sqlc.arg('slot_name')
  AND o.binding_id = sqlc.arg('binding_id') AND o.source_digest = sqlc.arg('source_digest')
  AND o.generation = sqlc.arg('generation') AND o.claim_token IS NOT NULL;

-- name: ClaimPostgresCapture :one
WITH eligible AS MATERIALIZED (
    SELECT b.id, p.slug
    FROM data_source_bindings b
    JOIN pipeline_specs p ON p.id = b.pipeline_spec_id AND p.deleted_at IS NULL
    JOIN data_sources d ON d.id = b.data_source_id
    JOIN credentials c ON c.organization_id = d.organization_id AND c.id = d.credential_id
    JOIN project_environments pe ON pe.id = b.project_environment_id
    JOIN environments e ON e.id = pe.environment_id
    WHERE b.organization_id = sqlc.arg('organization_id')
      AND b.project_environment_id = sqlc.arg('project_environment_id')
      AND b.data_source_id = sqlc.arg('data_source_id')
      AND b.data_source_ref_id = sqlc.arg('data_source_ref_id')
      AND d.type = 'postgres' AND d.is_active AND d.deleted_at IS NULL
      AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
    FOR SHARE OF b, p, d, c, pe, e
)
UPDATE postgres_capture_owners AS o
SET claim_token = gen_random_uuid()
FROM eligible
WHERE o.organization_id = sqlc.arg('organization_id')
  AND o.project_environment_id = sqlc.arg('project_environment_id')
  AND o.pipeline_version_id = sqlc.arg('pipeline_version_id')::bigint
  AND o.data_source_id = sqlc.arg('data_source_id')
  AND o.data_source_ref_id = sqlc.arg('data_source_ref_id')
  AND o.source_step_slug = sqlc.arg('source_step_slug')
  AND o.system_id = sqlc.arg('system_id') AND o.slot_name = sqlc.arg('slot_name')
  AND o.binding_id = sqlc.arg('binding_id') AND o.source_digest = sqlc.arg('source_digest')
  AND o.generation = sqlc.arg('generation')
  AND ((o.claim_token IS NULL AND sqlc.narg('previous_digest')::bytea IS NULL)
       OR pg_catalog.sha256(pg_catalog.uuid_send(o.claim_token)) = sqlc.narg('previous_digest')::bytea)
  AND eligible.id = o.binding_id AND eligible.slug = o.pipeline_slug
RETURNING o.claim_token;

-- name: ReleasePostgresCapture :execrows
UPDATE postgres_capture_owners SET claim_token = NULL
WHERE organization_id = sqlc.arg('organization_id')
  AND generation = sqlc.arg('generation')
  AND claim_token = sqlc.arg('claim_token');

-- name: ReadPostgresCaptureCheckpoint :one
WITH eligible AS MATERIALIZED (
    SELECT o.generation
    FROM postgres_capture_owners o
    JOIN data_source_bindings b ON b.id = o.binding_id
        AND b.organization_id = o.organization_id AND b.project_environment_id = o.project_environment_id
        AND b.data_source_id = o.data_source_id AND b.data_source_ref_id = o.data_source_ref_id
    JOIN pipeline_specs p ON p.id = b.pipeline_spec_id AND p.slug = o.pipeline_slug
    JOIN data_sources d ON d.id = b.data_source_id
    JOIN project_environments pe ON pe.id = b.project_environment_id
    JOIN environments e ON e.id = pe.environment_id
    WHERE o.organization_id = sqlc.arg('organization_id')
      AND o.generation = sqlc.arg('generation')
      AND o.claim_token = sqlc.arg('claim_token')
      AND o.pipeline_version_id IS NOT NULL AND p.deleted_at IS NULL
      AND d.type = 'postgres' AND d.is_active AND d.deleted_at IS NULL
      AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
    FOR SHARE OF o, b, p, d, pe, e
)
SELECT c.end_lsn, c.ciphertext
FROM eligible
LEFT JOIN postgres_capture_checkpoints c ON c.generation = eligible.generation;

-- name: SavePostgresCaptureCheckpoint :execrows
WITH eligible AS MATERIALIZED (
    SELECT o.generation, o.organization_id, o.binding_id
    FROM postgres_capture_owners o
    JOIN data_source_bindings b ON b.id = o.binding_id
        AND b.organization_id = o.organization_id AND b.project_environment_id = o.project_environment_id
        AND b.data_source_id = o.data_source_id AND b.data_source_ref_id = o.data_source_ref_id
    JOIN pipeline_specs p ON p.id = b.pipeline_spec_id AND p.slug = o.pipeline_slug
    JOIN data_sources d ON d.id = b.data_source_id
    JOIN project_environments pe ON pe.id = b.project_environment_id
    JOIN environments e ON e.id = pe.environment_id
    WHERE o.organization_id = sqlc.arg('organization_id')
      AND o.generation = sqlc.arg('generation')
      AND o.claim_token = sqlc.arg('claim_token')
      AND o.pipeline_version_id IS NOT NULL AND p.deleted_at IS NULL
      AND d.type = 'postgres' AND d.is_active AND d.deleted_at IS NULL
      AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
    FOR SHARE OF o, b, p, d, pe, e
)
INSERT INTO postgres_capture_checkpoints AS checkpoint (
    generation, organization_id, binding_id, end_lsn, ciphertext
)
SELECT eligible.generation, eligible.organization_id, eligible.binding_id,
       sqlc.arg('end_lsn')::bytea, sqlc.arg('ciphertext')::bytea
FROM eligible
WHERE sqlc.arg('expected_lsn')::bytea < sqlc.arg('end_lsn')::bytea
  AND (sqlc.arg('expected_lsn')::bytea = decode('0000000000000000', 'hex')
       OR EXISTS (
           SELECT 1 FROM postgres_capture_checkpoints prior
           WHERE prior.generation = eligible.generation AND prior.end_lsn = sqlc.arg('expected_lsn')
       ))
ON CONFLICT (generation) DO UPDATE
SET end_lsn = EXCLUDED.end_lsn, ciphertext = EXCLUDED.ciphertext
WHERE checkpoint.end_lsn = sqlc.arg('expected_lsn')
  AND checkpoint.end_lsn < EXCLUDED.end_lsn;

-- name: LockPostgresCaptureRecovery :one
-- The replacement already holds the owner row. Lock the batch as well so
-- a repeatable-read snapshot cannot hide a save that finished while waiting.
SELECT c.end_lsn, c.ciphertext
FROM postgres_capture_checkpoints c
JOIN postgres_capture_owners o ON o.generation = c.generation AND o.organization_id = c.organization_id
WHERE o.organization_id = sqlc.arg('organization_id')
  AND o.generation = sqlc.arg('generation')
  AND o.claim_token = sqlc.arg('claim_token')
FOR SHARE OF c, o;

-- name: VerifyPostgresCaptureRun :one
-- The run writer has just inserted or completed this run in its transaction.
-- Match both the caller's slugs and the durable claim's numeric scope.
SELECT EXISTS (
    SELECT 1
    FROM postgres_capture_owners o
    JOIN data_source_refs ref ON ref.id = o.data_source_ref_id AND ref.slug = sqlc.arg('ref_slug')
    JOIN organizations org ON org.id = o.organization_id
    JOIN projects p ON p.organization_id = org.id AND p.id = o.project_id
    JOIN project_environments pe ON pe.organization_id = org.id
        AND pe.project_id = p.id AND pe.id = o.project_environment_id
    JOIN environments e ON e.organization_id = org.id AND e.id = pe.environment_id
    JOIN pipeline_runs r ON r.project_id = p.id AND r.project_environment_id = pe.id
        AND r.pipeline_slug = o.pipeline_slug AND r.pipeline_version_id = o.pipeline_version_id
    WHERE o.organization_id = sqlc.arg('organization_id')
      AND o.generation = sqlc.arg('generation')
      AND o.claim_token = sqlc.arg('claim_token')
      AND o.source_step_slug = sqlc.arg('source_step_slug')
      AND org.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
      AND e.slug = sqlc.arg('environment_slug')
      AND r.run_slug = sqlc.arg('run_slug') AND r.pipeline_slug = sqlc.arg('pipeline_slug')
      AND r.pipeline_version_id = sqlc.arg('pipeline_version_id')::bigint
      AND r.status = 'succeeded' AND r.ended_at IS NOT NULL
      AND r.replay_of_run_slug IS NULL AND r.replay_from_step IS NULL
      AND r.run_mode = 'full' AND r.backfill_series_slug IS NULL
      AND r.source_retry_of_run_slug IS NULL AND r.source_attempt_number = 1
) AS matches;

-- name: VerifyPostgresCaptureScope :one
-- Check the logical source against the enrolled binding before dispatch.
-- Require an idle owner before claiming, then the exact reader token.
SELECT EXISTS (
    SELECT 1
    FROM postgres_capture_owners o
    JOIN organizations org ON org.id = o.organization_id
    JOIN projects p ON p.organization_id = org.id AND p.id = o.project_id
    JOIN project_environments pe ON pe.organization_id = org.id AND pe.project_id = p.id
        AND pe.id = o.project_environment_id AND pe.deleted_at IS NULL
    JOIN environments e ON e.organization_id = org.id AND e.id = pe.environment_id AND e.deleted_at IS NULL
    JOIN data_source_bindings b ON b.id = o.binding_id AND b.organization_id = org.id
        AND b.project_environment_id = pe.id AND b.data_source_id = o.data_source_id
        AND b.data_source_ref_id = o.data_source_ref_id
    JOIN data_source_refs ref ON ref.id = b.data_source_ref_id AND ref.pipeline_spec_id = b.pipeline_spec_id
    JOIN pipeline_specs spec ON spec.id = b.pipeline_spec_id AND spec.project_id = p.id
        AND spec.slug = o.pipeline_slug AND spec.deleted_at IS NULL
    JOIN data_sources d ON d.id = b.data_source_id AND d.organization_id = org.id
        AND d.type = 'postgres' AND d.is_active AND d.deleted_at IS NULL
    WHERE o.organization_id = sqlc.arg('organization_id')
      AND o.project_environment_id = sqlc.arg('project_environment_id')::bigint
      AND o.data_source_id = sqlc.arg('data_source_id')::bigint
      AND o.data_source_ref_id = sqlc.arg('data_source_ref_id')
      AND o.generation = sqlc.arg('generation')
      AND o.claim_token IS NOT DISTINCT FROM sqlc.narg('claim_token')::uuid
      AND o.system_id = sqlc.arg('system_id') AND o.slot_name = sqlc.arg('slot_name')
      AND o.binding_id = sqlc.arg('binding_id') AND o.source_digest = sqlc.arg('source_digest')
      AND o.source_step_slug = sqlc.arg('source_step_slug')
      AND org.slug = sqlc.arg('org_slug') AND p.slug = sqlc.arg('project_slug')
      AND e.slug = sqlc.arg('environment_slug') AND ref.slug = sqlc.arg('ref_slug')
      AND o.pipeline_slug = sqlc.arg('pipeline_slug')
      AND o.pipeline_version_id = sqlc.arg('pipeline_version_id')::bigint
) AS matches;

-- name: ConfigurePipelineResult :execrows
INSERT INTO pipeline_result_policies(organization_id,project_id,project_environment_id,pipeline_slug,policy)
SELECT organization_id,project_id,project_environment_id,pipeline,sqlc.arg('policy')::jsonb
FROM pipeline_result_targets WHERE org=sqlc.arg('org') AND project=sqlc.arg('project')
 AND environment=sqlc.arg('environment') AND pipeline=sqlc.arg('pipeline')
ON CONFLICT (project_environment_id,pipeline_slug) DO UPDATE SET policy=excluded.policy;

-- name: DisablePipelineResult :exec
DELETE FROM pipeline_result_policies r USING pipeline_result_targets t
WHERE t.project_environment_id=r.project_environment_id AND t.pipeline=r.pipeline_slug
 AND t.org=sqlc.arg('org') AND t.project=sqlc.arg('project')
 AND t.environment=sqlc.arg('environment') AND t.pipeline=sqlc.arg('pipeline');

-- name: LockPipelineResult :one
SELECT r.policy,r.manifest,r.project_environment_id,r.version_id
FROM pipeline_results r JOIN pipeline_result_targets t ON t.project_environment_id=r.project_environment_id AND t.pipeline=r.pipeline_slug
JOIN pipeline_runs pr ON pr.project_environment_id=r.project_environment_id AND pr.run_slug=r.run_slug
WHERE t.org=sqlc.arg('org') AND t.project=sqlc.arg('project')
 AND t.environment=sqlc.arg('environment') AND t.pipeline=sqlc.arg('pipeline')
 AND r.run_slug=sqlc.arg('attempt') AND r.state='staging' AND pr.status='running'
FOR SHARE OF pr FOR UPDATE OF r;

-- name: RecordPipelineResult :execrows
UPDATE pipeline_results r SET manifest=jsonb_set(manifest,ARRAY[sqlc.arg('output')::text],sqlc.arg('entry')::jsonb),
 payloads=CASE WHEN sqlc.arg('stage')::boolean THEN jsonb_set(payloads,ARRAY[sqlc.arg('output')::text],sqlc.arg('rows_data')::jsonb) ELSE payloads END
FROM pipeline_result_targets t WHERE t.project_environment_id=r.project_environment_id AND t.pipeline=r.pipeline_slug
 AND t.org=sqlc.arg('org') AND t.project=sqlc.arg('project') AND t.environment=sqlc.arg('environment')
 AND t.pipeline=sqlc.arg('pipeline') AND r.run_slug=sqlc.arg('attempt') AND r.state='staging';

-- name: DeletePipelineResult :execrows
UPDATE pipeline_results r SET state='deleted',payloads='{}'
FROM pipeline_result_targets t WHERE r.state <> 'staging' AND t.project_environment_id=r.project_environment_id AND t.pipeline=r.pipeline_slug
 AND t.org=sqlc.arg('org') AND t.project=sqlc.arg('project') AND t.environment=sqlc.arg('environment')
 AND t.pipeline=sqlc.arg('pipeline') AND r.run_slug=sqlc.arg('attempt');

-- name: PipelineResultStatus :one
SELECT CASE WHEN r.state='available' AND r.expires_at<=clock_timestamp() THEN 'expired' ELSE r.state END::text AS status,
 r.result_id,r.captured_at,r.expires_at,r.policy
FROM pipeline_results r JOIN pipeline_result_targets t ON t.project_environment_id=r.project_environment_id AND t.pipeline=r.pipeline_slug
WHERE t.org=sqlc.arg('org') AND t.project=sqlc.arg('project')
 AND t.environment=sqlc.arg('environment') AND t.pipeline=sqlc.arg('pipeline') AND r.run_slug=sqlc.arg('attempt');

-- name: PurgePipelineResults :exec
UPDATE pipeline_results r SET payloads='{}',state=CASE WHEN expires_at<=clock_timestamp() THEN 'expired' ELSE 'deleted' END
FROM organizations o WHERE o.id=r.organization_id AND o.slug=sqlc.arg('org')
AND r.state IN ('available','staging') AND (r.expires_at<=clock_timestamp()
 OR NOT EXISTS (SELECT FROM pipeline_result_targets t WHERE t.project_environment_id=r.project_environment_id AND t.pipeline=r.pipeline_slug)
 OR (r.state='staging' AND NOT EXISTS (SELECT FROM pipeline_runs pr WHERE pr.project_environment_id=r.project_environment_id AND pr.run_slug=r.run_slug AND pr.status IN ('queued','running'))));

-- name: CurrentPipelineResult :one
SELECT r.manifest,r.policy,r.captured_at,r.expires_at,r.version_id
FROM pipeline_results r JOIN pipeline_result_targets t ON t.project_environment_id=r.project_environment_id AND t.pipeline=r.pipeline_slug
WHERE t.org=sqlc.arg('org') AND t.project=sqlc.arg('project')
 AND t.environment=sqlc.arg('environment') AND t.pipeline=sqlc.arg('pipeline') AND r.run_slug=sqlc.arg('attempt')
 AND r.result_id=sqlc.arg('result_id') AND r.state='available' AND r.expires_at>clock_timestamp()
FOR SHARE OF r;

-- name: ReleasePipelineResult :one
SELECT r.payloads FROM pipeline_results r JOIN pipeline_result_targets t ON t.project_environment_id=r.project_environment_id AND t.pipeline=r.pipeline_slug
WHERE t.org=sqlc.arg('org') AND t.project=sqlc.arg('project')
 AND t.environment=sqlc.arg('environment') AND t.pipeline=sqlc.arg('pipeline') AND r.run_slug=sqlc.arg('attempt')
 AND r.result_id=sqlc.arg('result_id') AND r.state='available' AND r.expires_at>clock_timestamp();

-- name: LockPipelineResultOrigin :one
-- Recovery may use a failed attempt's row-free receipt, never a revoked result.
SELECT r.manifest FROM pipeline_results r
JOIN pipeline_result_targets t ON t.project_environment_id=r.project_environment_id AND t.pipeline=r.pipeline_slug
WHERE t.org=sqlc.arg('org') AND t.project=sqlc.arg('project')
 AND t.environment=sqlc.arg('environment') AND t.pipeline=sqlc.arg('pipeline')
 AND r.run_slug=sqlc.arg('attempt') AND r.state IN ('available','staging','failed','unavailable','no_op')
 AND (r.expires_at IS NULL OR r.expires_at>clock_timestamp())
FOR SHARE OF r;

-- name: LockApplicationProject :one
SELECT id FROM projects WHERE organization_id=sqlc.arg('organization_id') AND id=sqlc.arg('project_id') FOR UPDATE;

-- name: ApplicationFamily :many
SELECT a.id, a.project_environment_id, e.slug AS environment, e.id AS environment_id,
       coalesce(p.generation,0)::bigint AS generation, coalesce(p.revision_digest,'')::text AS revision
FROM application_targets a
JOIN project_environments pe ON pe.id=a.project_environment_id
JOIN environments e ON e.id=pe.environment_id
LEFT JOIN LATERAL (
    SELECT generation, revision_digest FROM application_publications
    WHERE organization_id=a.organization_id AND target_id=a.id AND outcome='applied'
    ORDER BY generation DESC LIMIT 1
) p ON true
WHERE a.organization_id=sqlc.arg('organization_id') AND a.project_id=sqlc.arg('project_id')
  AND a.slug=sqlc.arg('slug') AND a.retired_at IS NULL
ORDER BY a.id FOR UPDATE OF a;

-- name: ApplicationJournal :many
SELECT request_key,request_digest,actor,operation,generation,previous_digest,revision_digest,outcome,recorded_at FROM application_publications
WHERE organization_id=sqlc.arg('organization_id') AND target_id=sqlc.arg('target_id')
 AND project_id=sqlc.arg('project_id') AND project_environment_id=sqlc.arg('attachment')
ORDER BY sequence_no DESC;

-- name: RecordApplicationPublication :one
INSERT INTO application_publications (organization_id, project_id, project_environment_id, target_id,
request_key, request_digest, actor, operation, generation, previous_digest, revision_digest, snapshot, outcome)
VALUES (sqlc.arg('organization_id'),sqlc.arg('project_id'),sqlc.arg('attachment'),sqlc.arg('target_id'),
sqlc.arg('request_key'),sqlc.arg('request_digest'),sqlc.arg('actor'),sqlc.arg('operation'),sqlc.arg('generation'),
sqlc.arg('previous_digest'),sqlc.arg('revision_digest'),sqlc.arg('snapshot'),sqlc.arg('outcome'))
RETURNING recorded_at;

-- name: RetireApplicationTargets :execrows
UPDATE application_targets SET retired_at=clock_timestamp()
WHERE organization_id=sqlc.arg('organization_id') AND project_id=sqlc.arg('project_id')
 AND slug=sqlc.arg('slug') AND retired_at IS NULL;

-- name: ApplicationSnapshot :one
SELECT snapshot FROM application_publications
WHERE organization_id=sqlc.arg('organization_id') AND target_id=sqlc.arg('target_id')
 AND project_id=sqlc.arg('project_id') AND project_environment_id=sqlc.arg('attachment')
 AND generation=sqlc.arg('generation') AND outcome='applied' AND revision_digest<>'';

-- name: ActiveApplicationRevision :one
SELECT p.generation,p.revision_digest,p.snapshot FROM application_publications p
JOIN application_targets a ON a.id=p.target_id AND a.retired_at IS NULL
JOIN project_environments pe ON pe.id=a.project_environment_id AND pe.deleted_at IS NULL
JOIN environments e ON e.id=pe.environment_id AND e.deleted_at IS NULL
WHERE p.organization_id=sqlc.arg('organization_id') AND p.target_id=sqlc.arg('target_id')
 AND p.project_id=sqlc.arg('project_id') AND p.project_environment_id=sqlc.arg('attachment')
 AND p.outcome='applied' AND a.slug=sqlc.arg('slug')
ORDER BY p.generation DESC LIMIT 1;

-- name: ApplicationRepository :one
SELECT d.id AS source_id, d.config #>> '{repository,id}' AS provider_id,
 coalesce(p.pipeline_backend_repo,'')::text AS remote_name,
 coalesce(p.pipeline_backend_tracked_branch,'')::text AS branch,
 coalesce(p.pipeline_backend_pipeline_dir,'')::text AS pipeline_dir
FROM projects p JOIN data_sources d ON d.id=p.pipeline_backend_data_source_id AND d.organization_id=p.organization_id
WHERE p.organization_id=sqlc.arg('organization_id') AND p.id=sqlc.arg('project_id')
 AND d.slug=sqlc.arg('source') AND d.type='github' AND d.is_active AND d.deleted_at IS NULL;

-- name: RegisterApplicationTarget :one
INSERT INTO application_targets(organization_id,project_id,project_environment_id,slug)
SELECT pe.organization_id,pe.project_id,pe.id,sqlc.arg('app')::varchar
FROM project_environments pe JOIN environments e ON e.id=pe.environment_id
WHERE pe.organization_id=sqlc.arg('organization_id') AND pe.project_id=sqlc.arg('project_id')
 AND pe.id=sqlc.arg('attachment') AND pe.environment_id=sqlc.arg('environment_id')
 AND e.slug=sqlc.arg('environment') AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
RETURNING id;

-- name: SaveApplicationQueryApproval :exec
INSERT INTO application_query_approvals (organization_id,project_id,project_environment_id,target_id,dataset,revision,approval,approved_by)
VALUES(sqlc.arg('organization_id'),sqlc.arg('project_id'),sqlc.arg('attachment'),sqlc.arg('target_id'),
 sqlc.arg('dataset'),sqlc.arg('revision'),sqlc.arg('approval'),sqlc.arg('actor'));

-- name: CurrentApplicationQueryApproval :one
SELECT approval FROM application_query_approvals
WHERE organization_id=sqlc.arg('organization_id') AND project_id=sqlc.arg('project_id')
 AND project_environment_id=sqlc.arg('attachment') AND target_id=sqlc.arg('target_id')
 AND dataset=sqlc.arg('dataset') AND revision=sqlc.arg('revision') AND withdrawn_at IS NULL;

-- name: WithdrawApplicationQueryApproval :execrows
UPDATE application_query_approvals SET withdrawn_by=sqlc.arg('actor')::text,withdrawn_at=clock_timestamp()
WHERE organization_id=sqlc.arg('organization_id') AND project_id=sqlc.arg('project_id')
 AND project_environment_id=sqlc.arg('attachment') AND target_id=sqlc.arg('target_id')
 AND dataset=sqlc.arg('dataset') AND revision=sqlc.arg('revision') AND withdrawn_at IS NULL;

-- name: ApplicationCaptureBinding :one
SELECT p.id AS producer_id,v.spec_hash,c.policy AS capture_policy,
 coalesce(o.id,0)::bigint AS output_id,coalesce(o.policy,''::bytea)::bytea AS output_policy
FROM pipeline_result_policies c JOIN pipeline_specs p ON p.project_id=c.project_id AND p.slug=c.pipeline_slug
JOIN pipeline_deployments d ON d.project_id=c.project_id AND d.project_environment_id=c.project_environment_id AND d.pipeline_slug=c.pipeline_slug
JOIN pipeline_versions v ON v.id=d.current_version_id AND v.project_id=d.project_id AND v.pipeline_slug=d.pipeline_slug
LEFT JOIN reporting_outputs o ON o.organization_id=c.organization_id AND o.project_environment_id=c.project_environment_id
 AND o.pipeline_spec_id=p.id AND o.slug=sqlc.arg('policy_name')::varchar
WHERE c.organization_id=sqlc.arg('organization_id') AND c.project_id=sqlc.arg('project_id')
 AND c.project_environment_id=sqlc.arg('attachment') AND c.pipeline_slug=sqlc.arg('producer')
 AND p.deleted_at IS NULL AND v.spec_hash<>''
 AND NOT EXISTS (SELECT FROM reporting_output_withdrawals w WHERE w.output_id=o.id);

-- name: LockReceiptRoot :one
-- The root checkpoint serializes planning only. Never wait for a provider in this transaction.
SELECT pc.project_environment_id::bigint AS scope_id, pe.organization_id, p.id AS project_id, e.id AS environment_id, ps.id AS pipeline_id
FROM pipeline_checkpoint pc
JOIN project_environments pe ON pe.id=pc.project_environment_id
JOIN projects p ON p.id=pe.project_id
JOIN organizations o ON o.id=p.organization_id
JOIN environments e ON e.id=pe.environment_id AND e.organization_id=o.id
JOIN pipeline_runs root ON root.project_environment_id=pe.id AND root.run_slug=pc.run_slug
JOIN pipeline_specs ps ON ps.project_id=p.id AND ps.slug=root.pipeline_slug
JOIN pipeline_runs attempt ON attempt.project_environment_id=pe.id AND attempt.run_slug=sqlc.arg('attempt')::text
WHERE o.slug=sqlc.arg('org_slug') AND p.slug=sqlc.arg('project_slug') AND e.slug=sqlc.arg('environment_slug')
 AND pe.deleted_at IS NULL AND e.deleted_at IS NULL AND ps.deleted_at IS NULL
 AND pc.run_slug=sqlc.arg('root_run') AND root.replay_of_run_slug IS NULL
 AND root.pipeline_version_id=sqlc.arg('version_id')::bigint AND root.pipeline_slug=sqlc.arg('pipeline_slug')
 AND root.deployment_resolution_digest=sqlc.arg('plan_digest')::text
 AND pc.deployment_resolution_digest=root.deployment_resolution_digest
 AND attempt.pipeline_version_id=root.pipeline_version_id AND attempt.pipeline_slug=root.pipeline_slug
 AND attempt.deployment_resolution_digest=root.deployment_resolution_digest AND attempt.status='running'
 AND (attempt.id=root.id OR (root.status='failed' AND attempt.replay_of_run_slug=root.run_slug))
FOR UPDATE OF pc FOR SHARE OF root, attempt;

-- name: ReserveReceiptStep :execrows
INSERT INTO pipeline_sink_effects(project_environment_id,run_slug,sink_step_slug,idempotency_key,
 idempotency_class,replay_method,replay_decision,state,owner_run_slug,receipt_claim,receipt_target,receipt_digest,receipt_generation)
SELECT pe.id,sqlc.arg('root_run')::text,sqlc.arg('step'),sqlc.arg('effect_key'),'deduplicated_by_ledger',
 'postgres_receipt','pending','pending',sqlc.arg('root_run'),sqlc.arg('claim')::uuid,sqlc.arg('target')::text,sqlc.arg('digest')::text,1
FROM project_environments pe WHERE pe.id=sqlc.arg('scope_id')::bigint AND pe.organization_id=sqlc.arg('organization_id')
ON CONFLICT DO NOTHING;

-- name: LockReceiptSteps :many
SELECT se.sink_step_slug, se.state, se.receipt_claim, se.receipt_generation, se.idempotency_key,
 se.receipt_target, se.receipt_digest, se.owner_run_slug, previous.status AS previous_status, se.receipt_spent
FROM pipeline_sink_effects se
JOIN project_environments pe ON pe.id=se.project_environment_id
LEFT JOIN pipeline_runs previous ON previous.project_environment_id=pe.id AND previous.run_slug=se.owner_run_slug
WHERE pe.organization_id=sqlc.arg('organization_id') AND pe.id=sqlc.arg('scope_id')::bigint AND se.run_slug=sqlc.arg('root_run')
ORDER BY se.sink_step_slug FOR UPDATE OF se;

-- name: TakeReceiptOwnership :execrows
UPDATE pipeline_sink_effects se SET owner_run_slug=sqlc.arg('attempt')::text, receipt_generation=receipt_generation+1,
 receipt_spent=receipt_spent OR se.state<>'pending', updated_at=clock_timestamp()
FROM project_environments pe
WHERE pe.id=se.project_environment_id AND pe.organization_id=sqlc.arg('organization_id') AND pe.id=sqlc.arg('scope_id')::bigint
 AND se.run_slug=sqlc.arg('root_run') AND se.owner_run_slug=sqlc.arg('previous')::text
 AND se.receipt_generation=sqlc.arg('generation') AND se.receipt_claim IS NOT NULL;

-- name: GuardReceiptStep :one
SELECT se.id, se.state, se.receipt_spent
FROM pipeline_sink_effects se
JOIN project_environments pe ON pe.id=se.project_environment_id
JOIN organizations o ON o.id=pe.organization_id
JOIN environments e ON e.id=pe.environment_id AND e.organization_id=o.id
JOIN pipeline_runs owner ON owner.project_environment_id=pe.id AND owner.run_slug=se.owner_run_slug
JOIN pipeline_checkpoint pc ON pc.project_environment_id=pe.id AND pc.run_slug=se.run_slug
WHERE o.slug=sqlc.arg('org_slug') AND pe.deleted_at IS NULL AND e.deleted_at IS NULL AND owner.status='running'
 AND pc.deployment_resolution_digest=owner.deployment_resolution_digest
 AND se.receipt_claim=sqlc.arg('claim')::uuid AND se.receipt_generation=sqlc.arg('generation')
 AND se.sink_step_slug=sqlc.arg('step') AND se.idempotency_key=sqlc.arg('effect_key')
 AND se.receipt_target=sqlc.arg('target')::text AND se.receipt_digest=sqlc.arg('digest')::text
FOR SHARE OF owner, pc FOR UPDATE OF se;

-- name: TransitionReceiptStep :execrows
UPDATE pipeline_sink_effects se
SET state=sqlc.arg('next_state'), receipt_spent=receipt_spent OR sqlc.arg('consume')::boolean,
    replay_decision=sqlc.arg('decision'), updated_at=clock_timestamp(),
    succeeded_at=CASE WHEN sqlc.arg('next_state')::text='succeeded' THEN COALESCE(succeeded_at,clock_timestamp()) ELSE NULL END
FROM project_environments pe JOIN organizations o ON o.id=pe.organization_id
WHERE pe.id=se.project_environment_id AND o.slug=sqlc.arg('org_slug')
 AND se.id=sqlc.arg('effect_id') AND se.receipt_claim=sqlc.arg('claim')::uuid AND se.receipt_generation=sqlc.arg('generation')
 AND se.state=sqlc.arg('expected_state');
