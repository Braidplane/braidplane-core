ALTER TABLE credential_oauth_installs
    ADD COLUMN member_id integer,
    ADD FOREIGN KEY (organization_id, member_id)
        REFERENCES organization_members(organization_id, id) ON DELETE CASCADE;
CREATE INDEX member_installs ON credential_oauth_installs(member_id) WHERE member_id IS NOT NULL;

-- Disconnect before departure so attached sources keep a reconnectable credential.
ALTER TABLE credentials
    ADD COLUMN member_id integer,
    ADD FOREIGN KEY (organization_id, member_id)
        REFERENCES organization_members(organization_id, id) ON DELETE RESTRICT,
    ADD CHECK (member_id IS NULL OR (kind = 'oauth2_grant' AND status = 'active'));
CREATE INDEX member_credentials ON credentials(member_id) WHERE member_id IS NOT NULL;

-- No historical membership proof. HTTP grant type is encrypted, so reconnect
-- existing HTTP machine grants once as well.
UPDATE credential_oauth_installs
SET consumed_at = NOW(), updated_at = NOW()
WHERE consumed_at IS NULL AND provider IN ('google_workspace', 'bigquery', 'http');

WITH revoked AS (
    UPDATE credentials c
    SET status = 'revoked', revoked_at = NOW(), updated_at = NOW(),
        failure_code = 'OAUTH_RECONNECT_REQUIRED',
        failure_message = 'Reconnect to confirm grant ownership.'
    FROM credential_oauth_grants g
    WHERE g.credential_id = c.id AND c.status = 'active'
        AND g.provider IN ('google_workspace', 'bigquery', 'http')
    RETURNING c.id, c.organization_id, c.failure_message
), cleared AS (
    UPDATE credential_oauth_grants g SET encrypted_token_set = ''::bytea, updated_at = NOW()
    FROM revoked r WHERE g.credential_id = r.id
)
UPDATE data_sources ds SET is_active = false, test_error = r.failure_message,
    connection_test_revision = ds.connection_test_revision + 1, updated_at = NOW()
FROM revoked r WHERE ds.organization_id = r.organization_id AND ds.credential_id = r.id;
