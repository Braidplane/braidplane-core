ALTER TABLE users ADD COLUMN pending_invitation_signup boolean NOT NULL DEFAULT false;
CREATE INDEX users_normalized_email_idx ON users (lower(email COLLATE pg_catalog.pg_c_utf8));
CREATE INDEX organization_member_invitations_normalized_pending_email_idx
    ON organization_member_invitations (lower(email COLLATE pg_catalog.pg_c_utf8))
    WHERE status = 'pending';
