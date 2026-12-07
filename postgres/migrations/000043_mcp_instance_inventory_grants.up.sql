ALTER TABLE mcp_oauth_grants
    ADD COLUMN instance_inventory boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT mcp_oauth_grants_instance_user CHECK (NOT instance_inventory OR user_id IS NOT NULL);

CREATE OR REPLACE VIEW active_mcp_oauth_user_grants AS
SELECT g.grant_id, g.issuer, g.audience, g.client_id, u.slug AS user_slug,
    COALESCE(o.slug, '')::text AS organization_slug,
    u.id AS user_id, COALESCE(m.id, 0)::integer AS member_id, g.operation_scope_keys, g.instance_inventory
FROM mcp_oauth_grants g
LEFT JOIN organization_members m ON m.id = g.member_id
LEFT JOIN organizations o ON o.id = m.organization_id
JOIN users u ON u.id = COALESCE(g.user_id, m.user_id)
WHERE g.revoked_at IS NULL AND g.expires_at > clock_timestamp()
    AND u.verified_at IS NOT NULL AND u.deleted_at IS NULL
    AND u.authentication_version = g.authentication_version
    AND (NOT g.instance_inventory OR u.role = 'super_admin');

CREATE FUNCTION revoke_mcp_instance_inventory_on_role_loss() RETURNS trigger
    LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE mcp_oauth_grants SET revoked_at = clock_timestamp()
    WHERE user_id = NEW.id AND instance_inventory AND revoked_at IS NULL;
    RETURN NEW;
END;
$$;

CREATE TRIGGER revoke_mcp_instance_inventory_on_role_loss
    AFTER UPDATE OF role ON users
    FOR EACH ROW WHEN (OLD.role = 'super_admin' AND NEW.role IS DISTINCT FROM OLD.role)
    EXECUTE FUNCTION revoke_mcp_instance_inventory_on_role_loss();
