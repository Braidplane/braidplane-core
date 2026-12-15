-- Older snapshots and attempts have no trustworthy discovery identity.
DELETE FROM schema_metadata sm USING data_sources ds
WHERE ds.id = sm.data_source_id AND ds.type = 'bigquery';

UPDATE data_sources SET schema_import_status = 'not_imported',
    schema_import_error_code = NULL, schema_import_error_message = NULL,
    schema_import_attempt_id = NULL, schema_import_standing_job_id = NULL,
    schema_import_started_at = NULL, schema_import_finished_at = NULL
WHERE type = 'bigquery';

ALTER TABLE schema_metadata ADD COLUMN bigquery_authority bytea;

-- Store only a digest. A token renewal advances the revision but may still
-- complete its own attempt after the worker verifies the renewed credential.
CREATE VIEW bigquery_schema_authority AS
SELECT ds.id AS source_id, sha256(convert_to(jsonb_build_array(
    ds.organization_id, ds.id, ds.connection_test_revision, ds.config, ds.read_only,
    c.id, c.kind, c.member_id, extract(epoch FROM c.updated_at),
    g.account->>'ID', g.scopes
)::text, 'UTF8')) AS binding
FROM data_sources ds
JOIN credentials c ON c.organization_id = ds.organization_id AND c.id = ds.credential_id
LEFT JOIN credential_oauth_grants g ON g.credential_id = c.id
WHERE ds.type = 'bigquery' AND ds.is_active AND ds.deleted_at IS NULL
    AND c.status = 'active' AND c.revoked_at IS NULL
    AND ((c.kind = 'static_secret' AND c.credential_type = 'bigquery')
        OR (c.kind = 'oauth2_grant' AND c.member_id IS NOT NULL AND g.provider = 'bigquery'
            AND btrim(g.account->>'ID') <> '' AND cardinality(g.scopes) > 0));

-- Serialize with the source row lock taken by import publication. This also
-- covers attachment and deactivation performed inside credential queries.
CREATE FUNCTION reset_bigquery_schema() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM public.schema_metadata WHERE data_source_id = OLD.id;
    NEW.schema_import_status := 'not_imported';
    NEW.schema_import_error_code := NULL;
    NEW.schema_import_error_message := NULL;
    NEW.schema_import_attempt_id := NULL;
    NEW.schema_import_standing_job_id := NULL;
    NEW.schema_import_started_at := NULL;
    NEW.schema_import_finished_at := NULL;
    RETURN NEW;
END;
$$;

CREATE TRIGGER reset_bigquery_schema BEFORE UPDATE ON data_sources
FOR EACH ROW WHEN (OLD.type = 'bigquery' AND
    (OLD.credential_id, OLD.config, OLD.read_only, OLD.is_active, OLD.deleted_at)
    IS DISTINCT FROM
    (NEW.credential_id, NEW.config, NEW.read_only, NEW.is_active, NEW.deleted_at))
EXECUTE FUNCTION reset_bigquery_schema();
