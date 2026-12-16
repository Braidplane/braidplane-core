-- Each current decision belongs to a single saved operation. Purging the
-- operation removes its decision. Unstamped executions predate approval.
CREATE TABLE google_workflow_decisions (
    query_id bigint PRIMARY KEY REFERENCES queries(id) ON DELETE CASCADE,
    decision jsonb NOT NULL,
    digest text NOT NULL
);

ALTER TABLE query_executions ADD COLUMN workflow_digest text NOT NULL DEFAULT '';

-- Never resurrect authority on restore. Keep previously saved copies under
-- normal retention until cleanup, inaccessible without their original digest.
CREATE FUNCTION invalidate_google_workflow_use() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
    DELETE FROM public.google_workflow_decisions d USING public.queries q
    WHERE d.query_id = q.id AND q.data_source_id = OLD.id;
    RETURN NEW;
END;
$$;

CREATE TRIGGER invalidate_google_workflow_use
AFTER UPDATE OF deleted_at, is_active, credential_id, connection_test_revision, type ON data_sources
FOR EACH ROW WHEN (OLD.type IN ('google_workspace', 'bigquery') AND
    (OLD.deleted_at IS DISTINCT FROM NEW.deleted_at OR OLD.is_active <> NEW.is_active OR
     OLD.credential_id <> NEW.credential_id OR OLD.connection_test_revision <> NEW.connection_test_revision OR OLD.type <> NEW.type))
EXECUTE FUNCTION invalidate_google_workflow_use();
