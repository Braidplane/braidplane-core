-- A deployment may still point at an earlier resolution while its connection
-- is being replaced. Retire that decision even if the same slug returns later.
CREATE FUNCTION invalidate_google_pipeline_source() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
    DELETE FROM public.google_pipeline_decisions w
    USING public.pipeline_deployments d, public.projects p
    WHERE w.deployment_id = d.id AND p.id = d.project_id
      AND p.organization_id = OLD.organization_id
      AND (w.decision #>> '{scope,source}' = OLD.slug
          OR (w.decision #> '{scope,sinks}') ? OLD.slug);
    RETURN OLD;
END;
$$;

CREATE TRIGGER invalidate_google_pipeline_source
AFTER UPDATE ON data_sources
FOR EACH ROW WHEN (OLD.deleted_at IS DISTINCT FROM NEW.deleted_at
    OR OLD.is_active <> NEW.is_active OR OLD.credential_id <> NEW.credential_id
    OR OLD.config IS DISTINCT FROM NEW.config OR OLD.type <> NEW.type
    OR OLD.connection_test_revision <> NEW.connection_test_revision OR OLD.slug <> NEW.slug)
EXECUTE FUNCTION invalidate_google_pipeline_source();

CREATE TRIGGER remove_google_pipeline_source
BEFORE DELETE ON data_sources FOR EACH ROW EXECUTE FUNCTION invalidate_google_pipeline_source();

CREATE FUNCTION invalidate_google_workflow_credential() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
    DELETE FROM public.google_workflow_decisions w
    USING public.queries q, public.data_sources ds
    WHERE w.query_id = q.id AND q.data_source_id = ds.id
      AND ds.organization_id = OLD.organization_id AND ds.credential_id = OLD.id;
    DELETE FROM public.google_pipeline_decisions w
    USING public.pipeline_deployments d, public.projects p, public.data_sources ds
    WHERE w.deployment_id = d.id AND p.id = d.project_id
      AND p.organization_id = OLD.organization_id AND ds.organization_id = p.organization_id
      AND ds.credential_id = OLD.id AND (w.decision #>> '{scope,source}' = ds.slug
          OR (w.decision #> '{scope,sinks}') ? ds.slug);
    RETURN NEW;
END;
$$;

CREATE TRIGGER invalidate_google_workflow_credential
AFTER UPDATE OF status, revoked_at, rotated_at ON credentials
FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status
    OR OLD.revoked_at IS DISTINCT FROM NEW.revoked_at OR OLD.rotated_at IS DISTINCT FROM NEW.rotated_at)
EXECUTE FUNCTION invalidate_google_workflow_credential();
