-- The highest successful generation is the pointer. A failed operation
-- records its observed generation without superseding the winning event.
ALTER TABLE application_targets ADD UNIQUE (organization_id, project_id, project_environment_id, id);

CREATE TABLE application_publications (
    sequence_no bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    organization_id integer NOT NULL,
    project_id bigint NOT NULL,
    project_environment_id bigint NOT NULL,
    target_id bigint NOT NULL,
    request_key text NOT NULL,
    request_digest text NOT NULL,
    actor text NOT NULL,
    operation text NOT NULL,
    generation bigint NOT NULL,
    previous_digest text NOT NULL,
    revision_digest text NOT NULL,
    snapshot bytea NOT NULL,
    outcome text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (organization_id, target_id, request_key),
    FOREIGN KEY (organization_id, project_id, project_environment_id, target_id)
        REFERENCES application_targets (organization_id, project_id, project_environment_id, id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX application_generation ON application_publications
    (organization_id, target_id, generation) WHERE outcome = 'applied';

CREATE FUNCTION braidplane_admin.preserve_application_publication() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF TG_OP = 'DELETE' AND NOT EXISTS (SELECT FROM public.application_targets WHERE id = OLD.target_id) THEN
        RETURN OLD;
    END IF;
    RAISE check_violation USING MESSAGE = 'application publication history is immutable';
END;
$$;

CREATE TRIGGER immutable_publication BEFORE UPDATE OR DELETE ON application_publications
FOR EACH ROW EXECUTE FUNCTION braidplane_admin.preserve_application_publication();
