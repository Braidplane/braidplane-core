-- An approval is also the immutable grant target. Withdrawal is a separate
-- audit record so it cannot change the approved contract or reuse its address.
CREATE TABLE reporting_outputs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    organization_id integer NOT NULL,
    project_id bigint NOT NULL,
    project_environment_id bigint NOT NULL,
    pipeline_spec_id bigint NOT NULL,
    slug varchar(100) NOT NULL,
    policy bytea NOT NULL,
    approved_by text NOT NULL,
    approved_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (organization_id, id),
    UNIQUE (project_environment_id, slug),
    FOREIGN KEY (organization_id, project_id, project_environment_id)
        REFERENCES project_environments (organization_id, project_id, id) ON DELETE CASCADE,
    FOREIGN KEY (project_id, pipeline_spec_id)
        REFERENCES pipeline_specs (project_id, id) ON DELETE CASCADE
);

CREATE TABLE reporting_output_withdrawals (
    organization_id integer NOT NULL,
    output_id bigint PRIMARY KEY,
    withdrawn_by text NOT NULL,
    withdrawn_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (organization_id, output_id)
        REFERENCES reporting_outputs (organization_id, id) ON DELETE CASCADE
);

CREATE TRIGGER reserve_reporting_output
AFTER INSERT ON reporting_outputs FOR EACH ROW
EXECUTE FUNCTION braidplane_admin.reserve_resource_slug('project_environment_id', 'slug', 'reporting_output_slug');

-- Only parent purges may remove audit history. Deleting a withdrawal
-- directly would reactivate every surviving assignment.
CREATE FUNCTION braidplane_admin.preserve_reporting_history() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF TG_TABLE_NAME = 'reporting_output_withdrawals' THEN
            IF NOT EXISTS (SELECT FROM public.reporting_outputs WHERE id = OLD.output_id) THEN
                RETURN OLD;
            END IF;
        ELSIF NOT EXISTS (SELECT FROM public.project_environments WHERE id = OLD.project_environment_id)
           OR NOT EXISTS (SELECT FROM public.pipeline_specs WHERE id = OLD.pipeline_spec_id) THEN
            RETURN OLD;
        END IF;
    END IF;
    RAISE check_violation USING MESSAGE = 'reporting output history is immutable';
END;
$$;

CREATE TRIGGER immutable_reporting_output BEFORE UPDATE OR DELETE ON reporting_outputs
FOR EACH ROW EXECUTE FUNCTION braidplane_admin.preserve_reporting_history();
CREATE TRIGGER immutable_reporting_withdrawal BEFORE UPDATE OR DELETE ON reporting_output_withdrawals
FOR EACH ROW EXECUTE FUNCTION braidplane_admin.preserve_reporting_history();

DO $migration$
BEGIN
    EXECUTE 'CREATE OR REPLACE VIEW public.authorization_targets AS ' ||
        rtrim(pg_get_viewdef('public.authorization_targets'::regclass), E';\n ') ||
        $view$
        UNION ALL
        SELECT 'reporting_outputs'::text, o.id, o.slug::text, o.organization_id, o.project_id,
               pe.environment_id, NULL::bigint, ''::text, ''::text, ARRAY[]::text[]
        FROM public.reporting_outputs o
        JOIN public.project_environments pe ON pe.id = o.project_environment_id
        JOIN public.environments e ON e.id = pe.environment_id
        JOIN public.pipeline_specs p ON p.id = o.pipeline_spec_id
        WHERE pe.deleted_at IS NULL AND e.deleted_at IS NULL AND p.deleted_at IS NULL
          AND NOT EXISTS (SELECT FROM public.reporting_output_withdrawals w WHERE w.output_id = o.id)
        $view$;
END
$migration$;
