-- A grant follows an application through renames within an attached environment.
-- Retiring and recreating the same slug allocates a different grant target.
CREATE TABLE application_targets (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    organization_id integer NOT NULL,
    project_id bigint NOT NULL,
    project_environment_id bigint NOT NULL,
    slug varchar(100) NOT NULL,
    retired_at timestamptz,
    FOREIGN KEY (organization_id, project_id, project_environment_id)
        REFERENCES project_environments (organization_id, project_id, id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX application_targets_active_slug
    ON application_targets (project_environment_id, slug) WHERE retired_at IS NULL;

-- Preserve the view identity and its dependent locators.
DO $migration$
BEGIN
    EXECUTE 'CREATE OR REPLACE VIEW public.authorization_targets AS ' ||
        rtrim(pg_get_viewdef('public.authorization_targets'::regclass), E';\n ') ||
        $view$
        UNION ALL
        SELECT 'applications'::text, a.id, a.slug::text, a.organization_id, a.project_id,
               pe.environment_id, NULL::bigint, ''::text, ''::text, ARRAY[]::text[]
        FROM public.application_targets a
        JOIN public.project_environments pe ON pe.id = a.project_environment_id
        JOIN public.environments e ON e.id = pe.environment_id
        WHERE a.retired_at IS NULL AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
        $view$;
END
$migration$;
