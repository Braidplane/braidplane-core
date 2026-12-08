CREATE TABLE public.pipeline_deployment_version_pins (
    deployment_id bigint NOT NULL REFERENCES public.pipeline_deployments(id) ON DELETE CASCADE,
    pipeline_version_id bigint NOT NULL REFERENCES public.pipeline_versions(id) ON DELETE CASCADE,
    deployment_revision bigint NOT NULL CHECK (deployment_revision > 0),
    resolution_id bigint NOT NULL REFERENCES public.pipeline_deployment_resolutions(id) ON DELETE CASCADE,
    PRIMARY KEY (deployment_id, pipeline_version_id)
);

-- previous_resolution_digest belongs to revision - 1 even when previous_version_id
-- still describes an earlier authored version. Use the resolution's authored hash.
INSERT INTO public.pipeline_deployment_version_pins
    (deployment_id, pipeline_version_id, deployment_revision, resolution_id)
SELECT DISTINCT ON (d.id, version.id) d.id, version.id, prior.revision, resolution.id
FROM public.pipeline_deployments d
CROSS JOIN LATERAL (
    VALUES (d.revision, d.current_resolution_digest), (d.revision - 1, d.previous_resolution_digest)
) prior(revision, digest)
JOIN public.pipeline_deployment_resolutions resolution ON
    (resolution.project_id, resolution.project_environment_id, resolution.pipeline_slug, resolution.digest) =
    (d.project_id, d.project_environment_id, d.pipeline_slug, prior.digest)
JOIN public.pipeline_compiled_plans compiled ON
    (compiled.project_id, compiled.pipeline_slug, compiled.digest) =
    (resolution.project_id, resolution.pipeline_slug, resolution.compiled_digest)
JOIN public.pipeline_versions version ON
    (version.project_id, version.pipeline_slug, version.spec_hash) =
    (compiled.project_id, compiled.pipeline_slug, compiled.authored_spec_hash)
WHERE prior.revision > 0 AND (prior.revision < d.revision OR version.id = d.current_version_id)
ORDER BY d.id, version.id, prior.revision DESC;

CREATE FUNCTION public.capture_pipeline_deployment_version_pin() RETURNS trigger
    LANGUAGE plpgsql SET search_path = pg_catalog, public
AS $$
BEGIN
    INSERT INTO public.pipeline_deployment_version_pins
        (deployment_id, pipeline_version_id, deployment_revision, resolution_id)
    SELECT NEW.id, version.id, NEW.revision, resolution.id
    FROM public.pipeline_deployment_resolutions resolution
    JOIN public.pipeline_compiled_plans compiled ON
        (compiled.project_id, compiled.pipeline_slug, compiled.digest) =
        (resolution.project_id, resolution.pipeline_slug, resolution.compiled_digest)
    JOIN public.pipeline_versions version ON
        (version.project_id, version.pipeline_slug, version.spec_hash) =
        (compiled.project_id, compiled.pipeline_slug, compiled.authored_spec_hash)
    WHERE (resolution.project_id, resolution.project_environment_id, resolution.pipeline_slug, resolution.digest) =
        (NEW.project_id, NEW.project_environment_id, NEW.pipeline_slug, NEW.current_resolution_digest)
        AND version.id = NEW.current_version_id
    ON CONFLICT (deployment_id, pipeline_version_id) DO UPDATE SET
        deployment_revision = EXCLUDED.deployment_revision, resolution_id = EXCLUDED.resolution_id
    WHERE EXCLUDED.deployment_revision > pipeline_deployment_version_pins.deployment_revision;
    RETURN NEW;
END;
$$;

CREATE TRIGGER capture_pipeline_deployment_version_pin
    AFTER INSERT OR UPDATE OF current_version_id, current_resolution_digest, revision ON public.pipeline_deployments
    FOR EACH ROW
    WHEN (NEW.current_resolution_digest IS NOT NULL)
    EXECUTE FUNCTION public.capture_pipeline_deployment_version_pin();
