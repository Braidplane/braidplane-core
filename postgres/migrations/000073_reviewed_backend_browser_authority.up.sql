CREATE FUNCTION public.claimed_reviewed_backend_authorization(request_id uuid, expected_claim_token uuid)
RETURNS jsonb
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
WITH authorized_claim AS MATERIALIZED (
    SELECT org.id AS org_id, org.slug AS org_slug, member.slug AS user_slug,
        project.id AS project_id, project.slug AS project_slug, source.id AS source_id, source.slug AS source_slug
    FROM public.execution_requests request
    JOIN public.execution_reviewed_backend_targets target ON target.request_id = request.id
    JOIN public.organizations org ON org.id = request.organization_id
    JOIN public.projects project ON project.organization_id = org.id AND project.id = target.project_id
    JOIN public.data_sources source ON source.organization_id = org.id AND source.id = target.source_id
    JOIN public.users member ON member.id = request.initiating_user_id
    WHERE request.id = $1 AND request.claim_token = $2
        AND request.kind IN ('reviewed_backend_template_bootstrap', 'reviewed_backend_template_snapshot')
        AND public.check_reviewed_backend_dispatch($1, $2)
), resolved AS MATERIALIZED (
    SELECT claim.org_id, scoped.*
    FROM authorized_claim claim CROSS JOIN LATERAL (VALUES
        ('project', 'projects:' || claim.project_id::text,
            ARRAY['*:*', 'projects:*', 'projects:read', 'projects:update', 'pipelines:*', 'pipelines:update'],
            public.authorization_facts(claim.org_slug, claim.user_slug, '', 'projects', claim.project_slug, '', '', '')),
        ('source', 'datasources:' || claim.source_id::text, ARRAY['*:*', 'datasources:*', 'datasources:read'],
            public.authorization_facts(claim.org_slug, claim.user_slug, '', 'datasources', claim.source_slug, '', '', ''))
    ) scoped(kind, target, usable_permissions, facts)
)
SELECT jsonb_object_agg(kind, jsonb_set(facts - 'owner_slug' - 'api_key_role_slug', '{bindings}', COALESCE((
    SELECT jsonb_agg(jsonb_build_object('scope', binding->'scope', 'scope_id', binding->'scope_id', 'permissions', jsonb_build_array(permission)))
    FROM jsonb_array_elements(facts->'bindings') binding
    CROSS JOIN LATERAL jsonb_array_elements_text(binding->'permissions') permission
    WHERE permission = ANY(resolved.usable_permissions)
        AND (binding->>'scope_id' IN (facts->>'organization_id', facts->>'project_id', facts->>'target_id')
            OR (facts->'ancestor_ids') ? (binding->>'scope_id'))
), '[]'::jsonb))) FROM resolved
WHERE facts->>'target_id' = target AND facts->>'organization_id' = org_id::text
HAVING count(*) = 2 AND count(DISTINCT facts->>'principal_id') = 1;
$$;

REVOKE ALL ON FUNCTION public.claimed_reviewed_backend_authorization(uuid, uuid) FROM PUBLIC;
