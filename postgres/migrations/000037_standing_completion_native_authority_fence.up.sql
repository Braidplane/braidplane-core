-- Exclude standing completion revisions from native editor authority until
-- the originating grant or registration is bound to the execution path.
CREATE OR REPLACE FUNCTION public.pipeline_completion_scoped_authority(
    org_id bigint, env_id bigint, configuration jsonb, accepted boolean
) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
    editor_id text := configuration->>'completion_editor_id';
    actor_type text := configuration->>'updated_by_actor_type';
    actor_slug text := configuration->>'updated_by_actor_slug';
    member_key integer;
    machine_key bigint;
    assigned_role integer;
    locked_grants bigint[];
    locked_permissions integer[];
    user_slug text := '';
    key_slug text := '';
    org_name text;
    project_name text;
    environment_name text;
    trigger_facts jsonb;
    upstream_facts jsonb;
    downstream_facts jsonb;
BEGIN
    -- Closure, admission and artifact checks use this native editor resolver.
    -- A retained standing revision requires its own live originating authority.
    IF EXISTS (
        SELECT 1 FROM public.pipeline_trigger_delegations origin
        JOIN public.pipeline_triggers trigger ON trigger.id = origin.pipeline_trigger_id
        JOIN public.project_environments environment ON environment.id = trigger.project_environment_id
            AND environment.project_id = trigger.project_id AND environment.organization_id = org_id
        WHERE trigger.project_environment_id = env_id AND trigger.trigger_type = 'completion'
            AND (origin.pipeline_trigger_id, origin.trigger_revision) =
                ((configuration->>'id')::bigint, (configuration->>'revision')::bigint)
    ) THEN
        RETURN jsonb_build_object('valid', false);
    END IF;

    SELECT o.slug, p.slug, e.slug INTO org_name, project_name, environment_name
    FROM project_environments pe
    JOIN projects p ON p.id = pe.project_id
    JOIN organizations o ON o.id = p.organization_id
    JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
    WHERE o.id = org_id AND pe.id = env_id;

    IF actor_type = 'user' THEN
        user_slug := actor_slug;
        SELECT m.id, m.role_id INTO member_key, assigned_role
        FROM organization_members m JOIN users u ON u.id = m.user_id
        WHERE m.organization_id = org_id AND u.slug = actor_slug AND editor_id = 'member:' || m.id
        FOR SHARE OF m, u;
    ELSIF actor_type = 'api_key' THEN
        key_slug := actor_slug;
        SELECT k.id, k.role_id INTO machine_key, assigned_role
        FROM api_keys k WHERE k.organization_id = org_id AND k.slug = actor_slug AND editor_id = 'api_key:' || k.id
        FOR SHARE;
    END IF;
    IF member_key IS NULL AND machine_key IS NULL THEN
        RETURN jsonb_build_object('valid', false);
    END IF;

    -- Only rows held until commit may contribute, even if later statements see new grants.
    locked_grants := ARRAY(SELECT g.id FROM authorization_scoped_grants g WHERE g.organization_id = org_id
        AND (g.member_id = member_key OR g.api_key_id = machine_key) ORDER BY g.id FOR SHARE);
    PERFORM 1 FROM roles r WHERE r.organization_id = org_id AND
        (r.id = assigned_role OR r.id IN (SELECT g.role_id FROM authorization_scoped_grants g WHERE g.id = ANY(locked_grants)))
        ORDER BY r.id FOR SHARE;
    locked_permissions := ARRAY(SELECT rp.id FROM role_permissions rp JOIN permissions pm ON pm.id = rp.permission_id
        WHERE rp.role_id = assigned_role OR rp.role_id IN (SELECT g.role_id FROM authorization_scoped_grants g WHERE g.id = ANY(locked_grants))
        ORDER BY rp.id FOR SHARE OF rp, pm);

    upstream_facts := authorization_facts(org_name, user_slug, key_slug, 'pipelines',
        configuration#>>'{completion_config,upstream_pipeline_slug}', project_name, '', '', '', locked_grants, locked_permissions);
    downstream_facts := authorization_facts(org_name, user_slug, key_slug, 'deployed_pipelines',
        configuration->>'pipeline_slug', project_name, environment_name, '', '', locked_grants, locked_permissions);
    IF EXISTS (SELECT 1 FROM pipeline_triggers t WHERE t.project_environment_id = env_id
        AND (t.id, t.slug, t.revision, t.pipeline_id) = ((configuration->>'id')::bigint, configuration->>'slug',
            (configuration->>'revision')::bigint, (configuration->>'pipeline_id')::bigint)) THEN
        trigger_facts := authorization_facts(org_name, user_slug, key_slug, 'pipeline_triggers',
            configuration->>'slug', project_name, environment_name, '', '', locked_grants, locked_permissions);
    ELSIF accepted THEN
        -- An accepted child survives trigger replacement, edits or deletion if its actor still has inherited authority.
        trigger_facts := authorization_facts(org_name, user_slug, key_slug, 'project_environments',
            '', project_name, environment_name, '', '', locked_grants, locked_permissions) - 'target_id';
    END IF;
    RETURN jsonb_build_object(
        'valid', COALESCE((upstream_facts->>'valid')::boolean, false),
        'principal_id', editor_id,
        'scoped', jsonb_build_object('upstream', upstream_facts, 'trigger', trigger_facts, 'downstream', downstream_facts)
    );
END;
$$;
