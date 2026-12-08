-- Match the case-insensitive repository property recognized by Go's JSON decoder.
CREATE OR REPLACE FUNCTION public.project_git_cleanup_static_remote(source_type text, config jsonb)
RETURNS boolean LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, public, pg_temp AS $$
    SELECT source_type IN ('git', 'github', 'gitlab')
        AND NULLIF(btrim(config->>'repo_url'), '') IS NOT NULL
        AND (source_type = 'git' OR NOT EXISTS (
            SELECT 1
            FROM jsonb_object_keys(CASE WHEN jsonb_typeof(config) = 'object' THEN config ELSE '{}'::jsonb END) AS keys(name)
            -- encoding/json folds the long s to S in addition to ASCII case.
            WHERE translate(lower(keys.name COLLATE "C"), 'ſ', 's') = 'repository'
        ));
$$;
