-- Compare alternate URL forms conservatively when checking ownership of the same files.
CREATE OR REPLACE FUNCTION public.project_git_cleanup_may_share_remote(left_remote text, right_remote text)
RETURNS boolean LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, public, pg_temp AS $$
WITH parsed AS (
    SELECT ordinal, CASE
        WHEN remote ~* '^(https|ssh)://' THEN regexp_match(remote,
            '^(?:https|ssh)://(?:[^/@[:space:]]+@)?([a-z0-9._-]+)(?::[0-9]+)?/(.*)$', 'i')
        WHEN remote LIKE '%@%:%' THEN regexp_match(remote, '^[^/@[:space:]]+@([a-z0-9._-]+):(.*)$', 'i')
        ELSE regexp_match(remote, '^(github[.]com|gitlab[.]com)/(.*)$', 'i')
    END AS parts
    FROM (VALUES (1, btrim(left_remote)), (2, btrim(right_remote))) AS input(ordinal, remote)
), destinations AS (
    -- Ignore transport, port and path case. Git hosts can route those variants to one repository.
    -- An ambiguous path shares ownership with any path on that host.
    SELECT ordinal, CASE rtrim(lower(parts[1]), '.')
        WHEN 'ssh.github.com' THEN 'github.com'
        WHEN 'altssh.gitlab.com' THEN 'gitlab.com'
        ELSE NULLIF(rtrim(lower(parts[1]), '.'), '')
    END AS host,
        CASE WHEN parts[2] !~ '[%?#[:space:]]|(^|/)([.]{1,2}|~[^/]*)(/|$)'
            AND strpos(parts[2], chr(92)) = 0 THEN
            NULLIF(regexp_replace(btrim(regexp_replace(lower(parts[2]), '/+', '/', 'g'), '/'), '[.]git$', ''), '')
        END AS path
    FROM parsed
)
SELECT COALESCE(a.host = b.host AND (a.path IS NULL OR b.path IS NULL OR a.path = b.path), true)
FROM destinations a CROSS JOIN destinations b WHERE (a.ordinal, b.ordinal) = (1, 2);
$$;
