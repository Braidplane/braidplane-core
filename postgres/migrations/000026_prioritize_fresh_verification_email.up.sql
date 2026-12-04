BEGIN;

-- Take the table lock before touching rows that the worker or account removal may lock.
LOCK TABLE public.river_job IN EXCLUSIVE MODE;

CREATE FUNCTION public.normalize_email_job_priority() RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    -- A snoozed first attempt returns to the queue with attempt zero.
    IF coalesce(NEW.args->>'type', '') NOT IN ('verification', 'password_reset', 'session_mfa')
        OR (NEW.args->>'type' = 'verification' AND NOT (NEW.args ? 'verification_expires_at'))
        OR (NEW.attempt > 0 AND NEW.state <> 'running')
    THEN
        NEW.priority := 2;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER normalize_email_job_priority
BEFORE INSERT OR UPDATE OF state ON public.river_job
FOR EACH ROW WHEN (NEW.kind = 'email_send' AND NEW.priority = 1)
EXECUTE FUNCTION public.normalize_email_job_priority();

-- River defaults existing jobs to priority 1. Reserve it for first attempts at account mail.
UPDATE public.river_job
SET priority = 2
WHERE kind = 'email_send' AND priority = 1
    AND state IN ('available', 'pending', 'retryable', 'running', 'scheduled')
    AND NOT (attempt = 0 AND coalesce(args->>'type', '') IN ('password_reset', 'session_mfa'));

COMMIT;
