-- A worker may ask only about its live claim. The submitting runtime alone
-- can approve a challenge, using the original caller and workflow context.
CREATE TABLE public.workflow_dispatch_checks (
    request_id uuid PRIMARY KEY REFERENCES public.execution_requests(id) ON DELETE CASCADE,
    claim_token uuid NOT NULL,
    nonce uuid NOT NULL,
    allowed boolean,
    decided_at timestamptz
);

CREATE FUNCTION public.workflow_dispatch_status(req uuid, token uuid, challenge uuid)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public AS $$
DECLARE
    answer boolean;
    decided timestamptz;
BEGIN
    PERFORM 1 FROM public.execution_requests r
      WHERE r.id = req AND r.claim_token = token AND r.state = 'running'
        AND r.cancel_requested_at IS NULL AND r.deadline_at > clock_timestamp()
        AND r.lease_expires_at > clock_timestamp()
      FOR UPDATE;
    IF NOT FOUND THEN RETURN -1; END IF;

    INSERT INTO public.workflow_dispatch_checks AS c (request_id, claim_token, nonce)
      VALUES (req, token, challenge)
      ON CONFLICT (request_id) DO UPDATE SET claim_token = token,
        nonce = challenge, allowed = NULL, decided_at = NULL
      WHERE c.claim_token <> token OR c.nonce <> challenge;
    SELECT allowed, decided_at INTO answer, decided
      FROM public.workflow_dispatch_checks
      WHERE request_id = req AND claim_token = token AND nonce = challenge FOR UPDATE;
    IF answer IS NULL THEN RETURN 0; END IF;
    DELETE FROM public.workflow_dispatch_checks WHERE request_id = req;
    IF answer AND decided > clock_timestamp() - interval '1 second' THEN RETURN 1; END IF;
    RETURN -1;
END;
$$;
REVOKE ALL ON FUNCTION public.workflow_dispatch_status(uuid, uuid, uuid) FROM PUBLIC;
