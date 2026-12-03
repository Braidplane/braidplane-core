-- A provider may create a check or note even when the response is lost.
-- Keep the marker across worker attempts and replacement receipts.
CREATE TABLE public.delegated_proof_pending_creations (
    organization_id integer NOT NULL REFERENCES public.organizations(id) ON DELETE CASCADE,
    provider text NOT NULL CHECK (provider IN ('github', 'gitlab')),
    repository_id text NOT NULL,
    external_id text NOT NULL,
    PRIMARY KEY (organization_id, provider, repository_id, external_id)
);
