-- A decision survives source removal. Only organization deletion cascades.
CREATE TABLE workflow_use_decisions (
    revision bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    organization_id integer NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    workflow_key text NOT NULL,
    decision jsonb NOT NULL
);
CREATE INDEX workflow_use_decisions_latest
    ON workflow_use_decisions (organization_id, workflow_key, revision DESC);
