-- Keep former revisions and their ownership marker after the OAuth parent is
-- revoked or deleted. A delayed fire must never fall back to native authority.
CREATE TABLE pipeline_trigger_delegations (
    pipeline_trigger_id bigint NOT NULL REFERENCES pipeline_triggers(id) ON DELETE CASCADE,
    trigger_revision bigint NOT NULL CHECK (trigger_revision > 0),
    operation text NOT NULL CHECK (operation IN ('createPipelineTrigger', 'updatePipelineTrigger')),
    operation_scope_key text NOT NULL CHECK (operation_scope_key <> ''),
    issuer text NOT NULL CHECK (issuer <> ''),
    audience text NOT NULL CHECK (audience <> ''),
    user_grant_id bigint,
    machine_client_id text,
    principal_id text NOT NULL,
    PRIMARY KEY (pipeline_trigger_id, trigger_revision),
    CHECK (num_nonnulls(user_grant_id, machine_client_id) = 1),
    CHECK (user_grant_id IS NULL OR (user_grant_id > 0 AND principal_id LIKE 'member:%')),
    CHECK (machine_client_id IS NULL OR (machine_client_id <> '' AND principal_id LIKE 'api_key:%'))
);
