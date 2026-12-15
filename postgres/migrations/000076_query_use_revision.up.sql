-- Zero denotes a legacy or unrestricted result. Never infer approval from
-- the latest decision for a source.
ALTER TABLE query_executions ADD COLUMN use_revision bigint NOT NULL DEFAULT 0;
