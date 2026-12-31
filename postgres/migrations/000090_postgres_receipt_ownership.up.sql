-- Reserve the complete sink set before first dispatch. Legacy effects have no
-- receipt identity and cannot become eligible by inference.
ALTER TABLE public.pipeline_sink_effects
    ADD COLUMN receipt_claim uuid,
    ADD COLUMN receipt_target text,
    ADD COLUMN receipt_digest text,
    ADD COLUMN receipt_generation bigint NOT NULL DEFAULT 0,
    ADD COLUMN receipt_spent boolean NOT NULL DEFAULT false;

CREATE UNIQUE INDEX pipeline_sink_receipt_claim ON public.pipeline_sink_effects(receipt_claim)
    WHERE receipt_claim IS NOT NULL;
CREATE UNIQUE INDEX pipeline_sink_receipt_step ON public.pipeline_sink_effects(project_environment_id, run_slug, sink_step_slug)
    WHERE receipt_claim IS NOT NULL;
