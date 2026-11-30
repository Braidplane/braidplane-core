package views

import (
	"strings"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
)

func inventoryValue(value string) string {
	if strings.TrimSpace(value) == "" {
		return "Not recorded"
	}
	return value
}

func inventoryRunIsActive(status api.PipelineRunMetadataStatus) bool {
	switch status {
	case "queued", runStatusPending, "running", "in_progress":
		return true
	default:
		return false
	}
}

func inventoryRunStarted(run api.PipelineRunMetadata) string {
	if run.Status == "queued" || run.Status == runStatusPending {
		return "Not started"
	}
	if run.StartedAt.IsZero() {
		return "Not recorded"
	}
	return formatRunTimestamp(run.StartedAt)
}

func inventoryRunHasUnknownDelivery(sinks []api.PipelineRunStepSnapshot) bool {
	for _, sink := range sinks {
		if sink.Input.SinkDeliveryOutcome != nil && *sink.Input.SinkDeliveryOutcome == api.PipelineRunStepInputSnapshotSinkDeliveryOutcomeUnknown {
			return true
		}
	}
	return false
}
