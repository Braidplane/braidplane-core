package views

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
)

func TestWorkflowReviewActions(t *testing.T) {
	review := &api.WorkflowUseReview{Fingerprint: "bound", Notice: "Confirm shared drive authority", Scope: map[string]any{"source": "orders", "destination": "reporting", "recipients": "machine clients", "retention_days": 7}, Status: "unapproved"}
	for _, status := range []string{"unapproved", "approved"} {
		review.Status = status
		var html bytes.Buffer
		require.NoError(t, WorkflowDecision("/workflow-use", "prod", "review", review).Render(t.Context(), &html))
		for _, visible := range []string{"Confirm shared drive authority", "orders", "reporting", "machine clients", "History (days)", "bound", "prod"} {
			require.Contains(t, html.String(), visible)
		}
		require.Equal(t, status == "approved", bytes.Contains(html.Bytes(), []byte("Withdraw approval")))
		require.Equal(t, status == "unapproved", bytes.Contains(html.Bytes(), []byte("Approve for 30 days")))
	}
}
