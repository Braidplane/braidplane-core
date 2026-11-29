package views

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFormatAccountPATDateTimeLocalUsesUTC(t *testing.T) {
	t.Parallel()

	localTime := time.Date(2026, time.May, 14, 12, 30, 0, 0, time.FixedZone("ReviewLocal", 3*60*60))

	require.Equal(t, "2026-05-14T09:30", FormatAccountPATDateTimeLocal(&localTime))
}

func TestAccountAccessManagementShowsMCPLinkOnlyWhenEnabled(t *testing.T) {
	t.Parallel()

	var body bytes.Buffer
	require.NoError(t, AccountAccessManagementSections(AccountPageState{}).Render(t.Context(), &body))
	require.NotContains(t, body.String(), "/oauth/mcp/grants")

	body.Reset()
	require.NoError(t, AccountAccessManagementSections(AccountPageState{MCPOAuthEnabled: true}).Render(t.Context(), &body))
	require.Contains(t, body.String(), `href="/oauth/mcp/grants"`)
	require.Contains(t, body.String(), "Manage MCP connections")
}
