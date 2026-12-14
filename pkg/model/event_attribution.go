package model

import "regexp"

var mcpClientFingerprint = regexp.MustCompile("^[0-9a-f]{24}$")

// EventMCPClient recognizes only the bounded projection safe for delegated readers.
func EventMCPClient(metadata map[string]any) string {
	client, _ := metadata["mcp_client_fingerprint"].(string)
	if metadata["channel"] != "mcp" || !mcpClientFingerprint.MatchString(client) {
		return ""
	}
	return client
}
