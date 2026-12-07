package model

import "github.com/Braidplane/braidplane-core/pkg/slug"

type MCPConsentPrompt struct {
	ID, ClientID, ClientName, RedirectOrigin, Resource string
	User, Organization                                 slug.Slug
	InstanceInventory                                  bool `json:"instance_inventory,omitempty"`
	CanSelectInstanceInventory                         bool `json:"can_select_instance_inventory,omitempty"`
	ReadOperations, ChangeOperations                   []string
}

// MCPConsentViewMediaType identifies consent data rendered by the Core frontend.
const MCPConsentViewMediaType = "application/vnd.braidplane.mcp-consent+json"

type MCPConsentView struct {
	Prompt   *MCPConsentPrompt `json:"prompt,omitempty"`
	CSRF     string            `json:"csrf,omitempty"`
	Callback string            `json:"callback,omitempty"`
}
