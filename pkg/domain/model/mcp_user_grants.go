package model

import "github.com/Braidplane/braidplane-core/pkg/slug"

const MCPUserGrantsViewMediaType = "application/vnd.braidplane.mcp-user-grants+json"

type MCPUserGrantsView struct {
	InstanceInventory          bool      `json:"instance_inventory,omitempty"`
	CanSelectInstanceInventory bool      `json:"can_select_instance_inventory,omitempty"`
	Organization               slug.Slug `json:"organization"`
	ClientIDs                  []string  `json:"client_ids"`
	NextCursor                 string    `json:"next_cursor,omitempty"`
	CSRF                       string    `json:"csrf"`
}
