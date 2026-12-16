// Package plugins supplies the same workflow files to Core and the plugin builder.
package plugins

import (
	"embed"
	"fmt"
)

//go:embed braidplane/skills/*/SKILL.md
var skills embed.FS

// Skill returns the exact bytes packaged for a first-party workflow.
func Skill(name string) ([]byte, error) {
	raw, err := skills.ReadFile("braidplane/skills/" + name + "/SKILL.md")
	if err != nil {
		return nil, fmt.Errorf("read embedded skill %q: %w", name, err)
	}
	return raw, nil
}
