package http

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"gopkg.in/yaml.v3"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/plugins"
)

// Each first-party skill has one file. Only the manifest goes on the wire
// during discovery. The client requests the Markdown separately.
type mcpSkill struct {
	URI         string           `json:"uri"`
	Frontmatter mcpSkillMetadata `json:"frontmatter"`
	Resources   []mcpSkillFile   `json:"resources"`

	text  string
	tools []string
}

type mcpSkillMetadata struct {
	Name        string `json:"name" yaml:"name"`
	Description string `json:"description" yaml:"description"`
}

type mcpSkillFile struct {
	URI    string `json:"uri"`
	Digest string `json:"digest"`
	Size   int    `json:"size"`
}

type mcpSkills []*mcpSkill

type mcpListSkillsResult struct {
	mcp.ResultBase
	mcp.Cacheable
	ResultType string    `json:"resultType"`
	Skills     mcpSkills `json:"skills"`
}

type mcpGetSkillResult struct {
	mcp.ResultBase
	mcp.Cacheable
	ResultType string    `json:"resultType"`
	Skill      *mcpSkill `json:"skill"`
}

func registerMCPSkills(server *mcp.Server, entries []mcpCatalogEntry) (mcpSkills, error) {
	var skills mcpSkills
	for _, spec := range []struct {
		name  string
		tools []string
	}{
		{"diagnose-run", []string{"get_pipeline_run"}},
		{"review-change", []string{"compare_deployment_candidate"}},
		{"verify-run", []string{"get_pipeline_deployment", "list_data_source_bindings", "get_query", "execute_pipeline", "get_pipeline_run", "execute_query"}},
	} {
		raw, err := plugins.Skill(spec.name)
		if err != nil {
			return nil, xerror.Wrapf("load MCP skill %q: %w", spec.name, err)
		}
		skill, err := compileMCPSkill(spec.name, raw)
		if err != nil {
			return nil, err
		}
		skill.tools = spec.tools
		skills = append(skills, skill)
		server.AddResource(skill.resource(), func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			if !skill.listed(ctx, entries) {
				return nil, mcp.ResourceNotFoundError(req.Params.URI)
			}
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{
				URI: skill.URI, MIMEType: "text/markdown", Text: skill.text,
			}}}, nil
		})
	}

	private := mcp.Cacheable{CacheScope: "private"}
	err := mcp.AddReceivingCustomMethod(server, "skills/list", func(ctx context.Context, _ *mcp.ServerSession, params *mcp.ListResourcesParams) (*mcpListSkillsResult, error) {
		visible, err := skills.list(ctx, entries, params)
		if err != nil {
			return nil, err
		}
		return &mcpListSkillsResult{Cacheable: private, ResultType: "complete", Skills: visible}, nil
	})
	if err != nil {
		return nil, xerror.Wrapf("register skills/list: %w", err)
	}
	err = mcp.AddReceivingCustomMethod(server, "skills/get", func(ctx context.Context, _ *mcp.ServerSession, params *mcp.ReadResourceParams) (*mcpGetSkillResult, error) {
		for _, skill := range skills {
			if skill.URI == params.URI && skill.listed(ctx, entries) {
				return &mcpGetSkillResult{Cacheable: private, ResultType: "complete", Skill: skill}, nil
			}
		}
		return nil, mcp.ResourceNotFoundError(params.URI)
	})
	if err != nil {
		return nil, xerror.Wrapf("register skills/get: %w", err)
	}
	return skills, nil
}

func compileMCPSkill(name string, raw []byte) (*mcpSkill, error) {
	// Leave room for JSON escaping and the request ID in the response envelope.
	if len(raw) > 16*1024 || !utf8.Valid(raw) {
		return nil, xerror.Unexpected().Detailf("invalid MCP skill file %q", name)
	}
	text := string(raw)
	source, starts := strings.CutPrefix(strings.ReplaceAll(text, "\r\n", "\n"), "---\n")
	header, body, ends := strings.Cut(source, "\n---\n")
	var meta mcpSkillMetadata
	decoder := yaml.NewDecoder(strings.NewReader(header))
	decoder.KnownFields(true)
	if !starts || !ends || strings.TrimSpace(body) == "" || decoder.Decode(&meta) != nil ||
		meta.Name != name || strings.TrimSpace(meta.Description) == "" || len(meta.Description) > 1024 {
		return nil, xerror.Unexpected().Detailf("invalid MCP skill metadata for %q", name)
	}
	uri := "skill://" + name + "/SKILL.md"
	return &mcpSkill{
		URI: uri, Frontmatter: meta, text: text,
		Resources: []mcpSkillFile{{URI: uri, Digest: fmt.Sprintf("sha256:%x", sha256.Sum256(raw)), Size: len(raw)}},
	}, nil
}

func (s *mcpSkill) resource() *mcp.Resource {
	return &mcp.Resource{
		URI: s.URI, Name: s.Frontmatter.Name, Description: s.Frontmatter.Description,
		MIMEType: "text/markdown", Size: int64(len(s.text)),
	}
}

func (s *mcpSkill) listed(ctx context.Context, entries []mcpCatalogEntry) bool {
	return mcpToolsListed(ctx, entries, "get_organization", "list_projects", "list_project_environments", "get_effective_permissions") &&
		mcpToolsListed(ctx, entries, s.tools...)
}

func (skills mcpSkills) list(ctx context.Context, entries []mcpCatalogEntry, params *mcp.ListResourcesParams) (mcpSkills, error) {
	// The three workflows fit on one page. No cursor is valid.
	if params != nil && params.Cursor != "" {
		return nil, &jsonrpc.Error{Code: -32602, Message: "Invalid MCP skill cursor"}
	}
	visible := make(mcpSkills, 0, len(skills))
	for _, skill := range skills {
		if skill.listed(ctx, entries) {
			visible = append(visible, skill)
		}
	}
	return visible, nil
}

func (skills mcpSkills) listResources(ctx context.Context, entries []mcpCatalogEntry, params *mcp.ListResourcesParams) (*mcp.ListResourcesResult, error) {
	visible, err := skills.list(ctx, entries, params)
	if err != nil {
		return nil, err
	}
	resources := make([]*mcp.Resource, 0, len(visible))
	for _, skill := range visible {
		resources = append(resources, skill.resource())
	}
	return &mcp.ListResourcesResult{Cacheable: mcp.Cacheable{CacheScope: "private"}, Resources: resources}, nil
}

func (skills mcpSkills) instructions(ctx context.Context, entries []mcpCatalogEntry) string {
	var lines []string
	for _, guide := range []string{mcpRunFailureInstructions(ctx, entries), mcpDeploymentComparisonInstructions(ctx, entries)} {
		if guide != "" {
			lines = append(lines, guide)
		}
	}
	var workflows []string
	for _, skill := range skills {
		if skill.listed(ctx, entries) {
			workflows = append(workflows, skill.URI+" "+skill.Frontmatter.Description)
		}
	}
	if len(workflows) != 0 {
		lines = append(lines, "For these workflows, first load the matching skill from this server or read its MCP resource. "+
			"Use this connection for the MCP steps. The CLI examples are optional.")
		lines = append(lines, workflows...)
	}
	return strings.Join(lines, "\n")
}
