package http

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	testfakes "github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func TestCompileMCPSkill(t *testing.T) {
	const valid = "---\nname: workflow\ndescription: Check a run\n---\nRead a run.\n"
	for _, invalid := range []string{
		"no header", strings.Replace(valid, "workflow", "wrong", 1),
		strings.Replace(valid, "Check a run", "", 1), strings.Replace(valid, "Check a run", "[", 1),
		strings.Replace(valid, "Read a run.", "", 1), strings.Replace(valid, "description:", "extra: ignored\ndescription:", 1),
		valid + "\xff", valid + strings.Repeat("x", 16*1024),
	} {
		_, err := compileMCPSkill("workflow", []byte(invalid))
		require.Error(t, err)
	}
	crlf := strings.ReplaceAll(valid, "\n", "\r\n")
	skill, err := compileMCPSkill("workflow", []byte(crlf))
	require.NoError(t, err)
	require.Equal(t, crlf, skill.text)
	require.Equal(t, fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(crlf))), skill.Resources[0].Digest)
}

func TestMCPSkillDiscovery(t *testing.T) {
	policy, err := authorization.New(&fakeUsersService{}, nil)
	require.NoError(t, err)
	s := &server{
		orgService: &fakeOrgService{}, projectsService: &fakeProjectsService{}, environmentsService: &fakeEnvironmentsService{},
		pipelinesService: &fakePipelinesService{}, pipelineTriggersService: &fakePipelineTriggersService{},
		queriesService: &fakeQueriesService{}, dataSourceRefsService: &fakeDataSourceRefsService{},
		authorizationService: policy, admissionService: &testfakes.AdmissionService{},
	}
	catalog, err := s.newMCPCatalog(nil)
	require.NoError(t, err)
	app := fiber.New()
	app.All(httpsecurity.MCPResourcePath, newMCPEndpoint(mcpEndpointConfig{
		authenticate: func(ctx context.Context, token, _ string) (context.Context, authorization.DelegatedPrincipal, error) {
			principal := authorization.DelegatedPrincipal{Organization: "first", User: "member", PrincipalID: "member:1"}
			if token == "account" || token == "instance" {
				principal = authorization.DelegatedPrincipal{User: "member", PrincipalID: "user:1", InstanceInventory: token == "instance"}
			}
			keys := authorization.DelegationScopeKeys(principal.Source())
			switch token {
			case "read":
				keys = authorization.ReadOnlyUserDelegationScopeKeys()
			case "compare":
				keys = []string{authorization.DelegationScopeKey(principal.Source(), "comparePipelineDeployment")}
			}
			ctx = authorization.WithDelegatedPrincipal(ctx, principal, keys, func(context.Context, postgres.DBTX) error { return nil })
			return ctx, principal, nil
		},
		limiter: httpsecurity.NewMemoryAbuseLimiter(), requestLimit: 100, requestWindow: time.Minute,
	}, catalog))

	const verify = "skill://verify-run/SKILL.md"
	const unknown = "skill://synthetic-secret-hidden/SKILL.md"
	all := []string{"diagnose-run", "review-change", "verify-run"}
	for _, version := range []string{mcpModern, mcpLegacy} {
		t.Run(version, func(t *testing.T) {
			call := func(grant, method, uri string) map[string]any {
				return skillRPC(t, app, version, grant, method, uri, "", 200)
			}
			discover := "server/discover"
			if version == mcpLegacy {
				discover = "initialize"
			}
			info := call("full", discover, "")
			caps := info["capabilities"].(map[string]any)
			require.Equal(t, map[string]any{}, caps["resources"])
			if version == mcpModern {
				require.Equal(t, map[string]any{"io.modelcontextprotocol/skills": map[string]any{}}, caps["extensions"])
			} else {
				require.NotContains(t, caps, "extensions")
				for _, method := range []string{"skills/list", "skills/get"} {
					rpcErr := skillRPC(t, app, version, "full", method, verify, "", 404)
					require.EqualValues(t, -32601, rpcErr["code"])
				}
			}
			require.Equal(t, []any{}, call("full", "resources/templates/list", "")["resourceTemplates"])
			resources := call("full", "resources/list", "")["resources"].([]any)
			require.Len(t, resources, len(all))
			var manifests []any
			if version == mcpModern {
				manifests = call("full", "skills/list", "")["skills"].([]any)
				require.Len(t, manifests, len(all))
			}
			for i, name := range all {
				uri := "skill://" + name + "/SKILL.md"
				require.Contains(t, info["instructions"], uri)
				source, err := os.ReadFile("../../plugins/braidplane/skills/" + name + "/SKILL.md")
				require.NoError(t, err)
				var fields map[string]any
				require.NoError(t, yaml.NewDecoder(bytes.NewReader(source)).Decode(&fields))
				require.Equal(t, map[string]any{
					"uri": uri, "name": name, "description": fields["description"], "mimeType": "text/markdown", "size": float64(len(source)),
				}, resources[i])
				require.Equal(t, []any{map[string]any{"uri": uri, "mimeType": "text/markdown", "text": string(source)}},
					call("full", "resources/read", uri)["contents"])
				if version == mcpModern {
					manifest := map[string]any{
						"uri": uri, "frontmatter": fields,
						"resources": []any{map[string]any{
							"uri": uri, "size": float64(len(source)), "digest": fmt.Sprintf("sha256:%x", sha256.Sum256(source)),
						}},
					}
					require.Equal(t, manifest, manifests[i])
					require.Equal(t, manifest, call("full", "skills/get", uri)["skill"])
				}
			}

			// A guessed URI must give the same response as a nonexistent skill.
			reads, lists := []string{"resources/read"}, []string{"resources/list"}
			status := 200
			if version == mcpModern {
				reads, lists = append(reads, "skills/get"), append(lists, "skills/list")
				status = 400
			}
			for _, method := range reads {
				skillRPC(t, app, version, "", method, verify, "", 401)
				want := skillRPC(t, app, version, "read", method, unknown, "", status)
				require.EqualValues(t, -32602, want["code"])
				for _, uri := range []string{verify, "skill://diagnose-run/../verify-run/SKILL.md", "file:///SKILL.md"} {
					require.Equal(t, want, skillRPC(t, app, version, "read", method, uri, "", status))
				}
				require.Equal(t, want, skillRPC(t, app, version, "account", method, "skill://review-change/SKILL.md", "", status))
			}
			for _, method := range lists {
				require.EqualValues(t, -32602, skillRPC(t, app, version, "full", method, "", "stale", status)["code"])
			}

			for _, grant := range []string{"full", "read", "account", "instance", "compare"} {
				t.Run(grant, func(t *testing.T) {
					t.Parallel()
					expected := 0
					switch grant {
					case "full":
						expected = 3
					case "read":
						expected = 2
					}
					instructions := skillRPC(t, app, version, grant, discover, "", "", 200)["instructions"]
					if grant == "compare" {
						require.Contains(t, instructions, "compare_deployment_candidate")
					}
					for i, name := range all {
						require.Equal(t, i < expected, strings.Contains(fmt.Sprint(instructions), "skill://"+name+"/SKILL.md"))
					}
					require.Equal(t, resources[:expected], skillRPC(t, app, version, grant, "resources/list", "", "", 200)["resources"])
					if version == mcpModern {
						require.Equal(t, manifests[:expected], skillRPC(t, app, version, grant, "skills/list", "", "", 200)["skills"])
					}
				})
			}
		})
	}
	t.Run("installation loses saved queries", func(t *testing.T) {
		s.queriesService = nil
		require.NotContains(t, skillRPC(t, app, mcpModern, "full", "server/discover", "", "", 200)["instructions"], verify)
		require.Len(t, skillRPC(t, app, mcpModern, "full", "skills/list", "", "", 200)["skills"], 2)
		for _, method := range []string{"resources/read", "skills/get"} {
			require.EqualValues(t, -32602, skillRPC(t, app, mcpModern, "full", method, verify, "", 400)["code"])
		}
	})
}

func skillRPC(t *testing.T, app *fiber.App, version, grant, method, uri, cursor string, status int) map[string]any {
	t.Helper()
	params := make(map[string]any)
	if version == mcpModern {
		require.NoError(t, json.Unmarshal([]byte("{"+mcpFixtureMeta+"}"), &params))
	}
	if method == "initialize" {
		params = map[string]any{"protocolVersion": version, "capabilities": map[string]any{}, "clientInfo": map[string]string{"name": "fixture", "version": "1"}}
	}
	if uri != "" {
		params["uri"] = uri
	}
	if cursor != "" {
		params["cursor"] = cursor
	}
	request, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 5, "method": method, "params": params})
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), fiber.MethodPost, "http://fixture.example.test/api/mcp", bytes.NewReader(request))
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(mcpVersionHeader, version)
	if grant != "" {
		req.Header.Set("Authorization", "Bearer "+grant)
	}
	if version == mcpModern {
		req.Header.Set("Mcp-Method", method)
		if method == "resources/read" {
			req.Header.Set("Mcp-Name", uri)
		}
	}
	res, err := app.Test(req)
	require.NoError(t, err)
	raw, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	require.NoError(t, res.Body.Close())
	require.Equal(t, status, res.StatusCode, "%s %s %s", grant, method, raw)
	require.Equal(t, "private, no-store", res.Header.Get("Cache-Control"))
	if status == 401 {
		return nil
	}
	require.NotContains(t, string(raw), "synthetic-secret")
	var response struct {
		Result map[string]any `json:"result"`
		Error  map[string]any `json:"error"`
	}
	require.NoError(t, json.Unmarshal(raw, &response))
	if response.Error != nil {
		return response.Error
	}
	require.NotNil(t, response.Result)
	if version == mcpModern {
		require.Equal(t, "private", response.Result["cacheScope"])
		require.EqualValues(t, 0, response.Result["ttlMs"])
		if method != "server/discover" {
			require.Equal(t, "complete", response.Result["resultType"])
		}
	}
	return response.Result
}
