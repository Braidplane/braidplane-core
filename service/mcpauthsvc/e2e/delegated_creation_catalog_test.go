package e2e

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkCreationProposalCatalog(t *testing.T, db *pgxpool.Pool, user, writer, machine, native string, request func(*testing.T, string, string, string, string, int) string) {
	t.Helper()
	const path = "/organizations/first/projects/visible/pipeline-creations"
	result, err := json.Marshal(pipelinegit.ProposalResult{
		ProposalURL: "https://provider.example.test/private-review", BranchName: "private-branch", Provider: "github", ProposalState: "open",
	})
	require.NoError(t, err)
	for _, row := range []struct {
		key, pipeline, user slug.Slug
		memberID            int
	}{{"a-other-proposal", "unpublished-other", "catalog-other", 90}, {"b-own-proposal", "unpublished-first", "member", 19}, {"c-own-proposal", "unpublished-second", "member", 19}} {
		content := []byte(fmt.Sprintf(`{"metadata":{"slug":%q,"name":"Synthetic proposal"},"steps":[{"kind":"query","slug":"read","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-orders"}}]}`, row.pipeline))
		sourcePath := "pipelines/" + row.pipeline.String() + ".json"
		spec, err := pipelinespec.Load(sourcePath, content)
		require.NoError(t, err)
		canonical, err := json.Marshal(spec)
		require.NoError(t, err)
		args, err := json.Marshal(jobs.PipelineGitPublishProposalArgs{
			CreationSlug: row.key, PipelineSlug: row.pipeline, MemberSlug: row.user, PublishAttemptID: row.key.String(),
			Content: content, Path: sourcePath, DraftSpecHash: fmt.Sprintf("%x", sha256.Sum256(canonical)),
		})
		require.NoError(t, err)
		_, err = db.Exec(t.Context(), `
INSERT INTO pipeline_creation_proposals (organization_id,project_id,member_id,slug,pipeline_slug,request,result,status,publish_attempt_id)
VALUES (10,11,$1,$2,$3,$4,$5,'proposal_open',$6)
`, row.memberID, row.key, row.pipeline, args, result, row.key.String())
		require.NoError(t, err)
	}
	first := request(t, http.MethodGet, path+"?limit=1", user, "", http.StatusOK)
	require.Contains(t, first, `"next_cursor":"b-own-proposal"`)
	var firstPage api.PipelineCreationProposalListResponse
	require.NoError(t, json.Unmarshal([]byte(first), &firstPage))
	require.Len(t, firstPage.PipelineCreations, 1)
	require.Equal(t, "b-own-proposal", firstPage.PipelineCreations[0].Slug)
	require.Equal(t, "unpublished-first", firstPage.PipelineCreations[0].Spec.Metadata.Slug)
	require.NotContains(t, first, "a-other-proposal")
	require.NotContains(t, first, "private-review")
	require.NotContains(t, first, "private-branch")
	second := request(t, http.MethodGet, path+"?limit=1&cursor=b-own-proposal", user, "", http.StatusOK)
	var secondPage api.PipelineCreationProposalListResponse
	require.NoError(t, json.Unmarshal([]byte(second), &secondPage))
	require.Len(t, secondPage.PipelineCreations, 1)
	require.Equal(t, "c-own-proposal", secondPage.PipelineCreations[0].Slug)
	require.Contains(t, second, `"has_more":false`)
	require.Contains(t, request(t, http.MethodGet, path+"/b-own-proposal", user, "", http.StatusOK), "unpublished-first")
	request(t, http.MethodGet, path+"/a-other-proposal", user, "", http.StatusNotFound)
	request(t, http.MethodGet, strings.Replace(path, "/visible/", "/hidden/", 1), user, "", http.StatusForbidden)
	request(t, http.MethodGet, strings.Replace(path, "/first/", "/second/", 1)+"/b-own-proposal", user, "", http.StatusUnauthorized)
	request(t, http.MethodGet, path, machine, "", http.StatusForbidden)
	request(t, http.MethodGet, path+"/b-own-proposal", machine, "", http.StatusForbidden)
	request(t, http.MethodPost, path, writer, "{}", http.StatusForbidden)
	require.Contains(t, request(t, http.MethodGet, path+"?limit=1", native, "", http.StatusOK), "a-other-proposal")
	require.Contains(t, request(t, http.MethodGet, path+"/a-other-proposal", native, "", http.StatusOK), "private-review")
}
