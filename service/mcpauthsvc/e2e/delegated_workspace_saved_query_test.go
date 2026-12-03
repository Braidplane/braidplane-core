package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/sheets/v4"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	filepayload "github.com/Braidplane/braidplane-core/pkg/payload/file"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func checkDelegatedWorkspaceSavedQueries(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer, queries queriessvc.Service, queryExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	const source = "workspace-saved-provider"
	const path = "/organizations/first/data-sources/" + source + "/queries/"
	const marker = "workspace-qualified-data"
	const pdf = "%PDF-1.4\nsynthetic-file\n%%EOF\n"
	const files = "/drive/v3/files"
	const valuesPath = "/v4/spreadsheets/saved_sheet/values:batchGetByDataFilter"
	const originalTitlePath = "/v4/spreadsheets/saved_sheet/values/'Saved Sheet'!A1:A2"
	sheetRoutes := []string{files + "/saved_sheet", "/v4/spreadsheets/saved_sheet", valuesPath}
	pdfDigest := filepayload.NewFilePayloadMetadata("fixture.pdf", "application/pdf", []byte(pdf)).Digest
	fixture := newWorkspaceProviderFixture(t, db, stack, providers, schemaJobs, source)
	*queryExecutor = fixture.control
	t.Cleanup(func() { *queryExecutor = nil })
	statements := map[string]string{
		"file-list":   `{"type":"google_workspace","resource":"file","operation":"list","folder_id":"saved_folder","drive_id":"saved_drive","page_token":"saved-page"}`,
		"file-read":   `{"type":"google_workspace","resource":"file","operation":"read","file_id":"saved_file","format":"json"}`,
		"sheet-read":  `{"type":"google_workspace","resource":"spreadsheet","operation":"read","spreadsheet_id":"saved_sheet","worksheet_id":7,"range":"A1:A2"}`,
		"docs-read":   `{"type":"google_workspace","resource":"document","operation":"read","file_id":"saved_doc"}`,
		"docs-pdf":    `{"type":"google_workspace","resource":"document","operation":"export","file_id":"saved_doc"}`,
		"slides-read": `{"type":"google_workspace","resource":"presentation","operation":"read","file_id":"saved_slides"}`,
		"slides-pdf":  `{"type":"google_workspace","resource":"presentation","operation":"export","file_id":"saved_slides"}`,
		"write":       `{"type":"google_workspace","resource":"spreadsheet","operation":"update","spreadsheet_id":"saved_sheet","worksheet_id":7,"range":"A1:A1","columns":["label"],"rows":[{"label":"mutation"}]}`,
		"sibling":     `{"type":"google_workspace","resource":"file","operation":"read","file_id":"ungranted_file","format":"json"}`,
	}
	for name, statement := range statements {
		data, err := json.Marshal(map[string]string{"statement": statement})
		require.NoError(t, err)
		_, err = queries.Create(ctx, "first", source, model.SystemEventActor(), &queriessvc.CreateParams{Name: name, Data: data})
		require.NoError(t, err)
	}
	_, err := db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'Workspace saved fixture','workspace-saved-fixture');
INSERT INTO permissions (resource,action) VALUES ('queries','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
    WHERE r.organization_id=10 AND r.slug='workspace-saved-fixture' AND p.resource='queries' AND p.action='execute';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource', 'queries', q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
    JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='workspace-saved-fixture'
    CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
    WHERE ds.organization_id=10 AND ds.slug='workspace-saved-provider' AND q.slug<>'sibling';`)
	require.NoError(t, err)
	const credential = `(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug='workspace-saved-provider')`
	const config = `UPDATE data_sources SET config=`
	const sourceMatch = ` WHERE organization_id=10 AND slug='workspace-saved-provider'`
	const account = `UPDATE credential_oauth_grants SET account=account || `
	const grantMatch = `::jsonb WHERE credential_id=` + credential
	const expiry = `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()`
	const credentialMatch = ` WHERE credential_id=` + credential
	for _, tc := range []struct {
		name, query, result, change, undo string
		machine, noHandoff, renew         bool
		revokeAt, status                  int
		routes                            []string
	}{
		{name: "denied_write", query: "write", status: http.StatusForbidden, noHandoff: true},
		{name: "denied_sibling", query: "sibling", status: http.StatusForbidden, noHandoff: true},
		{name: "allowed_file_list", query: "file-list", result: marker, machine: true, routes: []string{files}},
		{name: "allowed_file_download", query: "file-read", result: marker, routes: []string{files + "/saved_file", files + "/saved_file"}},
		{name: "allowed_sheet_values", query: "sheet-read", result: marker, routes: sheetRoutes},
		{name: "sheet_title_reassigned", query: "sheet-read", result: marker, machine: true, routes: sheetRoutes},
		{name: "foreign_sheet_grid", query: "sheet-read", status: http.StatusUnprocessableEntity, routes: sheetRoutes},
		{name: "foreign_sheet_coordinates", query: "sheet-read", status: http.StatusUnprocessableEntity, routes: sheetRoutes},
		{name: "foreign_spreadsheet", query: "sheet-read", status: http.StatusUnprocessableEntity, routes: sheetRoutes},
		{name: "extra_sheet_filter", query: "sheet-read", status: http.StatusUnprocessableEntity, routes: sheetRoutes},
		{name: "missing_sheet_filter", query: "sheet-read", status: http.StatusUnprocessableEntity, routes: sheetRoutes},
		{name: "partial_sheet_response", query: "sheet-read", status: http.StatusUnprocessableEntity, routes: sheetRoutes},
		{name: "revoked_during_sheet_values", query: "sheet-read", status: http.StatusForbidden, revokeAt: 3, routes: sheetRoutes},
		{name: "allowed_document", query: "docs-read", result: marker, routes: []string{files + "/saved_doc", "/v1/documents/saved_doc"}},
		{name: "allowed_document_pdf", query: "docs-pdf", result: pdfDigest, routes: []string{files + "/saved_doc", files + "/saved_doc/export"}},
		{name: "allowed_presentation", query: "slides-read", result: marker, routes: []string{files + "/saved_slides", "/v1/presentations/saved_slides"}},
		{name: "allowed_presentation_pdf", query: "slides-pdf", result: pdfDigest, routes: []string{files + "/saved_slides", files + "/saved_slides/export"}},
		{
			name: "changed_statement_after_handoff", query: "file-list", status: http.StatusForbidden,
			change: `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb(replace(data->>'statement','saved_folder','different_folder'))) WHERE slug='file-list' AND data_source_id=(SELECT id FROM data_sources` + sourceMatch + `)`,
			undo:   `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb(replace(data->>'statement','different_folder','saved_folder'))) WHERE slug='file-list' AND data_source_id=(SELECT id FROM data_sources` + sourceMatch + `)`,
		},
		{
			name: "changed_config_after_handoff", query: "file-list", status: http.StatusForbidden,
			change: config + `'{}'` + sourceMatch, undo: config + `'{"access_mode":"selected_files"}'` + sourceMatch,
		},
		{
			name: "changed_credential_after_handoff", query: "file-list", status: http.StatusForbidden,
			change: `UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE id=` + credential,
			undo:   `UPDATE credentials SET updated_at=updated_at-interval '1 second' WHERE id=` + credential,
		},
		{
			name: "changed_account_after_handoff", query: "file-list", status: http.StatusForbidden,
			change: account + `'{"ID":"other"}'` + grantMatch, undo: account + `'{"ID":"workspace-account"}'` + grantMatch,
		},
		{
			name: "expired_token_after_handoff", query: "file-list", status: http.StatusForbidden,
			change: expiry + `-interval '1 minute'` + credentialMatch, undo: expiry + `+interval '1 hour'` + credentialMatch,
		},
		{name: "revoked_before_drive_download", query: "file-read", status: http.StatusForbidden, revokeAt: 1, routes: []string{files + "/saved_file"}},
		{name: "revoked_before_sheet_values", query: "sheet-read", status: http.StatusForbidden, revokeAt: 2, routes: []string{files + "/saved_sheet", "/v4/spreadsheets/saved_sheet"}},
		{name: "revoked_before_pdf_export", query: "docs-pdf", status: http.StatusForbidden, revokeAt: 1, routes: []string{files + "/saved_doc"}},
		{name: "revoked_during_final_response", query: "slides-read", status: http.StatusForbidden, revokeAt: 2, routes: []string{files + "/saved_slides", "/v1/presentations/saved_slides"}},
		{name: "incomplete_response", query: "file-read", status: http.StatusUnprocessableEntity, routes: []string{files + "/saved_file", files + "/saved_file"}},
		{name: "revoked_during_renewal", query: "file-list", status: http.StatusForbidden, noHandoff: true, renew: true, revokeAt: 1, routes: []string{"/token"}},
		{name: "allowed_after_renewal", query: "file-list", result: marker, renew: true, routes: []string{"/token", "/v1/userinfo", files}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			token := issueToken(t, tc.machine)
			history := func() int {
				t.Helper()
				var count int
				require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e JOIN queries q ON q.id=e.query_id
JOIN data_sources ds ON ds.id=q.data_source_id WHERE ds.organization_id=10 AND ds.slug=$1`, source).Scan(&count))
				return count
			}
			before := history()
			var calls atomic.Int32
			provider := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				call := int(calls.Add(1))
				if call > len(tc.routes) {
					t.Errorf("unexpected provider call %d to %s", call, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				assert.Equal(t, tc.routes[call-1], r.URL.Path)
				if tc.revokeAt == call {
					_, err := db.Exec(ctx, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1`, oauthflow.HashState(token))
					assert.NoError(t, err)
				}
				if r.URL.Path == "/token" {
					assert.Equal(t, http.MethodPost, r.Method)
					assert.Equal(t, "oauth2.googleapis.com", r.Host)
					assert.Equal(t, "workspace-refresh", r.Form.Get("refresh_token"))
					_, _ = fmt.Fprint(w, `{"access_token":"workspace-renewed","expires_in":3600,"token_type":"Bearer"}`)
					return
				}
				if r.URL.Path != valuesPath {
					assert.Equal(t, http.MethodGet, r.Method)
				}
				access := "Bearer workspace-initial"
				if tc.renew {
					access = "Bearer workspace-renewed"
				}
				assert.Equal(t, access, r.Header.Get("Authorization"))
				switch r.URL.Path {
				case "/v1/userinfo":
					assert.Equal(t, "openidconnect.googleapis.com", r.Host)
					_, _ = fmt.Fprint(w, `{"sub":"workspace-account","email":"fixture@example.test","email_verified":true}`)
				case files:
					assert.Equal(t, "www.googleapis.com", r.Host)
					assert.Equal(t, "trashed=false and 'saved_folder' in parents", r.URL.Query().Get("q"))
					assert.Equal(t, "saved_drive", r.URL.Query().Get("driveId"))
					assert.Equal(t, "saved-page", r.URL.Query().Get("pageToken"))
					_, _ = fmt.Fprint(w, `{"nextPageToken":"opaque-provider-cursor","files":[{"id":"listed_file","name":"`+marker+`"}]}`)
				case files + "/saved_file":
					assert.Equal(t, "www.googleapis.com", r.Host)
					if call == 1 {
						assert.NotEqual(t, "media", r.URL.Query().Get("alt"))
						_, _ = fmt.Fprint(w, `{"id":"saved_file","name":"fixture.json","mimeType":"application/json","capabilities":{"canDownload":true}}`)
						return
					}
					assert.Equal(t, "media", r.URL.Query().Get("alt"))
					if tc.name == "incomplete_response" {
						w.Header().Set("Content-Range", "bytes 0-35/100")
						w.WriteHeader(http.StatusPartialContent)
					}
					_, _ = fmt.Fprint(w, `[{"label":"`+marker+`"}]`)
				case files + "/saved_sheet":
					_, _ = fmt.Fprint(w, `{"id":"saved_sheet","mimeType":"application/vnd.google-apps.spreadsheet"}`)
				case "/v4/spreadsheets/saved_sheet":
					assert.Equal(t, "sheets.googleapis.com", r.Host)
					_, _ = fmt.Fprint(w, `{"spreadsheetId":"saved_sheet","sheets":[{"properties":{"sheetId":7,"title":"Saved Sheet","gridProperties":{"rowCount":10,"columnCount":5}}}]}`)
				case valuesPath:
					assert.Equal(t, "sheets.googleapis.com", r.Host)
					assertWorksheetValuesFilter(t, r, 7, 2, 1)
					const grid = `{"gridRange":{"sheetId":7,"startRowIndex":0,"endRowIndex":2,"startColumnIndex":0,"endColumnIndex":1}}`
					body := `{"spreadsheetId":"saved_sheet","valueRanges":[{"dataFilters":[` + grid + `],"valueRange":{"range":"'Saved Sheet'!A1:A2","majorDimension":"ROWS","values":[["label"],["` + marker + `"]]}}]}`
					switch tc.name {
					case "sheet_title_reassigned":
						body = strings.Replace(body, "Saved Sheet", "Renamed ! Sheet", 1)
					case "foreign_sheet_grid":
						body = strings.Replace(body, `"sheetId":7`, `"sheetId":8`, 1)
					case "foreign_sheet_coordinates":
						body = strings.Replace(body, "A1:A2", "A2:A3", 1)
					case "foreign_spreadsheet":
						body = strings.Replace(body, `"spreadsheetId":"saved_sheet"`, `"spreadsheetId":"different_sheet"`, 1)
					case "extra_sheet_filter":
						body = strings.Replace(body, grid, grid+`,`+grid, 1)
					case "missing_sheet_filter":
						body = strings.Replace(body, grid, "", 1)
					case "partial_sheet_response":
						w.WriteHeader(http.StatusPartialContent)
					}
					_, _ = fmt.Fprint(w, body)
				case originalTitlePath:
					_, _ = fmt.Fprint(w, `{"values":[["label"],["foreign-worksheet-data"]]}`)
				case files + "/saved_doc":
					_, _ = fmt.Fprint(w, `{"id":"saved_doc","name":"fixture","mimeType":"application/vnd.google-apps.document","capabilities":{"canDownload":true}}`)
				case files + "/saved_slides":
					_, _ = fmt.Fprint(w, `{"id":"saved_slides","name":"fixture","mimeType":"application/vnd.google-apps.presentation","capabilities":{"canDownload":true}}`)
				case "/v1/documents/saved_doc":
					assert.Equal(t, "docs.googleapis.com", r.Host)
					assert.Equal(t, "true", r.URL.Query().Get("includeTabsContent"))
					_, _ = fmt.Fprint(w, `{"documentId":"saved_doc","title":"`+marker+`"}`)
				case "/v1/presentations/saved_slides":
					assert.Equal(t, "slides.googleapis.com", r.Host)
					_, _ = fmt.Fprint(w, `{"presentationId":"saved_slides","title":"`+marker+`"}`)
				case files + "/saved_doc/export", files + "/saved_slides/export":
					assert.Equal(t, "www.googleapis.com", r.Host)
					assert.Equal(t, "application/pdf", r.URL.Query().Get("mimeType"))
					w.Header().Set("Content-Type", "application/pdf")
					_, _ = io.WriteString(w, pdf)
				default:
					t.Errorf("unexpected Workspace provider path %s", r.URL.Path)
					http.NotFound(w, r)
				}
			})
			fixture.provider.Store(&provider)
			defer fixture.provider.Store(nil)
			if tc.renew {
				_, err := db.Exec(ctx, expiry+`-interval '1 minute'`+credentialMatch)
				require.NoError(t, err)
			}
			processed := make(chan error, 1)
			if !tc.noHandoff {
				go func() {
					select {
					case id := <-fixture.dispatch:
						if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
							processed <- err
							return
						}
						var kind, account string
						if err := db.QueryRow(ctx, `SELECT r.kind,t.workspace_account_id FROM execution_requests r
JOIN execution_saved_query_targets t ON t.request_id=r.id WHERE r.id=$1`, id.String()).Scan(&kind, &account); err != nil {
							processed <- err
							return
						}
						assert.Equal(t, "delegated_workspace_saved_query", kind)
						assert.Equal(t, "workspace-account", account)
						if tc.change != "" {
							if _, err := db.Exec(ctx, tc.change); err != nil {
								processed <- err
								return
							}
						}
						_, err := fixture.isolated.Process(ctx, id)
						processed <- err
					case <-ctx.Done():
						processed <- ctx.Err()
					}
				}()
			}
			status := tc.status
			if status == 0 {
				status = http.StatusOK
			}
			response := request(t, http.MethodPost, path+tc.query+"/execute", token, "{}", status)
			if !tc.noHandoff {
				require.NoError(t, <-processed)
			}
			if tc.undo != "" {
				_, err := db.Exec(ctx, tc.undo)
				require.NoError(t, err)
			}
			if status == http.StatusOK {
				require.Contains(t, response, tc.result)
				require.Equal(t, before+1, history())
			} else {
				require.NotContains(t, response, marker)
				require.Equal(t, before, history())
			}
			require.NotContains(t, response, "opaque-provider-cursor")
			require.NotContains(t, response, "foreign-worksheet-data")
			require.NotContains(t, response, "workspace-renewed")
			require.NotContains(t, response, "synthetic-file")
			require.Equal(t, len(tc.routes), int(calls.Load()))
		})
	}
}

func assertWorksheetValuesFilter(t *testing.T, r *http.Request, worksheetID, rows, columns int64) {
	t.Helper()
	assert.Equal(t, http.MethodPost, r.Method)
	var body sheets.BatchGetValuesByDataFilterRequest
	if assert.NoError(t, json.NewDecoder(r.Body).Decode(&body)) && assert.Len(t, body.DataFilters, 1) {
		assert.Equal(t, "ROWS", body.MajorDimension)
		assert.Equal(t, "UNFORMATTED_VALUE", body.ValueRenderOption)
		assert.Equal(t, "SERIAL_NUMBER", body.DateTimeRenderOption)
		assert.Equal(t, &sheets.DataFilter{GridRange: &sheets.GridRange{SheetId: worksheetID, EndRowIndex: rows, EndColumnIndex: columns}}, body.DataFilters[0])
	}
}
