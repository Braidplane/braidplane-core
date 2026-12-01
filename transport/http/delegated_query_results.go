package http

import (
	"encoding/json"
	"net/http"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func retainedQueryExecutionResponse(execution *queriessvc.QueryExecution, delegated bool) (api.QueryExecutionRecord, error) {
	record, err := queryExecutionToHTTP(execution)
	if err != nil || !delegated {
		return record, err
	}
	err = redactRetainedQueryResult(&record.Result, record.Status)
	return record, err
}

func redactRetainedQueryResult(result *api.QueryExecutionResult, status string) error {
	var envelope struct {
		Duration int             `json:"duration_ms"`
		Kind     string          `json:"result_type"`
		Type     string          `json:"type"`
		Success  bool            `json:"success"`
		Error    string          `json:"error,omitempty"`
		Payload  json.RawMessage `json:"payload"`
	}
	raw, err := result.MarshalJSON()
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return err
	}
	envelope.Success = envelope.Success && status == "success"
	if !envelope.Success {
		envelope.Error = "The saved query execution failed."
	} else {
		envelope.Error = ""
	}

	// Legacy API-shaped rows can contain undocumented provider fields.
	var fields []string
	switch envelope.Kind {
	case "sql":
		fields = []string{"column_names", "row_count", "rows"}
		if envelope.Success {
			fields = append(fields, "file")
		}
	case "mongodb":
		fields = []string{"operation_type", "document_count", "deleted_count", "matched_count", "modified_count", "upserted_count"}
		if envelope.Success {
			fields = append(fields, "documents", "inserted_id", "upserted_id")
		}
	case "http":
		var response struct {
			StatusCode int `json:"status_code"`
		}
		if err := json.Unmarshal(envelope.Payload, &response); err != nil {
			return err
		}
		fields = []string{"status_code"}
		if envelope.Success && response.StatusCode >= http.StatusOK && response.StatusCode < http.StatusMultipleChoices {
			fields = append(fields, "body", "file")
		}
	case "object_rows":
		fields = []string{"column_names", "has_more", "object_type", "operation", "row_count", "rows", "next_cursor"}
	case "ftp", "git", "s3", "workspace_file":
		fields = []string{"column_names", "format", "is_headless_csv", "is_headless_spreadsheet", "operation", "range", "row_count", "sheet", "written_bytes", "written_rows", "mime_type"}
		if envelope.Success {
			fields = append(fields, "rows", "file")
		}
	default:
		return xerror.Unexpected().Detail("unknown retained query result type")
	}
	if err := retainQueryResultFields(&envelope.Payload, fields, !envelope.Success); err != nil {
		return err
	}
	raw, err = json.Marshal(envelope)
	if err != nil {
		return err
	}
	return result.UnmarshalJSON(raw)
}

func retainQueryResultFields(raw *json.RawMessage, fields []string, clearRows bool) error {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(*raw, &payload); err != nil {
		return err
	}
	if payload == nil {
		return nil
	}
	projected := make(map[string]json.RawMessage, len(fields))
	for _, field := range fields {
		if field == "rows" && clearRows {
			projected[field] = json.RawMessage("[]")
			continue
		}
		if field == "next_cursor" {
			projected[field] = json.RawMessage("null")
			continue
		}
		value, ok := payload[field]
		if !ok {
			continue
		}
		if field == "file" {
			if err := retainQueryResultFields(&value, []string{"digest", "digest_algorithm", "filename", "mime_type", "size_bytes"}, false); err != nil {
				return err
			}
		}
		projected[field] = value
	}
	var err error
	*raw, err = json.Marshal(projected)
	return err
}
