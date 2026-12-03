package bigquery

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"

	bigqueryclient "github.com/Braidplane/braidplane-core/connector/bigquery/client"
	sqlconnector "github.com/Braidplane/braidplane-core/connector/sql"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// Match only syntax whose table and provider effects can be determined from the saved statement.
const (
	readID        = "[a-z_][a-z0-9_]*"
	readColumn    = "(?:" + readID + "|`" + readID + "`)"
	readTable     = `(?:[a-z0-9][a-z0-9-]*\.)?` + readID + `\.` + readID
	readValue     = `(?:\{\{[a-z_][a-z0-9_]*\}\}|@[a-z_][a-z0-9_]*|[-+]?[0-9]+(?:\.[0-9]+)?|'[^'\\\r\n]*'|TRUE|FALSE|NULL)`
	readCondition = readColumn + `(?:\s*(?:=|<>|!=|<=|>=|<|>)\s*` + readValue + `|\s+IS\s+(?:NOT\s+)?NULL)`
	readSort      = readColumn + `(?:\s+(?:ASC|DESC))?`
)

var delegatedSelect = regexp.MustCompile(`(?i)^\s*SELECT\s+(?:DISTINCT\s+)?(?:\*|` + readColumn + `(?:\s*,\s*` + readColumn + `)*)\s+FROM\s+(` +
	"`" + readTable + "`|" + readTable + `)(?:\s+WHERE\s+` + readCondition + `(?:\s+AND\s+` + readCondition + `)*)?` +
	`(?:\s+ORDER\s+BY\s+` + readSort + `(?:\s*,\s*` + readSort + `)*)?(?:\s+LIMIT\s+[0-9]+)?\s*;?\s*$`)

type delegatedReadKey struct{}

type delegatedReadScope struct{ allowFile bool }

// WithDelegatedSavedRead enables the table boundary for an authorized saved query.
func WithDelegatedSavedRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, delegatedReadKey{}, delegatedReadScope{})
}

// WithDelegatedPipelineRead allows a pipeline to retain the results of the authorized read.
func WithDelegatedPipelineRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, delegatedReadKey{}, delegatedReadScope{allowFile: true})
}

// SupportsDelegatedSavedRead classifies the saved SQL before credential renewal or provider I/O.
func SupportsDelegatedSavedRead(configJSON, statementJSON []byte) bool {
	return supportsDelegatedRead(configJSON, statementJSON, false)
}

// SupportsDelegatedPipelineRead admits the same table reads with optional retained output.
func SupportsDelegatedPipelineRead(configJSON, statementJSON []byte) bool {
	return supportsDelegatedRead(configJSON, statementJSON, true)
}

func supportsDelegatedRead(configJSON, statementJSON []byte, allowFile bool) bool {
	var config Config
	var query statement
	if !bigqueryclient.ValidDelegatedReadConfig(configJSON) || json.Unmarshal(configJSON, &config) != nil ||
		json.Unmarshal(statementJSON, &query) != nil || normalizedOperation(query.Operation) != operationQuery {
		return false
	}
	fileOutput, err := sqlconnector.FileOutputRequested(statementJSON)
	if err != nil || fileOutput && !allowFile {
		return false
	}
	_, _, err = delegatedTableRead(config, query.SQL)
	return err == nil
}

func delegatedTableRead(config Config, sql string) (bigqueryclient.GetTableRequest, string, error) {
	location := delegatedSelect.FindStringSubmatchIndex(sql)
	if location == nil {
		return bigqueryclient.GetTableRequest{}, "", xerror.SourceQueryInvalid().Detail("Delegated BigQuery reads require a direct table SELECT")
	}
	start, end := location[2], location[3]
	parts := strings.Split(strings.Trim(sql[start:end], "`"), ".")
	if len(parts) == 3 {
		if parts[0] != config.ProjectID {
			return bigqueryclient.GetTableRequest{}, "", xerror.SourceQueryInvalid().Detail("BigQuery table is outside the saved project")
		}
		parts = parts[1:]
	}
	if !regexpProjectID.MatchString(config.ProjectID) {
		return bigqueryclient.GetTableRequest{}, "", xerror.SourceQueryInvalid().Detail("Invalid saved BigQuery project")
	}
	request := bigqueryclient.GetTableRequest{ProjectID: config.ProjectID, DatasetID: parts[0], TableID: parts[1], Location: config.Location}
	return request, sql[:start] + "`" + strings.Join([]string{config.ProjectID, parts[0], parts[1]}, ".") + "`" + sql[end:], nil
}

var regexpProjectID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)
