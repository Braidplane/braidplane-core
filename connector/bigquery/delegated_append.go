package bigquery

import (
	"encoding/json"
	"strings"
	"unicode"

	bigqueryclient "github.com/Braidplane/braidplane-core/connector/bigquery/client"
	sqlconnector "github.com/Braidplane/braidplane-core/connector/sql"
)

// SupportsDelegatedAppend checks the saved destination and operation before credential release.
func SupportsDelegatedAppend(configJSON, statementJSON []byte) bool {
	var config Config
	var appendRows statement
	if !bigqueryclient.ValidDelegatedReadConfig(configJSON) || json.Unmarshal(configJSON, &config) != nil ||
		json.Unmarshal(statementJSON, &appendRows) != nil {
		return false
	}
	fileOutput, err := sqlconnector.FileOutputRequested(statementJSON)
	return err == nil && !fileOutput && validDelegatedAppend(config, appendRows)
}

func validDelegatedAppend(config Config, stmt statement) bool {
	return normalizedOperation(stmt.Operation) == operationInsertRows && regexpProjectID.MatchString(config.ProjectID) &&
		validAppendPathSegment(insertDataset(config, stmt)) && validAppendPathSegment(strings.TrimSpace(stmt.Table))
}

func insertDataset(config Config, stmt statement) string {
	if dataset := strings.TrimSpace(stmt.Dataset); dataset != "" {
		return dataset
	}
	return strings.TrimSpace(config.DefaultDataset)
}

func validAppendPathSegment(name string) bool {
	return name != "" && !strings.ContainsAny(name, ".\\/%?#") && !strings.ContainsFunc(name, unicode.IsControl)
}
