package snowflake

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"

	"github.com/Braidplane/braidplane-core/connector/param"
	sqlconnector "github.com/Braidplane/braidplane-core/connector/sql"
	snowflakeclient "github.com/Braidplane/braidplane-core/connector/sql/snowflake/client"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const (
	unquotedID     = `(?-i:[a-zA-Z_][a-zA-Z0-9_$]{0,254})`
	readIdentifier = `(?:` + unquotedID + `|"[^"\\{}\x00\r\n]{1,255}")`
	readTable      = readIdentifier + `(?:\s*\.\s*` + readIdentifier + `){0,2}`
	readValue      = `(?:\{\{\s*[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)*\s*\}\}|[-+]?[0-9]+(?:\.[0-9]+)?|'(?:[^'\\{}\r\n]|'')*'|TRUE|FALSE|NULL)`
	readCondition  = readIdentifier + `(?:\s*(?:=|<>|!=|<=|>=|<|>)\s*` + readValue + `|\s+IS\s+(?:NOT\s+)?NULL)`
	readSort       = readIdentifier + `(?:\s+(?:ASC|DESC))?`
)

var savedSelect = regexp.MustCompile(`(?i)^\s*SELECT\s+(?:DISTINCT\s+)?(?:\*|` + readIdentifier + `(?:\s*,\s*` + readIdentifier + `)*)\s+FROM\s+(` +
	readTable + `)(?:\s+WHERE\s+` + readCondition + `(?:\s+AND\s+` + readCondition + `)*)?(?:\s+ORDER\s+BY\s+` + readSort +
	`(?:\s*,\s*` + readSort + `)*)?(?:\s+LIMIT\s+[0-9]+)?\s*;?\s*$`)

var savedIdentifier = regexp.MustCompile(`(?i)` + readIdentifier)

// SupportsDelegatedSavedRead checks the saved statement and public connection before credential release.
func SupportsDelegatedSavedRead(configJSON, statementJSON []byte) bool {
	_, err := prepareDelegatedRead(configJSON, statementJSON, false)
	return err == nil
}

// WithDelegatedSavedRead binds a single admitted statement to the provider session.
func WithDelegatedSavedRead(ctx context.Context, configJSON, statementJSON []byte) (context.Context, error) {
	return withDelegatedRead(ctx, configJSON, statementJSON, false)
}

// SupportsDelegatedPipelineRead also allows retained output from the admitted SELECT.
func SupportsDelegatedPipelineRead(configJSON, statementJSON []byte) bool {
	_, err := prepareDelegatedRead(configJSON, statementJSON, true)
	return err == nil
}

// WithDelegatedPipelineRead binds the source statement to its queued provider session.
func WithDelegatedPipelineRead(ctx context.Context, configJSON, statementJSON []byte) (context.Context, error) {
	return withDelegatedRead(ctx, configJSON, statementJSON, true)
}

func withDelegatedRead(ctx context.Context, configJSON, statementJSON []byte, allowFile bool) (context.Context, error) {
	read, err := prepareDelegatedRead(configJSON, statementJSON, allowFile)
	if err != nil {
		return ctx, err
	}
	return snowflakeclient.WithSavedRead(ctx, read), nil
}

func prepareDelegatedRead(configJSON, statementJSON []byte, allowFile bool) (snowflakeclient.SavedRead, error) {
	var config Config
	var query struct {
		Type string
		SQL  string
	}
	if json.Unmarshal(configJSON, &config) != nil || !snowflakeclient.ValidSchemaAccount(config.Account) ||
		config.Database == "" || config.Schema == "" || config.Warehouse == "" ||
		json.Unmarshal(statementJSON, &query) != nil || query.Type != "snowflake" {
		return snowflakeclient.SavedRead{}, xerror.SourceQueryInvalid().Detail("Snowflake saved read requires the saved public connection and a Snowflake statement")
	}
	file, err := sqlconnector.FileOutputRequested(statementJSON)
	loc := savedSelect.FindStringSubmatchIndex(query.SQL)
	if err != nil || file && !allowFile || loc == nil {
		return snowflakeclient.SavedRead{}, xerror.SourceQueryInvalid().Detail("Snowflake delegated reads require an inline SELECT from a single table")
	}
	start, end := loc[2], loc[3]
	parts := savedIdentifier.FindAllString(query.SQL[start:end], -1)
	for i, part := range parts {
		if part[0] == '"' {
			parts[i] = part[1 : len(part)-1]
		} else {
			parts[i] = strings.ToUpper(part)
		}
	}
	table := parts[len(parts)-1]
	if strings.EqualFold(config.Schema, "INFORMATION_SCHEMA") ||
		(len(parts) >= 2 && parts[len(parts)-2] != config.Schema) ||
		(len(parts) == 3 && parts[0] != config.Database) {
		return snowflakeclient.SavedRead{}, xerror.SourceQueryInvalid().Detail("Snowflake table is outside the saved database and schema")
	}
	params := make(map[string]any)
	for _, name := range param.ExtractParamNames(query.SQL) {
		params[name] = nil
	}
	bound, _, err := param.BindParams(query.SQL, params, "?")
	if err != nil {
		return snowflakeclient.SavedRead{}, err
	}
	return snowflakeclient.SavedRead{
		Account: config.Account, Database: config.Database, Schema: config.Schema, Table: table,
		Original: bound, Referencing: bound[:start] + "IDENTIFIER(?)" + bound[end:],
	}, nil
}
