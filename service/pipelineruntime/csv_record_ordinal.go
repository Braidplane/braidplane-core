package pipelineruntime

import (
	"strings"

	"github.com/Braidplane/braidplane-core/connector/filedata"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const csvRecordOrdinal = "csv_record_ordinal"

func contractWithCSVRecordOrdinal(base *payload.Contract) *payload.Contract {
	contract := payload.CloneContract(base)
	if contract == nil {
		contract = &payload.Contract{}
	}
	contract.Representation = model.ContractRepresentationRows
	// Cached schemas combine fields from multiple files. Reject actual header collisions at read time.
	fields := contract.Fields[:0]
	for _, field := range contract.Fields {
		if !strings.EqualFold(field.Name, csvRecordOrdinal) {
			fields = append(fields, field)
		}
	}
	contract.Fields = append(fields, payload.ContractField{
		Name:     csvRecordOrdinal,
		Type:     model.ContractFieldTypeValueInteger,
		Required: true,
	})
	return contract
}

func withCSVRecordOrdinal(execution *result.ExecutionResult) (*result.ExecutionResult, error) {
	if execution == nil {
		return nil, xerror.UnexpectedRequired(xerror.Query)
	}
	file, _ := execution.File()
	if file == nil || file.Format != filedata.QueryFormatCSV.String() || file.Operation == "write" {
		return nil, xerror.InvalidInput(xerror.Query).WithPublicDetail("include_csv_record_ordinal requires a structured CSV read.")
	}
	for _, column := range file.ColumnNames {
		if strings.EqualFold(column, csvRecordOrdinal) {
			return nil, xerror.InvalidInput(xerror.Query).WithPublicDetail("CSV header conflicts with csv_record_ordinal. Rename the header or disable include_csv_record_ordinal.")
		}
	}

	enriched := execution.Clone()
	file, _ = enriched.File()
	file.ColumnNames = append(file.ColumnNames, csvRecordOrdinal)
	// The parser emits one row per logical record, in file order.
	for i, row := range file.Rows {
		row[csvRecordOrdinal] = i + 1
	}
	return enriched, nil
}
