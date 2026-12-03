package pipelineruntime

import (
	"strings"

	"github.com/Braidplane/braidplane-core/connector/filedata"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func contractWithCSVRecordOrdinal(base *payload.Contract) *payload.Contract {
	contract := payload.CloneContract(base)
	if contract == nil {
		contract = &payload.Contract{}
	}
	// Cached schemas combine fields from multiple files. Reject actual header collisions at read time.
	fields := contract.Fields[:0]
	for _, field := range contract.Fields {
		if !strings.EqualFold(field.Name, pipelinespec.CSVRecordOrdinalColumn) {
			fields = append(fields, field)
		}
	}
	contract.Fields = fields
	pipelinespec.AddCSVRecordOrdinal(contract)
	return contract
}

func withCSVRecordOrdinal(execution *result.ExecutionResult, maxResponseBytes int64) (*result.ExecutionResult, error) {
	if execution == nil {
		return nil, xerror.UnexpectedRequired(xerror.Query)
	}
	file, _ := execution.File()
	if file == nil || file.Format != filedata.QueryFormatCSV.String() || file.Operation == "write" {
		return nil, xerror.InvalidInput(xerror.Query).WithPublicDetail("include_csv_record_ordinal requires a structured CSV read.")
	}
	for _, column := range file.ColumnNames {
		if strings.EqualFold(column, pipelinespec.CSVRecordOrdinalColumn) {
			return nil, xerror.InvalidInput(xerror.Query).WithPublicDetail("CSV header conflicts with csv_record_ordinal. Rename the header or disable include_csv_record_ordinal.")
		}
	}

	enriched := execution.Clone()
	file, _ = enriched.File()
	file.ColumnNames = append(file.ColumnNames, pipelinespec.CSVRecordOrdinalColumn)
	// The parser emits one row per logical record, in file order.
	for i, row := range file.Rows {
		row[pipelinespec.CSVRecordOrdinalColumn] = i + 1
	}
	if err := enriched.CheckResponseSize(maxResponseBytes); err != nil {
		return nil, err
	}
	return enriched, nil
}
