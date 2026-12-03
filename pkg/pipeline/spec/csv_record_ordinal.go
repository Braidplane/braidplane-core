package spec

import (
	"github.com/Braidplane/braidplane-core/pkg/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
)

const CSVRecordOrdinalColumn = "csv_record_ordinal"

// AddCSVRecordOrdinal adds the guaranteed column to an owned query contract.
func AddCSVRecordOrdinal(contract *payload.Contract) {
	if contract == nil {
		return
	}
	if contract.Representation == model.ContractRepresentationUnknown {
		contract.Representation = model.ContractRepresentationRows
	}
	for i := range contract.Fields {
		field := &contract.Fields[i]
		if field.Name != CSVRecordOrdinalColumn {
			continue
		}
		field.Required = true
		field.Nullable = false
		if field.Type == model.ContractFieldTypeUnknown {
			field.Type = model.ContractFieldTypeValueInteger
		}
		return
	}
	contract.Fields = append(contract.Fields, payload.ContractField{
		Name:     CSVRecordOrdinalColumn,
		Type:     model.ContractFieldTypeValueInteger,
		Required: true,
	})
}
