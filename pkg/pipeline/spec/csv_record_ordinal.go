package spec

import (
	"slices"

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
	if slices.ContainsFunc(contract.Fields, func(field payload.ContractField) bool {
		return field.Name == CSVRecordOrdinalColumn
	}) {
		return
	}
	contract.Fields = append(contract.Fields, payload.ContractField{
		Name:     CSVRecordOrdinalColumn,
		Type:     model.ContractFieldTypeValueInteger,
		Required: true,
	})
}
