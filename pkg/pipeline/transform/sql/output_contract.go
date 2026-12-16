package sql

import (
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/model"
	pipepayload "github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// ValidateOutputContract checks runtime transform output against the declared contract.
// It dispatches by output kind so each representation can enforce shape rules consistently,
// and fails closed on unknown kinds to prevent silent validation gaps.
// Returns ErrOutputContractViolation (wrapped) on the first detected violation.
func ValidateOutputContract(
	output *pipepayload.Output,
	contract *pipepayload.Contract,
) error {
	switch output.OutputKind {
	case model.TransformOutputKindRows:
		return validateRowsOutputContract(output.Rows, contract)
	case model.TransformOutputKindJSON:
		return validateDocumentOutputContract(output.Document, contract)
	case model.TransformOutputKindCSV:
		// Check serialized values after scalar conversion.
		return validateCSVOutputContract(output.ColumnNames, output.CSV, contract)
	default:
		// Fail closed: unknown output kinds indicate missing validation logic,
		// not a valid output kind with deferred validation.
		return xerror.Wrapf(
			"unsupported output kind for contract validation: %v: %w",
			output.OutputKind,
			ErrOutputContractViolation,
		)
	}
}

// validateRowsOutputContract validates row outputs field-by-field, including nested paths
// and array element paths, because runtime SQL evaluation can produce structural drift that
// static SQL projection checks alone cannot guarantee.
func validateRowsOutputContract(rows []map[string]any, contract *pipepayload.Contract) error {
	return outputValidationError(pipepayload.ValidateContractFieldPaths(contract, rows))
}

func outputValidationError(failure *pipepayload.ContractFieldValidationError) error {
	if failure != nil {
		return xerror.Wrapf(
			"%s: %w",
			failure.Summary(),
			xerror.Join(ErrOutputContractViolation, failure),
		)
	}
	return nil
}

// validateDocumentOutputContract validates JSON outputs against the same contract
// semantics as row outputs so JSON mode remains behaviorally consistent with rows mode.
// JSON arrays are validated row-by-row; JSON objects are treated as one row.
func validateDocumentOutputContract(doc json.RawMessage, contract *pipepayload.Contract) error {
	if len(doc) == 0 {
		for _, field := range contract.Fields {
			if field.Required {
				return xerror.Wrapf(
					"document is empty: required field %q is missing: %w",
					field.Name,
					ErrOutputContractViolation,
				)
			}
		}
		return nil
	}

	if contract.RootShape != model.ContractRootShapeUnknown {
		rootShape := pipepayload.DetectJSONRootShape(doc)
		if rootShape != contract.RootShape {
			return xerror.Wrapf(
				"document: root_shape expects %s but got %s: %w",
				contract.RootShape,
				rootShape,
				ErrOutputContractViolation,
			)
		}
	}

	rows, _, err := pipepayload.ParseJSONBodyToRowsPreserveNumbers(doc)
	if err != nil {
		return xerror.Wrapf("document: %w", xerror.Join(ErrOutputContractViolation, err))
	}

	return validateRowsOutputContract(rows, contract)
}

// validateCSVOutputContract enforces required column presence and value validations for
// CSV output after parsing serialized scalars.
func validateCSVOutputContract(columnNames []string, csvBody string, contract *pipepayload.Contract) error {
	columnSet := make(map[string]struct{}, len(columnNames))
	for _, name := range columnNames {
		columnSet[name] = struct{}{}
	}

	for _, field := range contract.Fields {
		if _, exists := columnSet[field.Name]; !exists && field.Required {
			return xerror.Wrapf(
				"csv: required field %q is missing from column names: %w",
				field.Name,
				ErrOutputContractViolation,
			)
		}
	}
	if csvBody == "" {
		return nil
	}
	rows, _, err := pipepayload.ParseCSVBodyToRows([]byte(csvBody))
	if err != nil {
		return xerror.Wrapf("csv: %w", xerror.Join(ErrOutputContractViolation, err))
	}

	rows = pipepayload.CoerceContractFieldValidationRows(contract, rows)
	return outputValidationError(pipepayload.ValidateContractFieldValues(contract, rows))
}
