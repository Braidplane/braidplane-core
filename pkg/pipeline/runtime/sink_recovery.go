package runtime

import "slices"

// SinkRecoveryEvidence contains the public fields needed to explain a sink attempt.
// Only the service can decide whether to allow recovery.
type SinkRecoveryEvidence struct {
	Outcome        string
	Strategy       string
	EffectState    string
	OperationType  string
	SavedOperation bool
	ParameterKeys  []string
}

// Hint describes recovery without inferring delivery from the run status.
func (input SinkRecoveryEvidence) Hint() string {
	const unavailable = "Recovery eligibility is undetermined. Verify the provider outcome before repeating this write."
	switch input.Outcome {
	case "confirmed":
		switch input.Strategy {
		case "unsafe":
			return "Recovery is blocked for this completed unsafe write. Reconcile the provider outcome."
		case "naturally_idempotent", "idempotent_with_key", "deduplicated_by_ledger":
			return "Recovery skips this confirmed write."
		}
	case "no_op":
		return "No provider write was made. Review the empty-input policy if data was expected."
	case "failed":
		return "No dispatch began for this attempt. Recovery can attempt the write with retained inputs if the ledger has no prior claim."
	case "unknown":
		switch input.Strategy {
		case "naturally_idempotent":
			if input.OperationType == "s3" && (input.ParameterKeys == nil || slices.Contains(input.ParameterKeys, "overwrite")) {
				return "For a claimed S3 write, recovery can only read back the original object. This requires a deterministic overwrite and retained inputs. The bytes, content type and user metadata must all match. A missing object, mismatch or failed check keeps recovery blocked."
			}
		case "deduplicated_by_ledger":
			if input.OperationType == "http" && !input.SavedOperation && slices.Contains(input.ParameterKeys, "record_updates") {
				return "With the original rows and an eligible inline HTTP update, recovery skips confirmed records and reads back each uncertain record. A matching identity and fields let recovery continue to pending records. A mismatch or failed readback keeps recovery blocked."
			}
		case "unsafe":
			return "Recovery is blocked for an uncertain unsafe write. Reconcile the provider outcome."
		case "idempotent_with_key":
			// A key alone does not override an existing ledger claim.
		}
		if input.EffectState == "in_progress" {
			return "The ledger already has a claim for this write. Recovery cannot repeat it. Verify the outcome at the destination."
		}
		if input.Strategy == "naturally_idempotent" || input.Strategy == "idempotent_with_key" {
			return "Recovery checks the ledger. It can attempt the write with retained inputs if there is no prior claim. An unresolved claim blocks another write."
		}
	}
	return unavailable
}
