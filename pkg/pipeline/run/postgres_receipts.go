package run

import (
	"bytes"
	"encoding/json"
	"maps"
	"reflect"

	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

const MaxCheckpointBytes = 10 * 1024 * 1024

type PostgresReceipts struct {
	Origin postgresreceipt.Origin            `json:"origin"`
	Pins   map[slug.Slug]postgresreceipt.Pin `json:"pins"`
}

// PinPostgresReceipts is for initial preparation only. A recovery must use
// CheckPostgresReceipts and cannot manufacture missing evidence.
func (c *ReplayCheckpoint) PinPostgresReceipts(origin postgresreceipt.Origin, destinations map[slug.Slug]postgresreceipt.Destination) error {
	if c.PostgresReceipts != nil || c.RunSlug != origin.Root {
		return postgresreceipt.ErrInvalid
	}
	pins, err := c.receiptPins(origin, destinations)
	if err != nil {
		return err
	}
	candidate := *c
	candidate.PostgresReceipts = &PostgresReceipts{Origin: origin, Pins: pins}
	raw, err := json.Marshal(candidate)
	if err != nil || len(raw) > MaxCheckpointBytes {
		return postgresreceipt.ErrInvalid
	}
	var retained ReplayCheckpoint
	if json.Unmarshal(raw, &retained) != nil || retained.CheckPostgresReceipts(origin, destinations) != nil {
		return postgresreceipt.ErrInvalid
	}
	c.PostgresReceipts = candidate.PostgresReceipts
	return nil
}

// CheckPostgresReceipts requires independently authorized original scope and
// current destination identities before any lookup, even for confirmed sinks.
func (c *ReplayCheckpoint) CheckPostgresReceipts(origin postgresreceipt.Origin, destinations map[slug.Slug]postgresreceipt.Destination) error {
	if c.PostgresReceipts == nil || c.PostgresReceipts.Origin != origin {
		return postgresreceipt.ErrInvalid
	}
	pins, err := c.receiptPins(origin, destinations)
	if err != nil || !maps.Equal(c.PostgresReceipts.Pins, pins) {
		return postgresreceipt.ErrInvalid
	}
	return nil
}

func (c *ReplayCheckpoint) receiptPins(origin postgresreceipt.Origin, destinations map[slug.Slug]postgresreceipt.Destination) (map[slug.Slug]postgresreceipt.Pin, error) {
	plan, err := deploymentplan.Read(c.DeploymentPlan, c.DeploymentResolutionDigest)
	if err != nil || c.Pipeline == nil || !plan.Matches(c.OrgSlug, c.ProjectSlug, c.EnvironmentSlug, c.Pipeline.Metadata.Slug) ||
		!postgresreceipt.Enabled(plan.Pipeline) || c.CompiledPlanDigest != plan.CompiledDigest || !bytes.Equal(c.CompiledPlan, plan.CompiledPlan) || len(c.IncrementalSourceWindows) > 0 {
		return nil, postgresreceipt.ErrInvalid
	}
	targets := map[slug.Slug]deploymentplan.Target{}
	for _, target := range plan.Targets {
		if target.Role == "sink" {
			targets[target.Step] = target
		}
	}
	if len(c.Pipeline.Steps) != len(plan.Pipeline.Steps) || len(targets) != len(destinations) {
		return nil, postgresreceipt.ErrInvalid
	}
	pins := make(map[slug.Slug]postgresreceipt.Pin, len(targets))
	for i, step := range plan.Pipeline.Steps {
		saved := c.Pipeline.Steps[i]
		if saved.Slug != step.Slug || saved.Kind != step.Kind || !reflect.DeepEqual(saved.Sink, step.Sink) {
			return nil, postgresreceipt.ErrInvalid
		}
		if step.Sink == nil {
			result := c.Results[step.Slug]
			if _, ok := result.Payload(); !ok || !result.IsSuccess() {
				return nil, postgresreceipt.ErrInvalid
			}
			continue
		}
		input, ok := c.Results[step.Sink.Input.FromStep].Payload()
		if !ok {
			return nil, postgresreceipt.ErrInvalid
		}
		target := targets[step.Slug]
		pin, err := postgresreceipt.Identify(origin, destinations[step.Slug], c.DeploymentResolutionDigest, target.BindingRevision, target.ConfigDigest, step, input)
		if err != nil {
			return nil, err
		}
		pins[step.Slug] = pin
	}
	return pins, nil
}

// ReceiptStep records attempt-local evidence, never authority for a later write.
type ReceiptStep struct {
	Step    slug.Slug `json:"step"`
	State   string    `json:"state"`
	Refusal string    `json:"refusal,omitempty"`
}

func (s ReceiptStep) Guidance() string {
	switch s.Refusal {
	case "plan":
		return "Blocked. The full plan could not be verified. Check original inputs, version and destination bindings for missing or changed evidence."
	case "drift":
		return "Blocked. Write evidence differs from the original run. Reconcile the original destination before retrying."
	case "denied":
		return "Blocked. Access denied. Ask an administrator to review verification and write permissions separately."
	case "unconfirmed":
		return "Blocked. Cannot confirm the original write. Have an authorized operator check the destination and verifier access."
	}
	switch s.State {
	case "confirmed":
		return "Confirmed. Recovery rechecks the receipt and skips this write only on a match."
	case "verification_available":
		return "Verification available. The write may have committed. Recovery reads the receipt and never resends this claim. A missing or mismatched receipt blocks pending writes."
	case "unvisited":
		return "Unvisited. No dispatch recorded. Recovery can send retained rows only after all prior claims verify. Empty inputs stay empty."
	case "no_op":
		return "No-op. No rows to write. Recovery skips this empty input."
	case "failed":
		return "Failed before dispatch. Review the failed check. Recovery can send retained rows only after all prior claims verify."
	default:
		return "Blocked. Safe delivery could not be established. Check retained inputs, prior writers and audit availability before retrying."
	}
}
