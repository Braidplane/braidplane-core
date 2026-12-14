package deploymentplan

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sync"

	"github.com/Braidplane/braidplane-core/pkg/slug"
)

type (
	sourcePinKey struct{}
	sourcePin    struct {
		mu     sync.Mutex
		step   slug.Slug
		digest string
	}
)

// WithSourcePin binds one step across independently queued windows. Flat
// deployments also use it, even when there is no compiled deployment plan.
func WithSourcePin(ctx context.Context, step slug.Slug, expected string) context.Context {
	return context.WithValue(ctx, sourcePinKey{}, &sourcePin{step: step, digest: expected})
}

// PinSource records only the source identity, configuration version and
// credential lifecycle reference. Never pass credential material or pool keys.
func PinSource(ctx context.Context, source slug.Slug, configVersion, reference string) error {
	pin, ok := ctx.Value(sourcePinKey{}).(*sourcePin)
	if !ok {
		return nil
	}
	step, _ := ctx.Value(stepKey{}).(slug.Slug)
	if step == "" {
		return ErrInvalid
	}
	if step != pin.step {
		return nil
	}
	if source == "" || configVersion == "" || reference == "" {
		return ErrInvalid
	}
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(source.String()+"\x00"+configVersion+"\x00"+reference)))
	pin.mu.Lock()
	defer pin.mu.Unlock()
	if pin.digest != "" && pin.digest != digest {
		return ErrInvalid.WithPublicDetail("The backfill source or credential revision changed. Check the account and start a new series for the remaining range.")
	}
	pin.digest = digest
	return nil
}

func SourcePin(ctx context.Context) string {
	pin, ok := ctx.Value(sourcePinKey{}).(*sourcePin)
	if !ok {
		return ""
	}
	pin.mu.Lock()
	defer pin.mu.Unlock()
	return pin.digest
}
