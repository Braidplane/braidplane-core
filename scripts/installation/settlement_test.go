package installation_test

import (
	"os"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/pipeline/validate"
)

func TestSettlementReview(t *testing.T) {
	const file = "settlement/settlement.pipeline.yaml"
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	_, err = validate.Load(file, data)
	if err != nil {
		t.Fatal(err)
	}
}
