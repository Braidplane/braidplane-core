package postgresreceipt

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"hash"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Braidplane/braidplane-core/pkg/decimal"
	"github.com/Braidplane/braidplane-core/pkg/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
)

// Origin comes from the original authorized run, never the current attempt.
type Origin struct {
	Installation, Root                                    string
	Organization, Project, Environment, Pipeline, Version int64
}

// Destination contains trusted owner identities, never a connection string.
// Generation fences discontinuous database histories.
type Destination struct {
	Provider                       model.DataSourceType
	Database, Relation, Generation string
}

// Pin is safe to retain alongside the immutable deployment and source outputs.
// It contains neither plaintext rows nor provider credentials.
type Pin struct {
	Key    string `json:"key"`
	Target string `json:"target"`
	Digest string `json:"digest"`
}

type tuple struct{ hash.Hash }

func (t tuple) count(n int) { _, _ = t.Write(binary.BigEndian.AppendUint64(nil, uint64(n))) } //nolint:gosec // Only byte and collection lengths.
func (t tuple) fields(values ...string) {
	for _, v := range values {
		t.count(len(v))
		_, _ = t.Write([]byte(v))
	}
}
func (t tuple) digest() string { return hex.EncodeToString(t.Sum(nil)) }
func valid(s string) bool      { return s != "" && utf8.ValidString(s) && !strings.ContainsRune(s, 0) }

// Identify hashes exactly one positional rows argument. V1 accepts no named bindings.
func Identify(origin Origin, dest Destination, plan, binding, config string, step spec.Step, input *payload.Payload) (Pin, error) {
	if !valid(origin.Installation) || !valid(origin.Root) || origin.Organization <= 0 || origin.Project <= 0 || origin.Environment <= 0 || origin.Pipeline <= 0 || origin.Version <= 0 ||
		!valid(plan) || step.Sink == nil || step.Slug == "" || input == nil || input.Representation != model.ContractRepresentationRows || input.RowCount != len(input.Rows) {
		return Pin{}, ErrInvalid
	}
	sql, err := statement(step.Sink)
	if err != nil {
		return Pin{}, err
	}
	key := tuple{sha256.New()}
	key.fields("braidplane/postgres/effect/v1", origin.Installation)
	for _, id := range []int64{origin.Organization, origin.Project, origin.Environment, origin.Pipeline} {
		key.fields(strconv.FormatInt(id, 10))
	}
	key.fields(origin.Root, step.Slug.String())
	pin := Pin{Key: key.digest(), Target: dest.Target(binding, config, step.Sink.DataSourceSlug.String())}
	if pin.Target == "" {
		return Pin{}, ErrInvalid
	}
	evidence := tuple{sha256.New()}
	evidence.fields("braidplane/postgres/evidence/v1", pin.Key, pin.Target, strconv.FormatInt(origin.Version, 10), plan, *step.Sink.PostgresReceipt, sql, "rows/v1")
	fields := step.Sink.InputContract.Fields
	if len(input.ColumnNames) != len(fields) {
		return Pin{}, ErrInvalid
	}
	evidence.count(len(fields))
	for i, f := range fields {
		if input.ColumnNames[i] != f.Name {
			return Pin{}, ErrInvalid
		}
		evidence.fields(f.Name, f.Type.String())
	}
	evidence.count(len(input.Rows))
	for _, row := range input.Rows {
		if len(row) != len(fields) {
			return Pin{}, ErrInvalid
		}
		for _, f := range fields {
			value, ok := row[f.Name]
			if !ok || !evidence.cell(f, value) {
				return Pin{}, ErrInvalid
			}
		}
	}
	pin.Digest = evidence.digest()
	return pin, nil
}

func (t tuple) cell(f payload.ContractField, v any) bool {
	if v == nil {
		_, _ = t.Write([]byte{0})
		return f.Nullable
	}
	_, _ = t.Write([]byte{1})
	switch f.Type {
	case model.ContractFieldTypeValueString:
		s, ok := v.(string)
		if !ok || !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
			return false
		}
		t.fields(s)
	case model.ContractFieldTypeValueBoolean:
		b, ok := v.(bool)
		if !ok {
			return false
		}
		if b {
			_, _ = t.Write([]byte{1})
		} else {
			_, _ = t.Write([]byte{0})
		}
	case model.ContractFieldTypeValueInteger:
		var n int64
		switch x := v.(type) {
		case int:
			n = int64(x)
		case int64:
			n = x
		case json.Number:
			i, err := x.Int64()
			if err != nil || !json.Valid([]byte(x)) {
				return false
			}
			n = i
		default:
			return false
		}
		t.fields(strconv.FormatInt(n, 10))
	case model.ContractFieldTypeValueDecimal:
		d, err := decimal.From(v)
		if err != nil || d.Inexact() {
			return false
		}
		fixed, err := d.Quantize(*f.Precision, *f.Scale)
		if err != nil || fixed.Inexact() || fixed.Cmp(d) != 0 {
			return false
		}
		coefficient := strings.Replace(fixed.String(), ".", "", 1)
		coefficient = strings.TrimLeft(strings.TrimPrefix(coefficient, "-"), "0")
		if coefficient == "" {
			coefficient = "0"
		} else if strings.HasPrefix(fixed.String(), "-") {
			coefficient = "-" + coefficient
		}
		t.fields(coefficient, strconv.Itoa(*f.Scale))
	default:
		return false
	}
	return true
}

// Target lets a verifier check the resolved endpoint without any business inputs.
func (dest Destination) Target(binding, config, source string) string {
	if dest.Provider != model.DataSourceTypePostgres || !valid(dest.Database) || !valid(dest.Relation) || !valid(dest.Generation) || !valid(binding) || !valid(config) || !valid(source) {
		return ""
	}
	target := tuple{sha256.New()}
	target.fields("braidplane/postgres/target/v1", binding, config, dest.Database, dest.Relation, dest.Generation, source)
	return target.digest()
}
