package main

import (
	"bytes"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

type closedOperatorOutput struct{}

func (closedOperatorOutput) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestArtifactActivationResults(t *testing.T) {
	for _, tc := range []struct {
		name, action  string
		step          operatorStep
		want, failure string
	}{
		{"enabled", "enable", operatorStep{name: "SetArtifactHandoffActivation", params: 1, row: operatorRow("t")}, "artifact handoff enabled\n", ""},
		{"disabled", "disable", operatorStep{name: "SetArtifactHandoffActivation", params: 1, row: operatorRow("f")}, "artifact handoff disabled\n", ""},
		{"missing", "status", operatorStep{name: "GetArtifactHandoffActivation", row: operatorRow()}, "", "activation record is missing"},
		{"interrupted", "status", operatorStep{name: "GetArtifactHandoffActivation", code: "57014"}, "", "access artifact handoff activation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateOperatorConfig(t)
			if tc.action != "status" {
				tc.step.check = func(args [][]byte) {
					assert.Equal(t, operatorRow(map[string]string{"enable": "t", "disable": "f"}[tc.action]), args)
				}
			}
			expectOperatorSQL(t, tc.step)
			var out bytes.Buffer
			err := runAdminCLI([]string{"artifact-handoff", tc.action}, &out, io.Discard)
			if tc.failure != "" {
				require.ErrorContains(t, err, tc.failure)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, out.String())
		})
	}
	t.Run("broken output", func(t *testing.T) {
		isolateOperatorConfig(t)
		expectOperatorSQL(t, operatorStep{name: "GetArtifactHandoffActivation", row: operatorRow("t")})
		require.ErrorIs(t, runAdminCLI([]string{"artifact-handoff", "status"}, closedOperatorOutput{}, io.Discard), io.ErrClosedPipe)
	})
}

func TestFTPQualificationTransaction(t *testing.T) {
	const configJSON = `{"host":"ftp.example.test","base_path":"/"}`
	digest, err := connector.PublicConfigDigest(model.DataSourceTypeFTP, []byte(configJSON))
	require.NoError(t, err)
	for _, tc := range []struct{ name, readCode, writeCode, failure string }{
		{"accepted", "", "", ""},
		{"missing", "", "", "active writable FTP source"},
		{"unsafe config", "", "", "cannot be pinned safely"},
		{"lock interrupted", "57014", "", "load FTP artifact binding"},
		{"invalid directory", "", "23514", "invalid FTP artifact qualification"},
		{"write interrupted", "", "57014", "write FTP artifact qualification"},
		{"broken output", "", "", "write FTP artifact qualification result"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateOperatorConfig(t)
			lock := operatorStep{name: "LockFTPArtifactQualificationBinding", params: 5, code: tc.readCode, row: operatorRow("7", "12", "2026-03-01 10:00:00+00", "ftp", configJSON, "ftp-key", "2026-03-02 11:00:00+00"), check: func(args [][]byte) {
				assert.Equal(t, operatorRow("dev", "example", "demo", "exports", "files"), args)
			}}
			if tc.name == "unsafe config" {
				lock.row[4] = []byte(`{"host":"{{synthetic-host}}","base_path":"/"}`)
			}
			if tc.name == "missing" {
				lock.row = operatorRow()
			}
			steps := []operatorStep{{name: "begin"}, lock}
			if tc.readCode == "" && len(lock.row) > 0 && tc.name != "unsafe config" {
				steps = append(steps, operatorStep{name: "SetFTPArtifactQualification", params: 6, code: tc.writeCode, check: func(args [][]byte) {
					assert.Equal(t, operatorRow("7", "12", "2026-03-01T10:00:00Z", digest, "ftp-key/2026-03-02T11:00:00Z", "reserved"), args)
				}})
			}
			end := "rollback"
			if tc.failure == "" || tc.name == "broken output" {
				end = "commit"
			}
			expectOperatorSQL(t, append(steps, operatorStep{name: end})...)
			var out bytes.Buffer
			var dst io.Writer = &out
			if tc.name == "broken output" {
				dst = closedOperatorOutput{}
			}
			err := runAdminCLI([]string{"artifact-handoff", "qualify", "--organization", "example", "--project", "demo", "--environment", "dev", "--pipeline", "exports", "--binding", "files", "--directory", "reserved"}, dst, io.Discard)
			if tc.failure != "" {
				require.ErrorContains(t, err, tc.failure)
				require.NotContains(t, err.Error(), "synthetic-host")
				require.Empty(t, out.String())
				return
			}
			require.NoError(t, err)
			require.Equal(t, "FTP artifact binding qualified\n", out.String())
		})
	}
}

func TestFTPQualificationRejectsInvalidBindingBeforeTransaction(t *testing.T) {
	err := qualifyFTPArtifactBinding(t.Context(), nil, artifactQualificationCommand{Organization: "example", Project: "demo", Environment: "dev", Pipeline: "exports", Binding: "../files"})
	require.ErrorContains(t, err, "valid slugs")
}
