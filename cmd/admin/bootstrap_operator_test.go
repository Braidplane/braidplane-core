package main

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBootstrapOperatorPasswordReadFailure(t *testing.T) {
	var out bytes.Buffer
	err := runBootstrapCLI(nil, bootstrapCommand{User: "alice", EmailOwnershipVerified: true}, iotest.ErrReader(io.ErrUnexpectedEOF), &out)
	require.ErrorContains(t, err, "read bootstrap password")
	require.Empty(t, out.String())
}

func TestBootstrapOperatorTransaction(t *testing.T) {
	const password = "synthetic orchid rainbow!"
	for _, tc := range []struct{ name, count, wantErr string }{
		{"first administrator", "0", ""},
		{"already provisioned", "1", "bootstrap is closed"},
		{"output lost after commit", "0", "write bootstrap result"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateOperatorConfig(t)
			steps := []operatorStep{{name: "begin"}, {name: "LockInstanceAdminRoleChanges"}, {name: "CountSuperAdmins", row: operatorRow(tc.count)}}
			if tc.count == "1" {
				steps = append(steps, operatorStep{name: "rollback"})
			} else {
				user := make([][]byte, 24)
				copy(user, operatorRow("1", "alice", "alice@example.test", "Alice Example", "hash", "user", "en"))
				user[13] = []byte("f")
				user[22], user[23] = []byte("1"), []byte("f")
				steps = append(steps,
					operatorStep{name: "CreateUser", params: 7, row: user, check: func(args [][]byte) {
						if assert.Len(t, args, 7) {
							assert.Equal(t, operatorRow("alice", "alice@example.test", "Alice Example"), args[:3])
							assert.NotEmpty(t, args[3])
							assert.NotContains(t, string(args[3]), password)
						}
					}},
					operatorStep{name: "MarkAsVerified", params: 2},
					operatorStep{name: "SetInstanceAdminUserRole", params: 2},
					operatorStep{name: "CreateInstanceAdminAudit", params: 3, check: func(args [][]byte) { assert.Equal(t, operatorRow("alice", "user", "super_admin"), args) }},
					operatorStep{name: "commit"})
			}
			expectOperatorSQL(t, steps...)
			var out bytes.Buffer
			var dst io.Writer = &out
			if tc.name == "output lost after commit" {
				dst = closedOperatorOutput{}
			}
			err := runBootstrapCLI(nil, bootstrapCommand{User: "alice", Name: "Alice Example", Email: "alice@example.test", EmailOwnershipVerified: true}, strings.NewReader(password+"\n"), dst)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.NotContains(t, err.Error(), password)
				require.Empty(t, out.String())
				return
			}
			require.NoError(t, err)
			require.Equal(t, "instance administrator bootstrapped for user alice\n", out.String())
		})
	}
}

func TestOperatorRoleChanges(t *testing.T) {
	for _, tc := range []struct{ action, role, want string }{
		{"grant", "super_admin", "granted"},
		{"revoke", "user", "revoked"},
		{"revoke", "super_admin", "cannot revoke the last"},
	} {
		t.Run(tc.action+" existing "+tc.role, func(t *testing.T) {
			isolateOperatorConfig(t)
			steps := []operatorStep{{name: "begin"}, {name: "LockInstanceAdminRoleChanges"}, {name: "FindInstanceAdminUserForUpdate", params: 1, row: operatorRow("alice", tc.role, "2026-03-01 10:00:00")}}
			last := tc.action == "revoke" && tc.role == "super_admin"
			if last {
				steps = append(steps, operatorStep{name: "CountSuperAdmins", row: operatorRow("1")}, operatorStep{name: "rollback"})
			} else {
				steps = append(steps, operatorStep{name: "commit"})
			}
			expectOperatorSQL(t, steps...)
			var out bytes.Buffer
			err := runAdminCLI([]string{tc.action, "--user", "alice"}, &out, io.Discard)
			if last {
				require.ErrorContains(t, err, tc.want)
				require.Empty(t, out.String())
				return
			}
			require.NoError(t, err)
			require.Equal(t, "instance administrator "+tc.want+" for user alice\n", out.String())
		})
	}
}

func TestOperatorGrantOutputFailureAfterCommit(t *testing.T) {
	isolateOperatorConfig(t)
	expectOperatorSQL(t, operatorStep{name: "begin"}, operatorStep{name: "LockInstanceAdminRoleChanges"},
		operatorStep{name: "FindInstanceAdminUserForUpdate", params: 1, row: operatorRow("alice", "user", "2026-03-01 10:00:00")},
		operatorStep{name: "SetInstanceAdminUserRole", params: 2, check: func(args [][]byte) { assert.Equal(t, operatorRow("super_admin", "alice"), args) }},
		operatorStep{name: "CreateInstanceAdminAudit", params: 3, check: func(args [][]byte) { assert.Equal(t, operatorRow("alice", "user", "super_admin"), args) }},
		operatorStep{name: "commit"})
	require.ErrorIs(t, runAdminCLI([]string{"grant", "--user", "alice"}, closedOperatorOutput{}, io.Discard), io.ErrClosedPipe)
}
