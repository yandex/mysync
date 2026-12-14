package mysql

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGetReplicaStatusReturnsNilOnError(t *testing.T) {
	queryErr := errors.New("query execution was interrupted")
	for _, tc := range []struct {
		name       string
		queryError error
		wantError  error
	}{
		{"query error", queryErr, queryErr},
		{"no replica", sql.ErrNoRows, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := Mogrify(DefaultQueries[querySlaveStatus], map[string]any{"channel": ""})
			connector := &semiSyncClientsTestConnector{
				version:     Version{MajorVersion: 5, MinorVersion: 7, PatchVersion: 44},
				queryErrors: map[string][]error{query: {tc.queryError}},
			}
			node := newSemiSyncTestNode(t, connector, semiSyncDialectDisabled)

			status, err := node.GetReplicaStatus()
			require.ErrorIs(t, err, tc.wantError)
			require.Nil(t, status)
		})
	}
}

func TestSplitEventDefiner(t *testing.T) {
	tests := []struct {
		name         string
		definer      string
		expectedUser string
		expectedHost string
	}{
		{
			name:         "regular definer",
			definer:      "user@host",
			expectedUser: "user",
			expectedHost: "host",
		},
		{
			name:         "at sign in user",
			definer:      "user@domain@host",
			expectedUser: "user@domain",
			expectedHost: "host",
		},
		{
			name:         "definer without host separator",
			definer:      "user",
			expectedUser: "user",
			expectedHost: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			user, host := splitEventDefiner(tt.definer)
			require.Equal(t, tt.expectedUser, user)
			require.Equal(t, tt.expectedHost, host)
		})
	}
}
