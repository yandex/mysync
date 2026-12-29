package app

import (
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	nodestate "github.com/yandex/mysync/internal/app/node_state"
	"github.com/yandex/mysync/internal/config"
)

func TestGetAvailabilityZone(t *testing.T) {
	cases := []struct {
		fqdn      string
		separator string
		want      string
	}{
		{"vla-mydb-1.db.yandex.net", "-", "vla"},
		{"rc1a-mydb-2.db.yandex.net", "-", "rc1a"},
		{"mydb-1", "-", "mydb"},
		// no separator in hostname means same zone as all others
		{"mysql1", "-", ""},
		// empty separator means all hosts in one zone
		{"vla-host-1", "", ""},
		{"", "-", ""},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, getAvailabilityZone(tc.fqdn, tc.separator), tc.fqdn)
	}
}

func newTestOfflineFilter(pct int, separator string) OfflineModeFilter {
	logger := zerolog.Nop()
	return NewOfflineModeFilter(&config.Config{
		OfflineModeMaxOfflinePct: pct,
		OfflineModeAZSeparator:   separator,
	}, &logger)
}

func TestOfflineModeFilterLimits(t *testing.T) {
	state := map[string]*nodestate.NodeState{
		"mysql1": {},
		"mysql2": {IsOffline: true},
	}
	for _, pct := range []int{-1, 0} {
		filter := newTestOfflineFilter(pct, "-")
		require.False(t, filter.CanSetOffline("mysql1", state, nil), "limit %d%%", pct)
	}
	for _, pct := range []int{100, 110} {
		filter := newTestOfflineFilter(pct, "-")
		require.True(t, filter.CanSetOffline("mysql1", state, nil), "limit %d%%", pct)
		require.True(t, filter.CanSetOffline("mysql1", nil, nil), "limit %d%%", pct)
	}
}

func TestOfflineModeFilterWithinZone(t *testing.T) {
	filter := newTestOfflineFilter(50, "-")
	require.False(t, filter.CanSetOffline("vla-1", nil, nil))

	state := map[string]*nodestate.NodeState{
		"vla-1": {},
		"vla-2": {},
		"sas-1": {IsOffline: true},
		"sas-2": {IsOffline: true},
	}
	require.True(t, filter.CanSetOffline("vla-1", state, nil))
	require.True(t, filter.CanSetOffline("vla-1", state, map[string]int{"sas": 1}))
	require.False(t, filter.CanSetOffline("vla-1", state, map[string]int{"vla": 1}))

	state["vla-1"].IsOffline = true
	require.False(t, filter.CanSetOffline("vla-2", state, nil))
}

func TestOfflineModeFilterWithoutZone(t *testing.T) {
	filter := newTestOfflineFilter(50, "-")
	state := map[string]*nodestate.NodeState{"mysql1": {}, "mysql2": {}}
	require.True(t, filter.CanSetOffline("mysql1", state, nil))

	state["mysql1"].IsOffline = true
	require.False(t, filter.CanSetOffline("mysql2", state, nil))
}

func TestOfflineModeFilterEmptySeparator(t *testing.T) {
	filter := newTestOfflineFilter(50, "")
	state := map[string]*nodestate.NodeState{"vla-1": {}, "sas-1": {}}
	require.True(t, filter.CanSetOffline("vla-1", state, nil))

	state["vla-1"].IsOffline = true
	require.False(t, filter.CanSetOffline("sas-1", state, nil))
}

func TestOfflineModeFilterRoundsDown(t *testing.T) {
	state := map[string]*nodestate.NodeState{"vla-1": {}, "vla-2": {}, "vla-3": {}}
	require.False(t, newTestOfflineFilter(32, "-").CanSetOffline("vla-1", state, nil))
	require.True(t, newTestOfflineFilter(33, "-").CanSetOffline("vla-1", state, nil))
}
