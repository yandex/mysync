package nodestate

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIsRoleUnknown(t *testing.T) {
	var missing *NodeState
	require.False(t, missing.IsRoleUnknown())
	require.False(t, (&NodeState{}).IsRoleUnknown())
	require.False(t, (&NodeState{PingOk: true, IsMaster: true}).IsRoleUnknown())
	require.False(t, (&NodeState{PingOk: true, SlaveState: &SlaveState{}}).IsRoleUnknown())
	require.True(t, (&NodeState{PingOk: true}).IsRoleUnknown())
}

func TestNeedsSemiSyncSlaveRecovery(t *testing.T) {
	active, inactive := true, false
	testCases := []struct {
		name  string
		state *NodeState
		want  bool
	}{
		{name: "node unavailable"},
		{name: "semi-sync state unavailable", state: &NodeState{}},
		{
			name:  "plugin disabled",
			state: &NodeState{SemiSyncState: &SemiSyncState{}},
			want:  true,
		},
		{
			name:  "enabled with unknown connection status",
			state: &NodeState{SemiSyncState: &SemiSyncState{SlaveEnabled: true}},
		},
		{
			name:  "enabled but connection still asynchronous",
			state: &NodeState{SemiSyncState: &SemiSyncState{SlaveEnabled: true, SlaveActive: &inactive}},
			want:  true,
		},
		{
			name:  "registered semi-sync connection",
			state: &NodeState{SemiSyncState: &SemiSyncState{SlaveEnabled: true, SlaveActive: &active}},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.state.NeedsSemiSyncSlaveRecovery())
		})
	}
}

func TestStringerWorksOnNodeState(t *testing.T) {
	ns := &NodeState{}
	nsStr := fmt.Sprintf("%v", ns)
	if nsStr != "<ping=ERR repl=??? sync=??? ro=false offline=false lag=0.00 du=??? cr=??? gtid=???>" {
		t.Errorf("%s", ns)
	}

	ns.IsMaster = false
	ns.MasterState = new(MasterState)
	ns.MasterState.ExecutedGtidSet = "6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-101"
	ns.SlaveState = new(SlaveState)
	ns.SlaveState.ExecutedGtidSet = "6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-40"

	nsStr = fmt.Sprintf("%v", ns)

	require.Equal(
		t,
		"<ping=ERR repl= sync=??? ro=false offline=false lag=NaN du=??? cr=??? gtid=6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-40>",
		nsStr,
	)

	ns.ShowOnlyGTIDDiff = true
	nsStr = fmt.Sprintf("%v", ns)

	require.Equal(
		t,
		"<ping=ERR repl= sync=??? ro=false offline=false lag=NaN du=??? cr=??? gtid=source ahead on: 6dbc0b04-4b09-43dc-86cc-9af852ded919:41-101>",
		nsStr,
	)
}

func TestStringerWorksOnNodeStateMap(t *testing.T) {
	m := make(map[string]*NodeState)
	m["a"] = &NodeState{}
	m["b"] = &NodeState{}
	m["c"] = &NodeState{}

	mStr := fmt.Sprintf("%v", m)

	require.Equal(
		t,
		"map[a:<ping=ERR repl=??? sync=??? ro=false offline=false lag=0.00 du=??? cr=??? gtid=???> b:<ping=ERR repl=??? sync=??? ro=false offline=false lag=0.00 du=??? cr=??? gtid=???> c:<ping=ERR repl=??? sync=??? ro=false offline=false lag=0.00 du=??? cr=??? gtid=???>]",
		mStr,
	)
}

func newMockNodeState() *NodeState {
	return &NodeState{
		SlaveState: &SlaveState{
			MasterLogFile: "test_master_log_file",
			MasterLogPos:  2,
		},
	}
}

func TestUpdateBinlogWithChanges(t *testing.T) {
	oldLogFile := "test_master_log_file"
	maxLogPos := int64(1)

	ns := newMockNodeState()

	oldLogFile, maxLogPos = ns.UpdateBinlogStatus(oldLogFile, maxLogPos)

	require.Equal(t, "test_master_log_file", oldLogFile)
	require.Equal(t, int64(2), maxLogPos)
	require.Equal(t, true, ns.IsLoadingBinlog)
}

func TestUpdateBinlogWithoutChanges(t *testing.T) {
	oldLogFile := "test_master_log_file"
	maxLogPos := int64(2)

	ns := newMockNodeState()

	oldLogFile, maxLogPos = ns.UpdateBinlogStatus(oldLogFile, maxLogPos)

	require.Equal(t, "test_master_log_file", oldLogFile)
	require.Equal(t, int64(2), maxLogPos)
	require.Equal(t, false, ns.IsLoadingBinlog)
}

func TestUpdateBinlogAfterReloading(t *testing.T) {
	oldLogFile := "test_master_log_file"
	maxLogPos := int64(5)

	ns := newMockNodeState()

	oldLogFile, maxLogPos = ns.UpdateBinlogStatus(oldLogFile, maxLogPos)

	require.Equal(t, "test_master_log_file", oldLogFile)
	require.Equal(t, int64(5), maxLogPos)
	require.Equal(t, false, ns.IsLoadingBinlog)
}

func TestUpdateBinlogAfterMasterSwitch(t *testing.T) {
	oldLogFile := "old_log_file"
	maxLogPos := int64(5)

	ns := newMockNodeState()

	oldLogFile, maxLogPos = ns.UpdateBinlogStatus(oldLogFile, maxLogPos)

	require.Equal(t, "test_master_log_file", oldLogFile)
	require.Equal(t, int64(2), maxLogPos)
	require.Equal(t, false, ns.IsLoadingBinlog)
}
