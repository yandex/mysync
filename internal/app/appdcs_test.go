package app

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	nodestate "github.com/yandex/mysync/internal/app/node_state"
	"github.com/yandex/mysync/internal/config"
	"github.com/yandex/mysync/internal/dcs"
	"github.com/yandex/mysync/internal/log"
	"github.com/yandex/mysync/internal/mysql"
)

// newTestApp builds a minimal *App suitable for unit tests.
// appDCS is injected so tests can pass a MockIAppDCS.
func newTestApp(t *testing.T, cfg *config.Config, appDCS IAppDCS) *App {
	t.Helper()
	logger, _, _, err := log.Open("/dev/null", "fatal", 100, 0)
	require.NoError(t, err)
	return &App{
		config:       cfg,
		logger:       logger,
		t:            NewTimings(),
		appDCS:       appDCS,
		switchHelper: mysql.NewSwitchHelper(cfg),
	}
}

// minConfig returns a config with sensible defaults for tests.
func minConfig() *config.Config {
	return &config.Config{
		Failover:         true,
		FailoverCooldown: 30 * time.Second,
		FailoverDelay:    0,
		SemiSync:         false,
	}
}

// aliveReplica returns a NodeState for a healthy HA replica.
// SlaveState must be non-nil for countAliveHASlavesWithinNodes to count it.
func aliveReplica() *nodestate.NodeState {
	return &nodestate.NodeState{
		PingOk:     true,
		IsMaster:   false,
		IsCascade:  false,
		SlaveState: &nodestate.SlaveState{},
	}
}

// clusterState builds a map[host]NodeState with the given master and HA replicas.
//
//nolint:unparam
func clusterState(master string, replicas ...string) map[string]*nodestate.NodeState {
	m := make(map[string]*nodestate.NodeState)
	m[master] = &nodestate.NodeState{PingOk: true, IsMaster: true}
	for _, r := range replicas {
		m[r] = aliveReplica()
	}
	return m
}

// ─── approveFailover ────────────────────────────────────────────────────────

func TestApproveFailover_DisabledInConfig(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cfg := minConfig()
	cfg.Failover = false
	app := newTestApp(t, cfg, NewMockIAppDCS(ctrl))

	cs := clusterState("master", "replica1")
	err := app.approveFailover(cs, cs, []string{"replica1"}, "master", time.Now())
	require.ErrorContains(t, err, "auto_failover is disabled")
}

func TestApproveFailover_NoQuorum(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cfg := minConfig()
	cfg.SemiSync = true
	cfg.RplSemiSyncMasterWaitForSlaveCount = 1

	mockDCS := NewMockIAppDCS(ctrl)
	// GetLastSwitchover is called after quorum check — but quorum fails first, so no call expected
	app := newTestApp(t, cfg, mockDCS)

	cs := clusterState("master") // no replicas → no quorum
	err := app.approveFailover(cs, cs, []string{}, "master", time.Now())
	require.ErrorContains(t, err, "no quorum")
}

func TestApproveFailover_CooldownNotElapsed(t *testing.T) {
	for _, tc := range []struct {
		name             string
		heartbeatReplica string
		fraction         string
		prepareE         func(*nodestate.NodeState, *failoverRetrySQLNode)
		prepareDCS       func(*failoverRetryDCS)
		wantError        string
	}{
		{
			name: "all replicas recovered", heartbeatReplica: "B", fraction: ".501",
		},
		{
			name: "new HA replica in DCS has unknown recovery status",
			prepareDCS: func(dc *failoverRetryDCS) {
				dc.haHosts = append(dc.haHosts, "F")
			},
			wantError: "HA host F is unavailable or has incomplete state",
		},
		{
			name: "failed to read HA hosts from DCS",
			prepareDCS: func(dc *failoverRetryDCS) {
				dc.haHostsErr = errors.New("DCS unavailable")
			},
			wantError: "failed to read HA hosts: DCS unavailable",
		},
		{
			name: "previous master has not recovered", heartbeatReplica: "B", fraction: ".500",
			wantError: "heartbeat on B is not newer",
		},
		{
			name: "last replica has not recovered", heartbeatReplica: "E", fraction: ".499",
			wantError: "heartbeat on E is not newer",
		},
		{
			name: "last replica is writable",
			prepareE: func(state *nodestate.NodeState, _ *failoverRetrySQLNode) {
				state.IsReadOnly = false
			},
			wantError: "HA host E is not a read-only replica of A",
		},
		{
			name: "last replica follows another master",
			prepareE: func(state *nodestate.NodeState, _ *failoverRetrySQLNode) {
				state.SlaveState.MasterHost = "other-master"
			},
			wantError: "HA host E is not a read-only replica of A",
		},
		{
			name: "last replica has incomplete state",
			prepareE: func(state *nodestate.NodeState, _ *failoverRetrySQLNode) {
				state.Error = "failed to read replication settings"
			},
			wantError: "HA host E is unavailable or has incomplete state",
		},
		{
			name: "last replica heartbeat cannot be read",
			prepareE: func(_ *nodestate.NodeState, node *failoverRetrySQLNode) {
				node.available = false
			},
			wantError: "failed to read heartbeat on E",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app, nodes := newFailoverRetryApp(t, "", nil)
			app.config.FailoverCooldown = time.Hour
			app.config.ReplMonSchemeName, app.config.ReplMonTableName = "monitoring", "heartbeat"
			finished := time.Now().Add(-10 * time.Second).Truncate(time.Second).Add(500 * time.Millisecond)
			app.appDCS.(*MockIAppDCS).EXPECT().GetLastSwitchover(gomock.Any()).DoAndReturn(func(sw *Switchover) error {
				*sw = Switchover{Cause: CauseAuto, Result: &SwitchoverResult{Ok: true, FinishedAt: finished}}
				return nil
			})
			states := clusterState("A", "B", "C", "D", "E")
			states["A"].PingOk = false
			for _, host := range []string{"B", "C", "D", "E"} {
				nodes[host].available = true
				nodes[host].heartbeat = fmt.Sprintf("%d.501", finished.Unix())
				states[host].IsReadOnly = true
				states[host].SlaveState.MasterHost = "A"
			}
			if tc.heartbeatReplica != "" {
				nodes[tc.heartbeatReplica].heartbeat = fmt.Sprintf("%d%s", finished.Unix(), tc.fraction)
			}
			if tc.prepareE != nil {
				tc.prepareE(states["E"], nodes["E"])
			}
			if tc.prepareDCS != nil {
				// Change DCS after the local HA inventory has been cached.
				tc.prepareDCS(app.dcs.(*failoverRetryDCS))
			}
			// B is the previous master, still outside active_nodes. Cascade health is irrelevant.
			states["cascade"] = &nodestate.NodeState{IsCascade: true}
			err := app.approveFailover(states, states, []string{"A", "C", "D", "E"}, "A", time.Now())
			if tc.wantError == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "not enough time from last failover")
				require.ErrorContains(t, err, tc.wantError)
			}
		})
	}
}

func TestApproveFailover_CooldownElapsed(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cfg := minConfig()
	cfg.FailoverCooldown = 10 * time.Second

	mockDCS := NewMockIAppDCS(ctrl)
	// Last auto-failover finished 60 seconds ago — cooldown elapsed
	lastSwitch := Switchover{
		Cause: CauseAuto,
		Result: &SwitchoverResult{
			Ok:         true,
			FinishedAt: time.Now().Add(-60 * time.Second),
		},
	}
	mockDCS.EXPECT().GetLastSwitchover(gomock.Any()).DoAndReturn(func(s *Switchover) error {
		*s = lastSwitch
		return nil
	})

	app := newTestApp(t, cfg, mockDCS)

	cs := clusterState("master", "replica1")
	err := app.approveFailover(cs, cs, []string{"replica1"}, "master", time.Now())
	require.NoError(t, err)
}

func TestApproveFailover_ManualSwitchoverDoesNotTriggerCooldown(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cfg := minConfig()
	cfg.FailoverCooldown = 60 * time.Second

	mockDCS := NewMockIAppDCS(ctrl)
	// Last switchover was manual (CauseManual) — cooldown only applies to CauseAuto
	lastSwitch := Switchover{
		Cause: CauseManual,
		Result: &SwitchoverResult{
			Ok:         true,
			FinishedAt: time.Now().Add(-5 * time.Second),
		},
	}
	mockDCS.EXPECT().GetLastSwitchover(gomock.Any()).DoAndReturn(func(s *Switchover) error {
		*s = lastSwitch
		return nil
	})

	app := newTestApp(t, cfg, mockDCS)

	cs := clusterState("master", "replica1")
	err := app.approveFailover(cs, cs, []string{"replica1"}, "master", time.Now())
	require.NoError(t, err)
}

func TestApproveFailover_NoLastSwitchover(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cfg := minConfig()

	mockDCS := NewMockIAppDCS(ctrl)
	// No previous switchover — zero-value Switchover has nil Result
	mockDCS.EXPECT().GetLastSwitchover(gomock.Any()).Return(dcs.ErrNotFound)

	app := newTestApp(t, cfg, mockDCS)

	cs := clusterState("master", "replica1")
	err := app.approveFailover(cs, cs, []string{"replica1"}, "master", time.Now())
	require.NoError(t, err)
}

func TestApproveFailover_AfterCrashRecovery_SkipsDelayCheck(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cfg := minConfig()
	cfg.FailoverDelay = 60 * time.Second // would normally block
	cfg.ResetupCrashedHosts = true

	mockDCS := NewMockIAppDCS(ctrl)
	mockDCS.EXPECT().GetLastSwitchover(gomock.Any()).Return(dcs.ErrNotFound)

	app := newTestApp(t, cfg, mockDCS)
	// NodeFailedAt is zero → failingTime is huge, but crash recovery skips the check
	cs := clusterState("master", "replica1")
	dcsState := map[string]*nodestate.NodeState{
		"master": {
			PingOk:   true,
			IsMaster: true,
			DaemonState: &nodestate.DaemonState{
				CrashRecovery: true,
			},
		},
		"replica1": {PingOk: true},
	}

	err := app.approveFailover(cs, dcsState, []string{"replica1"}, "master", time.Now())
	require.NoError(t, err)
}

// ─── getMasterHost ───────────────────────────────────────────────────────────

func TestGetMasterHost_OneMaster(t *testing.T) {
	app := newTestApp(t, minConfig(), nil)
	cs := map[string]*nodestate.NodeState{
		"master":   {PingOk: true, IsMaster: true},
		"replica1": aliveReplica(),
		"replica2": aliveReplica(),
	}
	host, err := app.getMasterHost(cs)
	require.NoError(t, err)
	require.Equal(t, "master", host)
}

func TestGetMasterHost_NoMaster(t *testing.T) {
	app := newTestApp(t, minConfig(), nil)
	cs := map[string]*nodestate.NodeState{
		"node1": {PingOk: true, IsMaster: false},
		"node2": {PingOk: true, IsMaster: false},
	}
	host, err := app.getMasterHost(cs)
	require.NoError(t, err)
	require.Empty(t, host)
}

func TestGetMasterHost_ManyMasters(t *testing.T) {
	app := newTestApp(t, minConfig(), nil)
	cs := map[string]*nodestate.NodeState{
		"node1": {PingOk: true, IsMaster: true},
		"node2": {PingOk: true, IsMaster: true},
	}
	_, err := app.getMasterHost(cs)
	require.ErrorIs(t, err, ErrManyMasters)
}

func TestGetMasterHost_DeadMasterNotCounted(t *testing.T) {
	// A node with PingOk=false and IsMaster=true should NOT be returned as master
	app := newTestApp(t, minConfig(), nil)
	cs := map[string]*nodestate.NodeState{
		"dead-master": {PingOk: false, IsMaster: true},
		"replica1":    {PingOk: true, IsMaster: false},
	}
	host, err := app.getMasterHost(cs)
	require.NoError(t, err)
	require.Empty(t, host)
}

// ─── getCurrentMaster ────────────────────────────────────────────────────────

func TestGetCurrentMaster_FromDCS(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockDCS := NewMockIAppDCS(ctrl)
	mockDCS.EXPECT().GetMasterHostFromDcs().Return("master", nil)

	app := newTestApp(t, minConfig(), mockDCS)
	cs := clusterState("master", "replica1")
	host, err := app.getCurrentMaster(cs)
	require.NoError(t, err)
	require.Equal(t, "master", host)
}

func TestGetCurrentMaster_FallbackToClusterState(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockDCS := NewMockIAppDCS(ctrl)
	// DCS returns empty — fall back to scanning cluster state
	mockDCS.EXPECT().GetMasterHostFromDcs().Return("", nil)
	mockDCS.EXPECT().SetMasterHost("master").Return("master", nil)

	app := newTestApp(t, minConfig(), mockDCS)
	cs := clusterState("master", "replica1")
	host, err := app.getCurrentMaster(cs)
	require.NoError(t, err)
	require.Equal(t, "master", host)
}

func TestGetCurrentMaster_NoMasterAnywhere(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockDCS := NewMockIAppDCS(ctrl)
	mockDCS.EXPECT().GetMasterHostFromDcs().Return("", nil)

	app := newTestApp(t, minConfig(), mockDCS)
	cs := map[string]*nodestate.NodeState{
		"node1": {PingOk: true, IsMaster: false},
	}
	_, err := app.getCurrentMaster(cs)
	require.ErrorIs(t, err, ErrNoMaster)
}
func TestGetCurrentMaster_StaleDCSMasterIsRepaired(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockDCS := NewMockIAppDCS(ctrl)
	mockDCS.EXPECT().GetMasterHostFromDcs().Return("old-master", nil)
	mockDCS.EXPECT().SetMasterHost("new-master").Return("new-master", nil)

	app := newTestApp(t, minConfig(), mockDCS)
	cs := map[string]*nodestate.NodeState{
		"old-master": {
			PingOk:   true,
			IsMaster: false,
			SlaveState: &nodestate.SlaveState{
				MasterHost:      "new-master",
				ExecutedGtidSet: "uuid:1-10",
			},
		},
		"new-master": {
			PingOk:      true,
			IsMaster:    true,
			MasterState: &nodestate.MasterState{ExecutedGtidSet: "uuid:1-11"},
		},
	}

	host, err := app.getCurrentMaster(cs)
	require.NoError(t, err)
	require.Equal(t, "new-master", host)
}

func TestGetCurrentMaster_UnreachableDCSMasterIsRetained(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockDCS := NewMockIAppDCS(ctrl)
	mockDCS.EXPECT().GetMasterHostFromDcs().Return("master", nil)

	app := newTestApp(t, minConfig(), mockDCS)

	cs := map[string]*nodestate.NodeState{
		"master": {
			PingOk:   false,
			IsMaster: false,
		},
		"replica1": {
			PingOk:   true,
			IsMaster: false,
		},
	}

	host, err := app.getCurrentMaster(cs)
	require.NoError(t, err)
	require.Equal(t, "master", host)
}

func TestGetCurrentMaster_UnknownDCSMasterRoleIsRetained(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockDCS := NewMockIAppDCS(ctrl)
	mockDCS.EXPECT().GetMasterHostFromDcs().Return("master", nil)
	mockDCS.EXPECT().SetMasterHost(gomock.Any()).Times(0)

	app := newTestApp(t, minConfig(), mockDCS)
	cs := map[string]*nodestate.NodeState{
		"master": {
			PingOk: true,
			Error:  "Error 1317: Query execution was interrupted",
		},
		"old-master": {
			PingOk:     true,
			IsMaster:   true,
			IsReadOnly: true,
			IsOffline:  true,
		},
	}

	host, err := app.getCurrentMaster(cs)
	require.NoError(t, err)
	require.Equal(t, "master", host)
}

func TestGetCurrentMaster_StaleDCSMasterWithOnlyReplicasReturnsNoMaster(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockDCS := NewMockIAppDCS(ctrl)
	mockDCS.EXPECT().GetMasterHostFromDcs().Return("old-master", nil)

	app := newTestApp(t, minConfig(), mockDCS)
	cs := map[string]*nodestate.NodeState{
		"old-master": aliveReplica(),
		"new-master": aliveReplica(),
	}

	_, err := app.getCurrentMaster(cs)
	require.ErrorIs(t, err, ErrNoMaster)
}

func TestGetCurrentMaster_StaleDCSMasterWithManyMastersReturnsError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockDCS := NewMockIAppDCS(ctrl)
	mockDCS.EXPECT().GetMasterHostFromDcs().Return("old-master", nil)

	app := newTestApp(t, minConfig(), mockDCS)
	cs := map[string]*nodestate.NodeState{
		"old-master": aliveReplica(),
		"master-1":   {PingOk: true, IsMaster: true},
		"master-2":   {PingOk: true, IsMaster: true},
	}

	_, err := app.getCurrentMaster(cs)
	require.ErrorIs(t, err, ErrManyMasters)
}

func TestEnableSemiSyncOnSlave_RejectsIncompleteStateBeforeTouchingMySQL(t *testing.T) {
	app := newTestApp(t, minConfig(), nil)
	validReplicaState := &nodestate.NodeState{SlaveState: &nodestate.SlaveState{}}
	validMasterState := &nodestate.NodeState{MasterState: &nodestate.MasterState{}}

	err := app.enableSemiSyncOnSlave("replica", validReplicaState, nil)
	require.ErrorContains(t, err, "master state is unavailable")

	err = app.enableSemiSyncOnSlave("replica", validReplicaState, &nodestate.NodeState{})
	require.ErrorContains(t, err, "master state is unavailable")

	err = app.enableSemiSyncOnSlave("replica", nil, validMasterState)
	require.ErrorContains(t, err, "replica state is unavailable")

	err = app.enableSemiSyncOnSlave("replica", &nodestate.NodeState{}, validMasterState)
	require.ErrorContains(t, err, "replica state is unavailable")
}

func TestIssueFailoverStartsTiming(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockDCS := NewMockIAppDCS(ctrl)
	mockDCS.EXPECT().CreateCurrentSwitchover(gomock.Any()).Return(nil)

	timingDCS := &timingDCSStub{}
	app := newTestApp(t, minConfig(), mockDCS)
	app.dcs = timingDCS

	require.NoError(t, app.IssueFailover("master"))
	require.True(t, timingDCS.started)
}

type timingDCSStub struct {
	dcs.DCS
	started bool
}

func (d *timingDCSStub) Set(string, any) error {
	d.started = true
	return nil
}
