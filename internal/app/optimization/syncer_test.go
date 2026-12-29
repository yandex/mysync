package optimization

import (
	"fmt"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	nodestate "github.com/yandex/mysync/internal/app/node_state"
	"github.com/yandex/mysync/internal/config"
	"github.com/yandex/mysync/internal/mysql"
)

func TestBasicOptimization(t *testing.T) {
	logger := zerolog.Nop()
	cfg := config.OptimizationConfig{
		LowReplicationMark:  5 * time.Second,
		HighReplicationMark: 120 * time.Second,
	}
	settings := mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 1, SyncBinlog: 1}

	t.Run("no hosts scheduled for optimization", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		cluster := NewMockCluster(ctrl)
		cluster.EXPECT().GetMaster().Return("master").AnyTimes()
		cluster.EXPECT().GetState("master").Return(nodestate.NodeState{
			IsMaster: true, ReplicationSettings: &settings,
		}).AnyTimes()
		dcs := NewMockDCS(ctrl)
		dcs.EXPECT().GetHosts().Return([]string{}, nil)

		require.NoError(t, NewSyncer(&logger, cfg, dcs).Sync(cluster))
	})

	t.Run("promotion stops optimization even with stale replica lag", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		master := NewMockNode(ctrl)
		master.EXPECT().SetReplicationSettings(settings)

		cluster := NewMockCluster(ctrl)
		cluster.EXPECT().GetMaster().Return("master").AnyTimes()
		cluster.EXPECT().GetNode("master").Return(master).AnyTimes()
		cluster.EXPECT().GetState("master").Return(nodestate.NodeState{
			IsMaster:            true,
			ReplicationSettings: &settings,
			SlaveState:          &nodestate.SlaveState{ReplicationLag: new(300.0)},
		}).AnyTimes()

		dcs := NewMockDCS(ctrl)
		dcs.EXPECT().GetHosts().Return([]string{"master"}, nil)
		dcs.EXPECT().GetState("master").Return(&DCSState{Status: StatusEnabled}, nil)
		dcs.EXPECT().DeleteHosts("master")

		require.NoError(t, NewSyncer(&logger, cfg, dcs).Sync(cluster))
	})
}

func TestHAClusterOptimization(t *testing.T) {
	t.Run("Sync on hosts with optimization and without lag disables optimization", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		logger := zerolog.Nop()

		config := config.OptimizationConfig{
			LowReplicationMark:  5 * time.Second,
			HighReplicationMark: 120 * time.Second,
		}

		master := NewMockNode(ctrl)
		master.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 1, SyncBinlog: 1}, nil).AnyTimes()

		replica1 := NewMockNode(ctrl)
		replica1.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 2, SyncBinlog: 1000}, nil).AnyTimes()
		replica1.EXPECT().
			SetReplicationSettings(mysql.ReplicationSettings{
				InnodbFlushLogAtTrxCommit: 1,
				SyncBinlog:                1,
			})

		cluster := NewMockCluster(ctrl)
		cluster.EXPECT().GetMaster().
			Return("master").AnyTimes()
		cluster.EXPECT().GetNode("master").
			Return(master).AnyTimes()
		cluster.EXPECT().GetState("master").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 1,
						SyncBinlog:                1,
					},
				}).AnyTimes()

		cluster.EXPECT().GetNode("replica1").
			Return(replica1).AnyTimes()
		cluster.EXPECT().GetState("replica1").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 2,
						SyncBinlog:                1000,
					},
					SlaveState: &nodestate.SlaveState{
						ReplicationLag: new(0.0),
					},
				}).AnyTimes()

		Dcs := NewMockDCS(ctrl)
		Dcs.EXPECT().GetHosts().
			Return([]string{"replica1"}, nil)
		Dcs.EXPECT().GetState("replica1").
			Return(&DCSState{Status: "enabled"}, nil)
		Dcs.EXPECT().DeleteHosts("replica1")

		opt := NewSyncer(&logger, config, Dcs)
		err := opt.Sync(cluster)
		require.NoError(t, err)
	})

	t.Run("Sync on hosts with optimization and lag does nothing", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		logger := zerolog.Nop()

		config := config.OptimizationConfig{
			LowReplicationMark:  5 * time.Second,
			HighReplicationMark: 120 * time.Second,
		}

		master := NewMockNode(ctrl)
		master.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 1, SyncBinlog: 1}, nil).AnyTimes()

		replica1 := NewMockNode(ctrl)
		replica1.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 1000, SyncBinlog: 2}, nil).AnyTimes()

		cluster := NewMockCluster(ctrl)
		cluster.EXPECT().GetMaster().
			Return("master").AnyTimes()
		cluster.EXPECT().GetNode("master").
			Return(master).AnyTimes()
		cluster.EXPECT().GetState("master").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 1,
						SyncBinlog:                1,
					},
				}).AnyTimes()
		cluster.EXPECT().GetNode("replica1").
			Return(replica1).AnyTimes()
		cluster.EXPECT().GetState("replica1").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 2,
						SyncBinlog:                1000,
					},
					SlaveState: &nodestate.SlaveState{
						ReplicationLag: new(1024.0),
					},
				}).AnyTimes()

		Dcs := NewMockDCS(ctrl)
		Dcs.EXPECT().GetHosts().
			Return([]string{"replica1"}, nil)
		Dcs.EXPECT().GetState("replica1").
			Return(&DCSState{Status: "enabled"}, nil)

		opt := NewSyncer(&logger, config, Dcs)
		err := opt.Sync(cluster)
		require.NoError(t, err)
	})
}

func TestStartNodesSetStatusEnabled(t *testing.T) {
	t.Run("startNodes sets StatusEnabled in DCS after OptimizeReplication", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		logger := zerolog.Nop()

		config := config.OptimizationConfig{
			LowReplicationMark:  5 * time.Second,
			HighReplicationMark: 120 * time.Second,
		}

		master := NewMockNode(ctrl)
		master.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 1, SyncBinlog: 1}, nil).AnyTimes()

		// replica has same settings as master (not optimized yet) and high lag → DisabledHosts
		replica1 := NewMockNode(ctrl)
		replica1.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 1, SyncBinlog: 1}, nil).AnyTimes()
		replica1.EXPECT().OptimizeReplication()

		cluster := NewMockCluster(ctrl)
		cluster.EXPECT().GetMaster().
			Return("master").AnyTimes()
		cluster.EXPECT().GetNode("master").
			Return(master).AnyTimes()
		cluster.EXPECT().GetState("master").
			Return(nodestate.NodeState{
				ReplicationSettings: &mysql.ReplicationSettings{
					InnodbFlushLogAtTrxCommit: 1,
					SyncBinlog:                1,
				},
			}).AnyTimes()

		cluster.EXPECT().GetNode("replica1").
			Return(replica1).AnyTimes()
		cluster.EXPECT().GetState("replica1").
			Return(nodestate.NodeState{
				ReplicationSettings: &mysql.ReplicationSettings{
					InnodbFlushLogAtTrxCommit: 1,
					SyncBinlog:                1,
				},
				SlaveState: &nodestate.SlaveState{
					ReplicationLag: new(1024.0), // high lag → not near-converged → DisabledHosts
				},
			}).AnyTimes()

		Dcs := NewMockDCS(ctrl)
		Dcs.EXPECT().GetHosts().
			Return([]string{"replica1"}, nil)
		// Status="" (StatusNew) → DisabledHosts branch in getClusterHostsState
		Dcs.EXPECT().GetState("replica1").
			Return(&DCSState{Status: StatusNew}, nil)
		// startNodes must set StatusEnabled after OptimizeReplication
		Dcs.EXPECT().SetState("replica1", &DCSState{Status: StatusEnabled})

		opt := NewSyncer(&logger, config, Dcs)
		err := opt.Sync(cluster)
		require.NoError(t, err)
	})
}

func TestOneHostOptimizationPolicy(t *testing.T) {
	t.Run("Optimization can be enabled on just one host", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		logger := zerolog.Nop()

		config := config.OptimizationConfig{
			LowReplicationMark:  5 * time.Second,
			HighReplicationMark: 120 * time.Second,
		}

		master := NewMockNode(ctrl)
		master.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 1, SyncBinlog: 1}, nil).AnyTimes()

		replica1 := NewMockNode(ctrl)
		replica1.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 1000, SyncBinlog: 2}, nil).AnyTimes()
		replica1.EXPECT().
			SetReplicationSettings(mysql.ReplicationSettings{
				InnodbFlushLogAtTrxCommit: 1,
				SyncBinlog:                1,
			})

		replica2 := NewMockNode(ctrl)
		replica2.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 1000, SyncBinlog: 2}, nil).AnyTimes()

		cluster := NewMockCluster(ctrl)
		cluster.EXPECT().GetMaster().
			Return("master").AnyTimes()
		cluster.EXPECT().GetNode("master").
			Return(master).AnyTimes()
		cluster.EXPECT().GetState("master").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 1,
						SyncBinlog:                1,
					},
				}).AnyTimes()

		cluster.EXPECT().GetNode("replica1").
			Return(replica1).AnyTimes()
		cluster.EXPECT().GetState("replica1").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 2,
						SyncBinlog:                1000,
					},
					SlaveState: &nodestate.SlaveState{
						ReplicationLag: new(1024.0),
					},
				}).AnyTimes()

		cluster.EXPECT().GetNode("replica2").
			Return(replica1).AnyTimes()
		cluster.EXPECT().GetState("replica2").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 2,
						SyncBinlog:                1000,
					},
					SlaveState: &nodestate.SlaveState{
						ReplicationLag: new(1024.0),
					},
				}).AnyTimes()

		Dcs := NewMockDCS(ctrl)
		Dcs.EXPECT().GetHosts().
			Return([]string{"replica1", "replica2"}, nil)
		Dcs.EXPECT().GetState("replica1").
			Return(&DCSState{Status: "enabled"}, nil)
		Dcs.EXPECT().GetState("replica2").
			Return(&DCSState{Status: "enabled"}, nil)

		opt := NewSyncer(&logger, config, Dcs)
		err := opt.Sync(cluster)
		require.NoError(t, err)
	})
}

func TestTurnBackOnOptimization(t *testing.T) {
	t.Run("Optimization will be enabled if the host options were changed manually", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		logger := zerolog.Nop()

		config := config.OptimizationConfig{
			LowReplicationMark:  5 * time.Second,
			HighReplicationMark: 120 * time.Second,
		}

		master := NewMockNode(ctrl)
		master.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 1, SyncBinlog: 1}, nil).AnyTimes()

		replica1 := NewMockNode(ctrl)
		replica1.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 1, SyncBinlog: 1}, nil).AnyTimes()
		replica1.EXPECT().
			OptimizeReplication()

		cluster := NewMockCluster(ctrl)
		cluster.EXPECT().GetMaster().
			Return("master").AnyTimes()
		cluster.EXPECT().GetNode("master").
			Return(master).AnyTimes()
		cluster.EXPECT().GetState("master").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 1,
						SyncBinlog:                1,
					},
				}).AnyTimes()

		cluster.EXPECT().GetNode("replica1").
			Return(replica1).AnyTimes()
		cluster.EXPECT().GetState("replica1").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 1,
						SyncBinlog:                1,
					},
					SlaveState: &nodestate.SlaveState{
						ReplicationLag: new(1024.0),
					},
				}).AnyTimes()

		Dcs := NewMockDCS(ctrl)
		Dcs.EXPECT().GetHosts().
			Return([]string{"replica1"}, nil)
		Dcs.EXPECT().GetState("replica1").
			Return(&DCSState{Status: "enabled"}, nil)

		opt := NewSyncer(&logger, config, Dcs)
		err := opt.Sync(cluster)
		require.NoError(t, err)
	})
}

func TestNetworkErrors(t *testing.T) {
	t.Run("Sync network error on the DCS side keeps cluster unchanged", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		logger := zerolog.Nop()

		config := config.OptimizationConfig{
			LowReplicationMark:  5 * time.Second,
			HighReplicationMark: 120 * time.Second,
		}

		master := NewMockNode(ctrl)
		master.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 1, SyncBinlog: 1}, nil).AnyTimes()

		replica1 := NewMockNode(ctrl)
		replica1.EXPECT().GetReplicationSettings().
			Return(mysql.ReplicationSettings{InnodbFlushLogAtTrxCommit: 2, SyncBinlog: 1000}, nil).AnyTimes()

		cluster := NewMockCluster(ctrl)
		cluster.EXPECT().GetMaster().
			Return("master").AnyTimes()
		cluster.EXPECT().GetNode("master").
			Return(master).AnyTimes()
		cluster.EXPECT().GetState("master").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 1,
						SyncBinlog:                1,
					},
				}).AnyTimes()

		cluster.EXPECT().GetNode("replica1").
			Return(replica1).AnyTimes()
		cluster.EXPECT().GetState("replica1").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 2,
						SyncBinlog:                1000,
					},
					SlaveState: &nodestate.SlaveState{
						ReplicationLag: new(0.0),
					},
				}).AnyTimes()

		Dcs := NewMockDCS(ctrl)
		Dcs.EXPECT().GetHosts().
			Return([]string{}, fmt.Errorf("network-error"))

		opt := NewSyncer(&logger, config, Dcs)
		err := opt.Sync(cluster)
		require.EqualError(t, err, "network-error")
	})

	t.Run("Sync network error on the MySQL replicas side keeps cluster unchanged", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		logger := zerolog.Nop()

		config := config.OptimizationConfig{
			LowReplicationMark:  5 * time.Second,
			HighReplicationMark: 120 * time.Second,
		}

		master := NewMockNode(ctrl)

		replica1 := NewMockNode(ctrl)
		replica1.EXPECT().
			SetReplicationSettings(mysql.ReplicationSettings{
				InnodbFlushLogAtTrxCommit: 1,
				SyncBinlog:                1,
			}).Return(fmt.Errorf("network-error"))

		cluster := NewMockCluster(ctrl)
		cluster.EXPECT().GetMaster().
			Return("master").AnyTimes()
		cluster.EXPECT().GetNode("master").
			Return(master).AnyTimes()
		cluster.EXPECT().GetState("master").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 1,
						SyncBinlog:                1,
					},
				}).AnyTimes()

		cluster.EXPECT().GetNode("replica1").
			Return(replica1).AnyTimes()
		cluster.EXPECT().GetState("replica1").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 2,
						SyncBinlog:                1000,
					},
					SlaveState: &nodestate.SlaveState{
						ReplicationLag: new(0.0),
					},
				}).AnyTimes()

		Dcs := NewMockDCS(ctrl)
		Dcs.EXPECT().GetHosts().
			Return([]string{"replica1"}, nil)
		Dcs.EXPECT().GetState("replica1").
			Return(&DCSState{Status: "enabled"}, nil)

		opt := NewSyncer(&logger, config, Dcs)
		err := opt.Sync(cluster)
		require.EqualError(t, err, "network-error")
	})
}

func TestDeadReplica(t *testing.T) {
	t.Run("Sync an optimizing dead replica", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		logger := zerolog.Nop()

		config := config.OptimizationConfig{
			LowReplicationMark:  5 * time.Second,
			HighReplicationMark: 120 * time.Second,
		}

		master := NewMockNode(ctrl)

		replica1 := NewMockNode(ctrl)
		replica1.EXPECT().
			SetReplicationSettings(mysql.ReplicationSettings{
				InnodbFlushLogAtTrxCommit: 1,
				SyncBinlog:                1,
			})

		cluster := NewMockCluster(ctrl)
		cluster.EXPECT().GetMaster().
			Return("master").AnyTimes()
		cluster.EXPECT().GetNode("master").
			Return(master).AnyTimes()
		cluster.EXPECT().GetState("master").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 1,
						SyncBinlog:                1,
					},
				}).AnyTimes()

		cluster.EXPECT().GetNode("replica1").
			Return(replica1).AnyTimes()
		cluster.EXPECT().GetState("replica1").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 2,
						SyncBinlog:                1000,
					},
					SlaveState: nil,
				}).AnyTimes()

		Dcs := NewMockDCS(ctrl)
		Dcs.EXPECT().GetHosts().
			Return([]string{"replica1"}, nil)
		Dcs.EXPECT().GetState("replica1").
			Return(&DCSState{Status: "enabled"}, nil)
		Dcs.EXPECT().DeleteHosts("replica1")

		opt := NewSyncer(&logger, config, Dcs)
		err := opt.Sync(cluster)
		require.NoError(t, err)
	})

	t.Run("Sync already deleted replica", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		logger := zerolog.Nop()

		config := config.OptimizationConfig{
			LowReplicationMark:  5 * time.Second,
			HighReplicationMark: 120 * time.Second,
		}

		master := NewMockNode(ctrl)

		cluster := NewMockCluster(ctrl)
		cluster.EXPECT().GetMaster().
			Return("master").AnyTimes()
		cluster.EXPECT().GetNode("master").
			Return(master).AnyTimes()
		cluster.EXPECT().GetState("master").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 1,
						SyncBinlog:                1,
					},
				}).AnyTimes()

		cluster.EXPECT().GetNode("replica1").
			Return(nil).AnyTimes()
		cluster.EXPECT().GetState("replica1").
			Return(
				nodestate.NodeState{
					ReplicationSettings: &mysql.ReplicationSettings{
						InnodbFlushLogAtTrxCommit: 2,
						SyncBinlog:                1000,
					},
					IsMaster: true, // Replica will be diagnosed as malfunctioned
				}).AnyTimes()

		Dcs := NewMockDCS(ctrl)
		Dcs.EXPECT().GetHosts().
			Return([]string{"replica1"}, nil)
		Dcs.EXPECT().GetState("replica1").
			Return(&DCSState{Status: "enabled"}, nil)
		Dcs.EXPECT().DeleteHosts("replica1")

		opt := NewSyncer(&logger, config, Dcs)
		err := opt.Sync(cluster)
		require.NoError(t, err)
	})
}
