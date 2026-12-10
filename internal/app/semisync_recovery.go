package app

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	nodestate "github.com/yandex/mysync/internal/app/node_state"
)

// Restore one missing ACK client without changing the source's ACK requirement
// or admitting new voters. SHOW BINARY LOGS can block until that client returns.
func (app *App) recoverSemiSyncReplica(clusterState map[string]*nodestate.NodeState, activeNodes []string, master string) (bool, error) {
	masterState := clusterState[master]
	if !masterState.IsSemiSyncMasterEnabled() {
		return false, nil
	}

	var candidates []string
	for _, host := range activeNodes {
		state := clusterState[host]
		if host == master || !state.PingOk || state.SlaveState == nil || state.SlaveState.MasterHost != master ||
			!state.NeedsSemiSyncSlaveRecovery() {
			continue
		}
		candidates = append(candidates, host)
	}
	if len(candidates) == 0 {
		return false, nil
	}

	// Read the published membership: leaveMaintenance calculates activeNodes
	// with an empty oldActiveNodes. An ACK client must already be a published voter.
	storedActiveNodes, err := app.GetActiveNodes()
	if err != nil {
		return false, err
	}
	if !slices.Contains(storedActiveNodes, master) ||
		masterState.SemiSyncState.WaitSlaveCount < app.switchHelper.GetRequiredWaitSlaveCount(storedActiveNodes) {
		// Restoring writes must not allow fewer ACKs than the failover quorum assumes.
		return false, nil
	}
	candidates = slices.DeleteFunc(candidates, func(host string) bool {
		return !slices.Contains(storedActiveNodes, host)
	})
	if len(candidates) == 0 {
		return false, nil
	}

	masterNode := app.cluster.Get(master)
	clients, err := masterNode.SemiSyncClients()
	if err != nil {
		return false, fmt.Errorf("semi-sync recovery: failed to get clients on %s: %w", master, err)
	}
	if masterState.SemiSyncState.WaitSlaveCount-clients != 1 {
		return false, nil
	}
	slices.SortStableFunc(candidates, func(left, right string) int {
		return cmp.Compare(clusterState[right].SlaveState.GetCurrentBinlogPosition(), clusterState[left].SlaveState.GetCurrentBinlogPosition())
	})
	var recoveryErr error
	for _, replica := range candidates {
		app.logger.Warn().Msgf("semi-sync recovery: reconnecting active replica %s to restore ACKs on %s", replica, master)
		if err := app.enableSemiSyncOnSlave(replica, clusterState[replica], masterState); err != nil {
			recoveryErr = errors.Join(recoveryErr, fmt.Errorf("semi-sync recovery: failed to reconnect %s: %w", replica, err))
			continue
		}
		if err := app.cluster.Get(replica).SetDefaultReplicationSettings(masterNode); err != nil {
			app.logger.Error().Err(err).Msgf("semi-sync recovery: failed to restore replication settings on %s", replica)
		}
		return true, nil
	}
	return false, recoveryErr
}
