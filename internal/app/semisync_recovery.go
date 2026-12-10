package app

import (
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
	var replica string
	for _, host := range candidates {
		if slices.Contains(storedActiveNodes, host) && (replica == "" ||
			clusterState[host].SlaveState.GetCurrentBinlogPosition() > clusterState[replica].SlaveState.GetCurrentBinlogPosition()) {
			replica = host
		}
	}
	if replica == "" {
		return false, nil
	}

	clients, err := app.cluster.Get(master).SemiSyncClients()
	if err != nil {
		return false, fmt.Errorf("semi-sync recovery: failed to get clients on %s: %w", master, err)
	}
	if masterState.SemiSyncState.WaitSlaveCount-clients != 1 {
		return false, nil
	}
	app.logger.Warn().Msgf("semi-sync recovery: reconnecting active replica %s to restore ACKs on %s", replica, master)
	if err := app.enableSemiSyncOnSlave(replica, clusterState[replica], masterState); err != nil {
		return false, fmt.Errorf("semi-sync recovery: failed to reconnect %s: %w", replica, err)
	}
	return true, nil
}
