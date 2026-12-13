package app

import (
	"errors"
	"fmt"
	"slices"

	nodestate "github.com/yandex/mysync/internal/app/node_state"
)

// Restore missing ACK clients without changing the source's ACK requirement
// or admitting new voters. SHOW BINARY LOGS can block until those clients return.
func (app *App) recoverSemiSyncReplicas(clusterState map[string]*nodestate.NodeState, activeNodes []string, master string) (bool, error) {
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

	// activeNodes can include new replicas; only restore published voters.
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
	if clients >= masterState.SemiSyncState.WaitSlaveCount {
		return false, nil
	}
	app.logger.Info().Msgf("semi-sync recovery: restoring semi-sync on returning replicas: %v", candidates)
	recovered := false
	var recoveryErr error
	for _, replica := range candidates {
		app.logger.Warn().Msgf("semi-sync recovery: reconnecting active replica %s to restore ACKs on %s", replica, master)
		if err := app.enableSemiSyncOnSlave(replica, clusterState[replica], masterState); err != nil {
			recoveryErr = errors.Join(recoveryErr, fmt.Errorf("semi-sync recovery: failed to reconnect %s: %w", replica, err))
			continue
		}
		recovered = true
		if err := app.cluster.Get(replica).SetDefaultReplicationSettings(masterNode); err != nil {
			recoveryErr = errors.Join(recoveryErr, fmt.Errorf("semi-sync recovery: failed to restore replication settings on %s: %w", replica, err))
		}
	}
	if recovered {
		// START IO_THREAD can return before the replica registers as an ACK client.
		expectedClients := min(masterState.SemiSyncState.WaitSlaveCount, clients+len(candidates))
		if err := app.waitForSemiSyncClients(masterNode, expectedClients, app.config.SemiSyncClientsWaitTimeout); err != nil {
			recoveryErr = errors.Join(recoveryErr, fmt.Errorf("semi-sync recovery: %w", err))
		}
	}
	return recovered, recoveryErr
}
