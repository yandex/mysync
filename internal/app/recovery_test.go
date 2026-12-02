package app

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/yandex/mysync/internal/mysql"
	"github.com/yandex/mysync/internal/mysql/gtids"
)

func TestCheckRecoveryStatus(t *testing.T) {
	const uuid = "5fb8588f-36ae-11ee-a7a9-7e5c538bbe1a"
	for _, tc := range []struct {
		name            string
		master          string
		stuck           bool
		stuckFor        time.Duration
		status          mysql.ReplicaStatus
		wantResetup     bool
		wantClearedHost string
	}{
		{name: "no replica status", master: "master"},
		{name: "stuck current master", master: "local", stuck: true},
		{
			name: "stuck current master past timeout", master: "local", stuck: true,
			stuckFor: 2 * StuckWaitTime,
		},
		{name: "stuck old master before timeout", master: "master", stuck: true},
		{
			name: "stuck old master past timeout", master: "master", stuck: true,
			stuckFor: 2 * StuckWaitTime, wantResetup: true,
		},
		{
			name: "replica status disappears before error logging", master: "master",
			status: &mysql.SlaveStatusStruct{ExecutedGtidSet: uuid + ":1-2"}, wantResetup: true,
		},
		{
			name: "recovered replica", master: "master",
			status: &mysql.SlaveStatusStruct{ExecutedGtidSet: uuid + ":1"}, wantClearedHost: "local",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Arrange.
			cfg := minConfig()
			cfg.Hostname = "local"
			cfg.Resetupfile = filepath.Join(t.TempDir(), "mysync.resetup")
			dcs := &recoveryTestDCS{}
			app := newTestApp(t, cfg, dcs)
			node := &recoveryTestNode{}
			masterGTIDs := gtids.ParseGtidSet(uuid + ":1")
			if tc.stuckFor > 0 {
				app.t.Set(MasterStuckAt, "local", time.Now().Add(-tc.stuckFor))
			}

			// Act.
			app.checkRecoveryStatus(node, tc.status, tc.master, masterGTIDs, tc.stuck)

			// Assert.
			require.Equal(t, tc.wantClearedHost, dcs.clearedHost)
			if tc.wantResetup {
				require.FileExists(t, cfg.Resetupfile)
			} else {
				require.NoFileExists(t, cfg.Resetupfile)
			}
		})
	}
}

type recoveryTestDCS struct {
	IAppDCS
	clearedHost string
}

func (d *recoveryTestDCS) ClearRecovery(host string) error {
	d.clearedHost = host
	return nil
}

type recoveryTestNode struct{}

func (*recoveryTestNode) Host() string { return "local" }

func (*recoveryTestNode) GetReplicaStatus() (mysql.ReplicaStatus, error) { return nil, nil }

func (*recoveryTestNode) IsReadOnly() (bool, bool, error) { return true, true, nil }
