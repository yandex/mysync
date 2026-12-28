package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateDefaultFilePaths(t *testing.T) {
	cfg, err := DefaultConfig()
	require.NoError(t, err)
	require.NoError(t, cfg.Validate())
}

func TestValidateCrashfileConflictsWithLockfile(t *testing.T) {
	cfg := Config{Lockfile: "/run/mysync.lock", Crashfile: "/run/./mysync.lock"}
	require.ErrorContains(t, cfg.Validate(), "lockfile and crashfile")
}

func TestValidateCrashTempFileConflictsWithLog(t *testing.T) {
	cfg := Config{Crashfile: "mysync.crash", Log: "mysync.crash.tmp"}
	require.ErrorContains(t, cfg.Validate(), "log and crashfile.tmp")
}

func TestValidateInfoFileConflictsWithMaintenanceFile(t *testing.T) {
	cfg := Config{InfoFile: "mysync.info", Maintenancefile: "mysync.info"}
	require.ErrorContains(t, cfg.Validate(), "info_file and maintenancefile")
}

func TestValidateLockfileInSymlinkedDirectory(t *testing.T) {
	dir := t.TempDir()
	link := filepath.Join(t.TempDir(), "run")
	require.NoError(t, os.Symlink(dir, link))
	cfg := Config{Lockfile: filepath.Join(link, "mysync.lock"), Crashfile: filepath.Join(dir, "mysync.lock")}
	require.ErrorContains(t, cfg.Validate(), "lockfile and crashfile")
}
