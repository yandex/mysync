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
	err := cfg.Validate()
	require.ErrorContains(t, err, "lockfile")
	require.ErrorContains(t, err, "crashfile")
}

func TestValidateCrashTempFileConflictsWithLog(t *testing.T) {
	cfg := Config{Crashfile: "mysync.crash", Log: "mysync.crash.tmp"}
	err := cfg.Validate()
	require.ErrorContains(t, err, "log")
	require.ErrorContains(t, err, "crashfile.tmp")
}

func TestValidateInfoFileConflictsWithMaintenanceFile(t *testing.T) {
	cfg := Config{InfoFile: "mysync.info", Maintenancefile: "mysync.info"}
	err := cfg.Validate()
	require.ErrorContains(t, err, "info_file")
	require.ErrorContains(t, err, "maintenancefile")
}

func TestValidateLockfileInSymlinkedDirectory(t *testing.T) {
	dir := t.TempDir()
	link := filepath.Join(t.TempDir(), "run")
	require.NoError(t, os.Symlink(dir, link))
	cfg := Config{Lockfile: filepath.Join(link, "mysync.lock"), Crashfile: filepath.Join(dir, "mysync.lock")}
	err := cfg.Validate()
	require.ErrorContains(t, err, "lockfile")
	require.ErrorContains(t, err, "crashfile")
}
