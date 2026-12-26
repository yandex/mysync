package app

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCrashOutputRecordsPanic(t *testing.T) {
	// Only the child process triggers the panic so the parent can inspect the report.
	if path := os.Getenv("MYSYNC_TEST_CRASH_PATH"); path != "" {
		require.NoError(t, setupCrashOutput(path))
		go func() { panic("worker failed") }()
		select {}
	}

	path := filepath.Join(t.TempDir(), "mysync.crash")
	require.NoError(t, os.WriteFile(path+".tmp", nil, 0o600))

	// Re-run just this test in a child process with the report path in its environment.
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), "MYSYNC_TEST_CRASH_PATH="+path)
	require.Error(t, cmd.Run())

	report, err := os.ReadFile(path + ".tmp")
	require.NoError(t, err)
	require.Contains(t, string(report), "panic: worker failed")
	info, err := os.Stat(path + ".tmp")
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o644), info.Mode().Perm())
	require.NoFileExists(t, path)
}

func TestCrashOutputKeepsLatestReport(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mysync.crash")
	require.NoError(t, os.WriteFile(path, []byte("first"), 0o600))
	require.NoError(t, os.WriteFile(path+".tmp", []byte("second"), 0o600))

	t.Cleanup(func() { require.NoError(t, debug.SetCrashOutput(nil, debug.CrashOptions{})) })
	require.NoError(t, setupCrashOutput(path))
	tmp, err := os.ReadFile(path + ".tmp")
	require.NoError(t, err)
	require.Empty(t, tmp)

	require.NoError(t, setupCrashOutput(path)) // Restart without another crash.
	report, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "second", string(report))
}

func TestCrashOutputPreservesReportOnRenameError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mysync.crash")
	require.NoError(t, os.Mkdir(path, 0o700))
	require.NoError(t, os.WriteFile(path+".tmp", []byte("report"), 0o600))

	require.Error(t, setupCrashOutput(path))
	report, err := os.ReadFile(path + ".tmp")
	require.NoError(t, err)
	require.Equal(t, "report", string(report))
}
