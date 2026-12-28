package log

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func requireLogWrite(t *testing.T, w *ReopenableWriter, path, message string) {
	t.Helper()
	_, err := w.Write([]byte(message))
	require.NoError(t, err)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, message, string(data))
}

func TestReopenAfterTemporaryFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "mysync.log")
		w := &ReopenableWriter{}
		require.NoError(t, w.reopen(path+".1"))
		defer func() { require.NoError(t, w.Close()) }()

		// Block reopening by putting a directory at the log path.
		require.NoError(t, os.Mkdir(path, 0o755))
		go w.reopenWithRetry(path, nil, nil)
		synctest.Wait()
		requireLogWrite(t, w, path+".1", "during retry")

		require.NoError(t, os.Remove(path))
		time.Sleep(time.Second)
		synctest.Wait()
		requireLogWrite(t, w, path, "after retry")
	})
}

func TestSignalInterruptsReopenDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "mysync.log")
		w := &ReopenableWriter{}
		require.NoError(t, w.reopen(path+".1"))
		defer func() { require.NoError(t, w.Close()) }()

		require.NoError(t, os.Mkdir(path, 0o755))
		sigs := make(chan os.Signal, 1)
		go w.reopenWithRetry(path, nil, sigs)
		synctest.Wait()

		require.NoError(t, os.Remove(path))
		sigs <- syscall.SIGUSR2
		synctest.Wait()
		requireLogWrite(t, w, path, "after SIGUSR2")
	})
}
