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

func TestReopenAfterTemporaryFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		check := require.New(t)
		path := filepath.Join(t.TempDir(), "mysync.log")
		w := &ReopenableWriter{}
		check.NoError(w.reopen(path + ".1"))
		defer func() { check.NoError(w.fh.Load().Close()) }()

		checkWrite := func(file, message string) {
			t.Helper()
			_, err := w.Write([]byte(message))
			check.NoError(err)
			data, err := os.ReadFile(file)
			check.NoError(err)
			check.Equal(message, string(data))
		}

		// Block reopening by putting a directory at the log path.
		check.NoError(os.Mkdir(path, 0o755))
		go w.reopenWithRetry(path, nil, nil)
		synctest.Wait()
		checkWrite(path+".1", "during retry")

		check.NoError(os.Remove(path))
		time.Sleep(time.Second)
		synctest.Wait()
		checkWrite(path, "after retry")
	})
}

func TestSignalInterruptsReopenDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "mysync.log")
		require.NoError(t, os.Mkdir(path, 0o755))
		w := &ReopenableWriter{}
		sigs := make(chan os.Signal, 1)
		go w.reopenWithRetry(path, nil, sigs)
		synctest.Wait()

		require.NoError(t, os.Remove(path))
		sigs <- syscall.SIGUSR2
		synctest.Wait()
		require.FileExists(t, path)
		require.NoError(t, w.fh.Load().Close())
	})
}
