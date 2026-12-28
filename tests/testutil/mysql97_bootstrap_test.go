package testutil_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMySQL97BootstrapLeavesSystemViewsWritable(t *testing.T) {
	startScriptPath := filepath.Join("..", "images", "mysql", "start_mysql_97.sh")
	startScript, err := os.ReadFile(startScriptPath)
	require.NoError(t, err)
	const setSuperReadOnly = `(?im)^\s*SET\s+(?:GLOBAL\s+|@@GLOBAL\.)super_read_only\s*=\s*`
	require.Regexp(t, setSuperReadOnly+`(0|OFF|FALSE)\s*;`, startScript,
		"bootstrap must disable super_read_only inherited from init.cnf")
	require.NotRegexp(t, setSuperReadOnly+`(1|ON|TRUE)\s*;`, startScript,
		"MySQL 9.7 creates system views after init_file, so bootstrap must remain writable")

	configPath := filepath.Join("..", "images", "mysql", "my.cnf.9.7")
	config, err := os.ReadFile(configPath)
	require.NoError(t, err)
	require.Regexp(t, `(?im)^\s*super[-_]read[-_]only\s*=\s*(ON|1|TRUE)\s*(?:#.*)?$`, config,
		"normal MySQL 9.7 startup must still begin in super-read-only mode")
}
