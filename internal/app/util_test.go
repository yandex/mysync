package app

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/google/uuid"
	"github.com/yandex/mysync/internal/log"
	"github.com/yandex/mysync/internal/mysql"
	"github.com/yandex/mysync/internal/mysql/gtids"
)

func mustGTIDSet(s string) gomysql.GTIDSet {
	gtid, err := gomysql.ParseGTIDSet(gomysql.MySQLFlavor, s)
	if err != nil {
		panic(err)
	}
	return gtid
}

func TestFindMostRecentNodeAndDetectSplitbrain(t *testing.T) {
	// Priority does NOT affect findMostRecentNodeAndDetectSplitbrain
	var positions []nodePosition
	var host string
	var splitbrain bool

	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-101," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 5},
	}
	host, _, splitbrain = findMostRecentNodeAndDetectSplitbrain(positions)
	require.Equal(t, "A", host)
	require.False(t, splitbrain)

	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-102," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-103," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-104"), 0, -5},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-101," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-102," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-103"), 0, 0},
	}
	host, _, splitbrain = findMostRecentNodeAndDetectSplitbrain(positions)
	require.Equal(t, "B", host)
	require.False(t, splitbrain)

	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 0, 10},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 42, 0},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 5.5, 0},
		{"D", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 135, 0},
	}
	host, _, splitbrain = findMostRecentNodeAndDetectSplitbrain(positions)
	require.Equal(t, "C", host)
	require.False(t, splitbrain)

	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-101," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-101," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
	}
	host, _, splitbrain = findMostRecentNodeAndDetectSplitbrain(positions)
	require.Equal(t, "", host)
	require.True(t, splitbrain)

	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-000000000000:1-100"), 0, 0},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
	}
	host, _, splitbrain = findMostRecentNodeAndDetectSplitbrain(positions)
	require.Equal(t, "", host)
	require.True(t, splitbrain)
}

func TestDesirableNodeWithZeroPriorityWorksAsFindMostRecentNode(t *testing.T) {
	// Priority does NOT affect findMostRecentNodeAndDetectSplitbrain
	var positions []nodePosition
	var host string
	logger := newTestLogger(t)

	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-101," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
	}
	host, _ = getMostDesirableNode(logger, positions, 50*time.Second)
	require.Equal(t, "A", host)

	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-102," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-103," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-104"), 0, 0},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-101," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-102," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-103"), 0, 0},
	}
	host, _ = getMostDesirableNode(logger, positions, 50*time.Second)
	require.Equal(t, "B", host)

	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 0, 0},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 42, 0},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 5.5, 0},
		{"D", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 135, 0},
	}
	host, _ = getMostDesirableNode(logger, positions, 50*time.Second)
	require.Equal(t, "C", host)
}

func TestFindMostDesirableNodeDependsOnPriority(t *testing.T) {
	var positions []nodePosition
	var host string
	logger := newTestLogger(t)

	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-101," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 5},
	}
	host, _ = getMostDesirableNode(logger, positions, 5*time.Second)
	require.Equal(t, "C", host)

	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100"), 0, 0},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-102," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-103," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-104"), 0, -5},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-101," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-102," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-103"), 0, 0},
	}
	host, _ = getMostDesirableNode(logger, positions, 5*time.Second)
	require.Equal(t, "C", host)

	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 0, 10},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 42, 0},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 5.5, 0},
		{"D", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 135, 0},
	}
	host, _ = getMostDesirableNode(logger, positions, 500*time.Second)
	require.Equal(t, "A", host)

	// Priority node has huge lag, other nodes +- inside maxLag radius
	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 6000, 10},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 42, 7},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 5.5, 5},
		{"D", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 135, 0},
	}
	host, _ = getMostDesirableNode(logger, positions, 50*time.Second)
	require.Equal(t, "B", host)

	// Priority node has huge lag, other nodes are distributed, recurse works
	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 6000, 10},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 42, 7},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 5.5, 5},
		{"D", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 135, 0},
	}
	host, _ = getMostDesirableNode(logger, positions, 5*time.Second)
	require.Equal(t, "C", host)

	// All nodes has huge lag, nodes are close to each other, choosing most prior
	positions = []nodePosition{
		{"A", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 6000, 10},
		{"B", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 5990, 7},
		{"C", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 6005, 5},
		{"D", mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-333," +
			"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
			"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
			"708D2D2F-87E6-11EB-AEDB-E18E21FD8FD5:1-100"), 6600, 0},
	}
	host, _ = getMostDesirableNode(logger, positions, 50*time.Second)
	require.Equal(t, "A", host)
}

func TestCalcLagBytes(t *testing.T) {
	binlogs := []mysql.Binlog{
		{Name: "bin.0001", Size: 100},
		{Name: "bin.0002", Size: 200},
		{Name: "bin.0003", Size: 400},
		{Name: "bin.0004", Size: 100},
		{Name: "bin.0005", Size: 200},
		{Name: "bin.0006", Size: 400},
	}
	require.Equal(t, int(calcLagBytes(binlogs, "bin.0003", 100)), 300+100+200+400)
	require.Equal(t, int(calcLagBytes(binlogs, "bin.0001", 0)), 100+200+400+100+200+400)
	require.Equal(t, int(calcLagBytes(binlogs, "bin.0000", 200)), 100+200+400+100+200+400)
	require.Equal(t, int(calcLagBytes(binlogs, "bin.0006", 200)), 200)
	require.Equal(t, int(calcLagBytes(binlogs, "bin.0006", 500)), 0)
	require.Equal(t, int(calcLagBytes(binlogs, "bin.0007", 100)), 0)
}

func newTestLogger(t *testing.T) *log.Logger {
	t.Helper()
	logger, closer, _, err := log.Open(os.DevNull, "fatal", 100, 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, closer.Close()) })
	return logger
}

func TestIsSplitBrained(t *testing.T) {
	masterGTID := mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
		"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
		"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100")
	masterUUID := uuid.MustParse("6dbc0b04-4b09-43dc-86cc-9af852ded919")

	// equal gtids
	slaveGTID := mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
		"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
		"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100")
	ok := gtids.IsSplitBrained(slaveGTID, masterGTID, masterUUID)
	require.False(t, ok)

	// the replica is lagging behind the master
	slaveGTID = mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-99," +
		"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
		"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100")
	ok = gtids.IsSplitBrained(slaveGTID, masterGTID, masterUUID)
	require.False(t, ok)

	// the replica is lagging behind the new master
	slaveGTID = mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
		"09978591-5754-4710-BF67-062880ABE1B4:1-100")
	ok = gtids.IsSplitBrained(slaveGTID, masterGTID, masterUUID)
	require.False(t, ok)

	// the replica applied the transaction from the master before the master
	slaveGTID = mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-101," +
		"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
		"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100")
	ok = gtids.IsSplitBrained(slaveGTID, masterGTID, masterUUID)
	require.False(t, ok)

	// the replica applied a transaction not from the master
	slaveGTID = mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-100," +
		"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
		"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-101")
	ok = gtids.IsSplitBrained(slaveGTID, masterGTID, masterUUID)
	require.True(t, ok)

	// the replica applied a new transaction not from the master
	slaveGTID = mustGTIDSet("6DBC0B04-4B09-43DC-86CC-9AF852DED919:1-101," +
		"09978591-5754-4710-BF67-062880ABE1B4:1-100," +
		"AA6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100," +
		"BB6890C8-69F8-4BC4-B3A5-5D3FEA8C28CF:1-100")
	ok = gtids.IsSplitBrained(slaveGTID, masterGTID, masterUUID)
	require.True(t, ok)

	// the replica applied a new transaction not from the master
	masterGTID = mustGTIDSet("04fe771a-9201-11f0-9017-6ca806239eb2:1-18546," +
		"6dbc0b04-4b09-43dc-86cc-9af852ded919:1-655")
	slaveGTID = mustGTIDSet("04fe771a-9201-11f0-9017-6ca806239eb2:1-18547," +
		"6dbc0b04-4b09-43dc-86cc-9af852ded919:1-655")
	ok = gtids.IsSplitBrained(slaveGTID, masterGTID, masterUUID)
	require.True(t, ok)
}
