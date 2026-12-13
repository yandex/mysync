package mysql

import (
	"database/sql"
	"fmt"
	"time"
)

const yes = "Yes" // suddenly

const (
	ReplicationRunning = "running"
	ReplicationStopped = "stopped"
	ReplicationError   = "error"
)

const (
	ReplicationRunningByClient = "running"
	ReplicationStoppedByClient = "stopped"
)

type pingResult struct {
	Ok int `db:"Ok"`
}

type readOnlyResult struct {
	ReadOnly      int `db:"ReadOnly"`
	SuperReadOnly int `db:"SuperReadOnly"`
}

type ServerUUIDResult struct {
	ServerUUID string `db:"server_uuid"`
}

// CascadeNodeConfiguration is a dcs node configuration for cascade mysql replica
type CascadeNodeConfiguration struct {
	// StreamFrom - is a host to stream from. Can be changed from CLI.
	StreamFrom string `json:"stream_from"`
}

// NodeConfiguration is a dcs node configuration for HA mysql replica
type NodeConfiguration struct {
	// Priority - is a host priority to become master. Can be changed from CLI.
	Priority int64 `json:"priority"`
}

type ResetupStatus struct {
	UpdateTime time.Time
	Status     bool
}

type replicationSettings struct {
	ChannelName       string         `db:"ChannelName"`
	SourceHost        string         `db:"SourceHost"`
	SourceUser        string         `db:"SourceUser"`
	SourcePassword    string         `db:"SourcePassword"`
	SourcePort        int            `db:"SourcePort"`
	SourceSslCa       string         `db:"SourceSslCa"`
	SourceDelay       int            `db:"SourceDelay"`
	ReplicationStatus sql.NullString `db:"ReplicationStatus"`
	ReplicationFilter sql.NullString `db:"ReplicationFilter"`
}

type ReplicationSource struct {
	SourceHost string `db:"SourceHost"`
	Priority   int    `db:"Priority"`
}

// SlaveStatusStruct contains SHOW SLAVE STATUS response
type SlaveStatusStruct struct {
	MasterHost       string          `db:"Master_Host"`
	MasterPort       int             `db:"Master_Port"`
	MasterLogFile    string          `db:"Master_Log_File"`
	ReadMasterLogPos int64           `db:"Read_Master_Log_Pos"`
	SlaveIORunning   string          `db:"Slave_IO_Running"`
	SlaveSQLRunning  string          `db:"Slave_SQL_Running"`
	LastError        string          `db:"Last_Error"`
	RetrievedGtidSet string          `db:"Retrieved_Gtid_Set"`
	ExecutedGtidSet  string          `db:"Executed_Gtid_Set"`
	LastIOErrno      int             `db:"Last_IO_Errno"`
	LastIOError      string          `db:"Last_IO_Error"`
	LastSQLErrno     int             `db:"Last_SQL_Errno"`
	Lag              sql.NullFloat64 `db:"Seconds_Behind_Master"`
}

// ReplicaStatusStruct contains SHOW REPLICA STATUS response
type ReplicaStatusStruct struct {
	SourceHost        string          `db:"Source_Host"`
	SourcePort        int             `db:"Source_Port"`
	SourceLogFile     string          `db:"Source_Log_File"`
	ReadSourceLogPos  int64           `db:"Read_Source_Log_Pos"`
	ReplicaIORunning  string          `db:"Replica_IO_Running"`
	ReplicaSQLRunning string          `db:"Replica_SQL_Running"`
	LastError         string          `db:"Last_Error"`
	RetrievedGtidSet  string          `db:"Retrieved_Gtid_Set"`
	ExecutedGtidSet   string          `db:"Executed_Gtid_Set"`
	LastIOErrno       int             `db:"Last_IO_Errno"`
	LastIOError       string          `db:"Last_IO_Error"`
	LastSQLErrno      int             `db:"Last_SQL_Errno"`
	Lag               sql.NullFloat64 `db:"Seconds_Behind_Source"`
}

type ReplicaStatus interface {
	ReplicationIORunning() bool
	ReplicationSQLRunning() bool
	ReplicationRunning() bool
	ReplicationState() string
	GetLastError() string
	GetMasterHost() string
	GetMasterLogFile() string
	GetReadMasterLogPos() int64
	GetExecutedGtidSet() string
	GetRetrievedGtidSet() string
	GetLastIOErrno() int
	GetLastIOError() string
	GetLastSQLErrno() int
	GetReplicationLag() sql.NullFloat64
}

// SemiSyncStatus contains semi-sync host settings independently of the
// master/slave or source/replica plugin dialect used by MySQL.
type SemiSyncStatus interface {
	MasterEnabled() bool
	SlaveEnabled() bool
	// SlaveActive returns nil when the connection status is unavailable.
	SlaveActive() *bool
	GetWaitSlaveCount() int
}

// SemiSync describes both the status representation and the queries used by a
// concrete semi-sync plugin dialect.
type SemiSync interface {
	SemiSyncStatus
	GetStatusQuery() string
	GetClientsQuery() string
	GetSetMasterQuery() string
	GetSetSlaveQuery() string
	GetDisableQuery() string
	GetSetWaitSlaveCountQuery() string
}

// SemiSyncDisabledStatusStruct represents a host without active semi-sync
// plugins.
type SemiSyncDisabledStatusStruct struct{}

// SemiSyncMasterSlaveStatusStruct contains master/slave semi-sync settings.
type SemiSyncMasterSlaveStatusStruct struct {
	MasterEnabledValue  int   `db:"MasterEnabled"`
	SlaveEnabledValue   int   `db:"SlaveEnabled"`
	SlaveActiveValue    *bool `db:"SlaveActive"`
	WaitSlaveCountValue int   `db:"WaitSlaveCount"`
}

// SemiSyncSourceReplicaStatusStruct contains source/replica semi-sync settings.
type SemiSyncSourceReplicaStatusStruct struct {
	SourceEnabledValue  int   `db:"SourceEnabled"`
	ReplicaEnabledValue int   `db:"ReplicaEnabled"`
	ReplicaActiveValue  *bool `db:"ReplicaActive"`
	WaitReplicaCount    int   `db:"WaitReplicaCount"`
}

func (ss *SemiSyncDisabledStatusStruct) MasterEnabled() bool {
	return false
}

func (ss *SemiSyncDisabledStatusStruct) SlaveEnabled() bool {
	return false
}

func (ss *SemiSyncDisabledStatusStruct) SlaveActive() *bool {
	return nil
}

func (ss *SemiSyncDisabledStatusStruct) GetWaitSlaveCount() int {
	return 0
}

func (ss *SemiSyncMasterSlaveStatusStruct) MasterEnabled() bool {
	return ss.MasterEnabledValue > 0
}

func (ss *SemiSyncMasterSlaveStatusStruct) SlaveEnabled() bool {
	return ss.SlaveEnabledValue > 0
}

func (ss *SemiSyncMasterSlaveStatusStruct) SlaveActive() *bool {
	return ss.SlaveActiveValue
}

func (ss *SemiSyncMasterSlaveStatusStruct) GetWaitSlaveCount() int {
	return ss.WaitSlaveCountValue
}

func (ss *SemiSyncMasterSlaveStatusStruct) GetStatusQuery() string {
	return querySemiSyncStatus
}

func (ss *SemiSyncMasterSlaveStatusStruct) GetClientsQuery() string {
	return querySemiSyncMasterClients
}

func (ss *SemiSyncMasterSlaveStatusStruct) GetSetMasterQuery() string {
	return querySemiSyncSetMaster
}

func (ss *SemiSyncMasterSlaveStatusStruct) GetSetSlaveQuery() string {
	return querySemiSyncSetSlave
}

func (ss *SemiSyncMasterSlaveStatusStruct) GetDisableQuery() string {
	return querySemiSyncMasterSlaveDisable
}

func (ss *SemiSyncMasterSlaveStatusStruct) GetSetWaitSlaveCountQuery() string {
	return querySetSemiSyncWaitSlaveCount
}

func (ss *SemiSyncSourceReplicaStatusStruct) MasterEnabled() bool {
	return ss.SourceEnabledValue > 0
}

func (ss *SemiSyncSourceReplicaStatusStruct) SlaveEnabled() bool {
	return ss.ReplicaEnabledValue > 0
}

func (ss *SemiSyncSourceReplicaStatusStruct) SlaveActive() *bool {
	return ss.ReplicaActiveValue
}

func (ss *SemiSyncSourceReplicaStatusStruct) GetWaitSlaveCount() int {
	return ss.WaitReplicaCount
}

func (ss *SemiSyncSourceReplicaStatusStruct) GetStatusQuery() string {
	return querySemiSyncSourceReplicaStatus
}

func (ss *SemiSyncSourceReplicaStatusStruct) GetClientsQuery() string {
	return querySemiSyncSourceClients
}

func (ss *SemiSyncSourceReplicaStatusStruct) GetSetMasterQuery() string {
	return querySemiSyncSetSource
}

func (ss *SemiSyncSourceReplicaStatusStruct) GetSetSlaveQuery() string {
	return querySemiSyncSetReplica
}

func (ss *SemiSyncSourceReplicaStatusStruct) GetDisableQuery() string {
	return querySemiSyncSourceReplicaDisable
}

func (ss *SemiSyncSourceReplicaStatusStruct) GetSetWaitSlaveCountQuery() string {
	return querySetSemiSyncWaitReplicaCount
}

func (sett *replicationSettings) ShouldBeRunning() bool {
	replStatus, _ := sett.ReplicationStatus.Value()
	if replStatus != nil {
		return replStatus == ReplicationRunningByClient
	}
	return false
}

func (ss *SlaveStatusStruct) GetMasterHost() string {
	return ss.MasterHost
}

func (ss *SlaveStatusStruct) GetMasterLogFile() string {
	return ss.MasterLogFile
}

func (ss *SlaveStatusStruct) GetReadMasterLogPos() int64 {
	return ss.ReadMasterLogPos
}

func (ss *SlaveStatusStruct) GetExecutedGtidSet() string {
	return ss.ExecutedGtidSet
}

func (ss *SlaveStatusStruct) GetRetrievedGtidSet() string {
	return ss.RetrievedGtidSet
}

func (ss *SlaveStatusStruct) GetLastIOErrno() int {
	return ss.LastIOErrno
}

func (ss *SlaveStatusStruct) GetLastError() string {
	return ss.LastError
}

func (ss *SlaveStatusStruct) GetLastIOError() string {
	return ss.LastIOError
}

func (ss *SlaveStatusStruct) GetLastSQLErrno() int {
	return ss.LastSQLErrno
}

func (ss *ReplicaStatusStruct) GetMasterHost() string {
	return ss.SourceHost
}

func (ss *ReplicaStatusStruct) GetMasterLogFile() string {
	return ss.SourceLogFile
}

func (ss *ReplicaStatusStruct) GetReadMasterLogPos() int64 {
	return ss.ReadSourceLogPos
}

func (ss *ReplicaStatusStruct) GetExecutedGtidSet() string {
	return ss.ExecutedGtidSet
}

func (ss *ReplicaStatusStruct) GetRetrievedGtidSet() string {
	return ss.RetrievedGtidSet
}

func (ss *ReplicaStatusStruct) GetLastIOErrno() int {
	return ss.LastIOErrno
}

func (ss *ReplicaStatusStruct) GetLastSQLErrno() int {
	return ss.LastSQLErrno
}

// ReplicationIORunning ...
func (ss *SlaveStatusStruct) ReplicationIORunning() bool {
	return ss.SlaveIORunning == yes
}

func (ss *ReplicaStatusStruct) ReplicationIORunning() bool {
	return ss.ReplicaIORunning == yes
}

// ReplicationSQLRunning ...
func (ss *SlaveStatusStruct) ReplicationSQLRunning() bool {
	return ss.SlaveSQLRunning == yes
}

func (ss *ReplicaStatusStruct) ReplicationSQLRunning() bool {
	return ss.ReplicaSQLRunning == yes
}

// ReplicationRunning is true when both IO and SQL threads running
func (ss *SlaveStatusStruct) ReplicationRunning() bool {
	return ss.ReplicationIORunning() && ss.ReplicationSQLRunning()
}

func (ss *ReplicaStatusStruct) ReplicationRunning() bool {
	return ss.ReplicationIORunning() && ss.ReplicationSQLRunning()
}

func (ss *SlaveStatusStruct) GetReplicationLag() sql.NullFloat64 {
	return ss.Lag
}

func (ss *ReplicaStatusStruct) GetReplicationLag() sql.NullFloat64 {
	return ss.Lag
}

func (ss *ReplicaStatusStruct) GetLastError() string {
	return ss.LastError
}

func (ss *ReplicaStatusStruct) GetLastIOError() string {
	return ss.LastIOError
}

// ReplicationState ...
func (ss *SlaveStatusStruct) ReplicationState() string {
	switch {
	case ss.SlaveIORunning == yes && ss.SlaveSQLRunning == yes:
		return ReplicationRunning
	case (ss.SlaveIORunning != yes || ss.SlaveSQLRunning != yes) && (ss.LastIOErrno == 0 && ss.LastSQLErrno == 0):
		return ReplicationStopped
	default:
		return ReplicationError
	}
}

func (ss *ReplicaStatusStruct) ReplicationState() string {
	switch {
	case ss.ReplicaIORunning == yes && ss.ReplicaSQLRunning == yes:
		return ReplicationRunning
	case (ss.ReplicaIORunning != yes || ss.ReplicaSQLRunning != yes) && (ss.LastIOErrno == 0 && ss.LastSQLErrno == 0):
		return ReplicationStopped
	default:
		return ReplicationError
	}
}

// GTIDExecuted contains SHOW MASTER STATUS response
type GTIDExecuted struct {
	ExecutedGtidSet string `db:"Executed_Gtid_Set"`
}

// Binlog represents SHOW BINARY LOGS result item
type Binlog struct {
	Name string `db:"Log_name"`
	Size int64  `db:"File_size"`
}

type replicationLag struct {
	Lag sql.NullFloat64 `db:"Seconds_Behind_Master"`
}

type Event struct {
	Schema  string `db:"EVENT_SCHEMA"`
	Name    string `db:"EVENT_NAME"`
	Definer string `db:"DEFINER"`
}

// offlineModeStatus contains OfflineMode variable
type offlineModeStatus struct {
	OfflineMode int `db:"OfflineMode"`
}

func (ev Event) String() string {
	return fmt.Sprintf("`%s`.`%s`", ev.Schema, ev.Name)
}

type Version struct {
	MajorVersion int `db:"MajorVersion"`
	MinorVersion int `db:"MinorVersion"`
	PatchVersion int `db:"PatchVersion"`
}

type ReplMonTS struct {
	Timestamp string `db:"ts"`
}

type ReplMonTSDelay struct {
	Delay int64 `db:"delay"`
}

const (
	Version8Major               = 8
	Version80Minor              = 0
	Version80PatchReplicaStatus = 22
	Version80PatchProcesslist   = 22
	Version57Major              = 5
)

func (v *Version) CheckIfVersionReplicaStatus() bool {
	switch v.MajorVersion {
	case Version8Major:
		if v.MinorVersion > Version80Minor || v.PatchVersion >= Version80PatchReplicaStatus {
			return true
		}
		return false
	case Version57Major:
		return false
	default:
		return true
	}
}

func (v *Version) CheckIfExternalReplicationSupported() bool {
	switch v.MajorVersion {
	case Version8Major:
		if v.MinorVersion > Version80Minor || v.PatchVersion >= Version80PatchReplicaStatus {
			return true
		}
		return false
	case Version57Major:
		return false
	default:
		return true
	}
}

func (v *Version) CheckIfPerfSchemaProcesslistSupported() bool {
	switch v.MajorVersion {
	case Version8Major:
		if v.MinorVersion > Version80Minor || v.PatchVersion >= Version80PatchProcesslist {
			return true
		}
		return false
	case Version57Major:
		return false
	default:
		return true
	}
}
