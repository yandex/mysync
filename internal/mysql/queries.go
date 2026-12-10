package mysql

const (
	queryPing                           = "ping"
	querySlaveStatus                    = "slave_status"
	queryReplicaStatus                  = "replica_status"
	queryGetVersion                     = "get_version"
	queryGTIDExecuted                   = "gtid_executed"
	queryGetUUID                        = "get_uuid"
	queryShowBinaryLogs                 = "binary_logs"
	queryReplicationLag                 = "replication_lag"
	querySlaveHosts                     = "slave_hosts"
	queryReplicas                       = "replicas"
	queryIsReadOnly                     = "is_readonly"
	querySetReadonly                    = "set_readonly"
	querySetReadonlyNoSuper             = "set_readonly_no_super"
	querySetWritable                    = "set_writable"
	queryStopSlave                      = "stop_slave"
	queryStartSlave                     = "start_slave"
	queryStopSlaveIOThread              = "stop_slave_io_thread"
	queryStartSlaveIOThread             = "start_slave_io_thread"
	queryStopReplicaIOThread            = "stop_replica_io_thread"
	queryStartReplicaIOThread           = "start_replica_io_thread"
	queryStopSlaveSQLThread             = "stop_slave_sql_thread"
	queryStartSlaveSQLThread            = "start_slave_sql_thread"
	queryStopReplicaSQLThread           = "stop_replica_sql_thread"
	queryStartReplicaSQLThread          = "start_replica_sql_thread"
	queryResetSlaveAll                  = "reset_slave_all"
	queryChangeMaster                   = "change_master"
	querySemiSyncPlugins                = "semisync_plugins"
	querySemiSyncStatus                 = "semisync_status"
	querySemiSyncSetMaster              = "semisync_set_master"
	querySemiSyncSetSlave               = "semisync_set_slave"
	querySemiSyncMasterClients          = "semisync_master_clients"
	querySemiSyncMasterSlaveDisable     = "semisync_disable"
	querySetSemiSyncWaitSlaveCount      = "set_semisync_wait_slave_count"
	querySemiSyncSourceReplicaStatus    = "semisync_source_replica_status"
	querySemiSyncSourceClients          = "semisync_source_clients"
	querySemiSyncSetSource              = "semisync_set_source"
	querySemiSyncSetReplica             = "semisync_set_replica"
	querySemiSyncSourceReplicaDisable   = "semisync_source_replica_disable"
	querySetSemiSyncWaitReplicaCount    = "set_semisync_wait_replica_count"
	queryListReplicaSideDisabledEvents  = "list_replicaside_disabled_events"
	queryListSlavesideDisabledEvents    = "list_slaveside_disabled_events"
	queryEnableEvent                    = "enable_event"
	querySetLockTimeout                 = "set_lock_timeout"
	queryKillQuery                      = "kill_query"
	queryGetProcessIDs                  = "get_process_ids"
	queryGetProcessIDsPerfSchema        = "get_process_ids_perf_schema"
	queryEnableOfflineMode              = "enable_offline_mode"
	queryDisableOfflineMode             = "disable_offline_mode"
	queryGetOfflineMode                 = "get_offline_mode"
	queryHasWaitingSemiSyncAck          = "has_waiting_semi_sync_ack"
	queryHasWaitingAckPerfSchema        = "has_waiting_semi_sync_ack_perf_schema"
	queryGetPerfSchema                  = "get_perf_schema"
	queryGetLastStartupTime             = "get_last_startup_time"
	queryGetExternalReplicationSettings = "get_external_replication_settings"
	queryChangeSource                   = "change_source"
	queryChangeSourceWithDelay          = "change_source_with_delay"
	queryResetReplicaAll                = "reset_replica_all"
	queryStopReplica                    = "stop_replica"
	queryStartReplica                   = "start_replica"
	queryIgnoreDB                       = "ignore_db"
	querySetReplFilter                  = "set_repl_filter"
	querySetInnodbFlushLogAtTrxCommit   = "set_innodb_flush_log_at_trx_commit"
	querySetSyncBinlog                  = "set_sync_binlog"
	queryGetReplicationSettings         = "get_replication_settings"
	queryGetReplMonTS                   = "get_repl_mon_ts"
	queryCalcReplMonTSDelay             = "calc_repl_mon_ts_delay"
	queryCreateReplMonTable             = "create_repl_mon_table"
	queryUpdateReplMon                  = "update_repl_mon"
	queryGetExternalReplicationSources  = "get_external_replication_sources"
	queryChangeSourceHost               = "change_source_host"
)

var DefaultQueries = map[string]string{
	queryPing:                  `SELECT 1 AS Ok`,
	querySlaveStatus:           `SHOW SLAVE STATUS FOR CHANNEL :channel`,
	queryReplicaStatus:         `SHOW REPLICA STATUS FOR CHANNEL :channel`,
	queryGetVersion:            `SELECT sys.version_major() AS MajorVersion, sys.version_minor() AS MinorVersion, sys.version_patch() AS PatchVersion`,
	queryGTIDExecuted:          `SELECT @@GLOBAL.gtid_executed as Executed_Gtid_Set`,
	queryGetUUID:               `SELECT @@server_uuid as server_uuid`,
	queryShowBinaryLogs:        `SHOW BINARY LOGS`,
	querySlaveHosts:            `SHOW SLAVE HOSTS`,
	queryReplicas:              `SHOW REPLICAS`,
	queryReplicationLag:        ``,
	queryIsReadOnly:            `SELECT @@read_only AS ReadOnly, @@super_read_only AS SuperReadOnly`,
	querySetReadonly:           `SET GLOBAL super_read_only = 1`, // @@read_only will be set automatically
	querySetReadonlyNoSuper:    `SET GLOBAL read_only = 1, super_read_only = 0`,
	querySetWritable:           `SET GLOBAL read_only = 0`, // @@super_read_only will be unset automatically
	queryStopSlave:             `STOP SLAVE FOR CHANNEL :channel`,
	queryStartSlave:            `START SLAVE FOR CHANNEL :channel`,
	queryStopReplica:           `STOP REPLICA FOR CHANNEL :channel`,
	queryStartReplica:          `START REPLICA FOR CHANNEL :channel`,
	queryStopSlaveIOThread:     `STOP SLAVE IO_THREAD FOR CHANNEL :channel`,
	queryStartSlaveIOThread:    `START SLAVE IO_THREAD FOR CHANNEL :channel`,
	queryStopReplicaIOThread:   `STOP REPLICA IO_THREAD FOR CHANNEL :channel`,
	queryStartReplicaIOThread:  `START REPLICA IO_THREAD FOR CHANNEL :channel`,
	queryStopSlaveSQLThread:    `STOP SLAVE SQL_THREAD FOR CHANNEL :channel`,
	queryStartSlaveSQLThread:   `START SLAVE SQL_THREAD FOR CHANNEL :channel`,
	queryStopReplicaSQLThread:  `STOP REPLICA SQL_THREAD FOR CHANNEL :channel`,
	queryStartReplicaSQLThread: `START REPLICA SQL_THREAD FOR CHANNEL :channel`,
	queryResetSlaveAll:         `RESET SLAVE ALL FOR CHANNEL :channel`,
	queryResetReplicaAll:       `RESET REPLICA ALL FOR CHANNEL :channel`,
	queryChangeMaster: `CHANGE MASTER TO
								MASTER_HOST = :host ,
								MASTER_PORT = :port ,
								MASTER_USER = :user ,
								MASTER_PASSWORD = :password ,
								MASTER_SSL = :ssl ,
								MASTER_SSL_CA = :sslCa ,
								MASTER_SSL_VERIFY_SERVER_CERT = 1,
								MASTER_AUTO_POSITION = 1,
								MASTER_CONNECT_RETRY = :connectRetry,
								MASTER_RETRY_COUNT = :retryCount,
								MASTER_HEARTBEAT_PERIOD = :heartbeatPeriod
						FOR CHANNEL :channel`,
	querySemiSyncPlugins: `SELECT PLUGIN_NAME AS PluginName
								FROM information_schema.PLUGINS
								WHERE PLUGIN_STATUS = 'ACTIVE'
								  AND PLUGIN_NAME IN (
									'rpl_semi_sync_master',
									'rpl_semi_sync_slave',
									'rpl_semi_sync_source',
									'rpl_semi_sync_replica'
								  )`,
	querySemiSyncStatus: `SELECT @@rpl_semi_sync_master_enabled AS MasterEnabled,
								 @@rpl_semi_sync_slave_enabled AS SlaveEnabled,
								 (SELECT VARIABLE_VALUE = 'ON' FROM performance_schema.global_status
								  WHERE VARIABLE_NAME = 'Rpl_semi_sync_slave_status') AS SlaveActive,
								 @@rpl_semi_sync_master_wait_for_slave_count as WaitSlaveCount`,
	querySemiSyncSetMaster:          `SET GLOBAL rpl_semi_sync_master_enabled = 1, rpl_semi_sync_slave_enabled = 0`,
	querySemiSyncSetSlave:           `SET GLOBAL rpl_semi_sync_slave_enabled = 1, rpl_semi_sync_master_enabled = 0`,
	querySemiSyncMasterSlaveDisable: `SET GLOBAL rpl_semi_sync_slave_enabled = 0, rpl_semi_sync_master_enabled = 0`,
	querySemiSyncMasterClients:      `SELECT VARIABLE_VALUE AS Clients FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Rpl_semi_sync_master_clients'`,
	querySetSemiSyncWaitSlaveCount:  `SET GLOBAL rpl_semi_sync_master_wait_for_slave_count = :wait_slave_count`,
	querySemiSyncSourceReplicaStatus: `SELECT @@rpl_semi_sync_source_enabled AS SourceEnabled,
										   @@rpl_semi_sync_replica_enabled AS ReplicaEnabled,
										   (SELECT VARIABLE_VALUE = 'ON' FROM performance_schema.global_status
										    WHERE VARIABLE_NAME = 'Rpl_semi_sync_replica_status') AS ReplicaActive,
										   @@rpl_semi_sync_source_wait_for_replica_count as WaitReplicaCount`,
	querySemiSyncSourceClients:        `SELECT VARIABLE_VALUE AS Clients FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Rpl_semi_sync_source_clients'`,
	querySemiSyncSetSource:            `SET GLOBAL rpl_semi_sync_source_enabled = 1, rpl_semi_sync_replica_enabled = 0`,
	querySemiSyncSetReplica:           `SET GLOBAL rpl_semi_sync_replica_enabled = 1, rpl_semi_sync_source_enabled = 0`,
	querySemiSyncSourceReplicaDisable: `SET GLOBAL rpl_semi_sync_replica_enabled = 0, rpl_semi_sync_source_enabled = 0`,
	querySetSemiSyncWaitReplicaCount:  `SET GLOBAL rpl_semi_sync_source_wait_for_replica_count = :wait_slave_count`,
	queryListSlavesideDisabledEvents: `SELECT EVENT_SCHEMA, EVENT_NAME, DEFINER
										FROM information_schema.EVENTS
										WHERE STATUS = 'SLAVESIDE_DISABLED' OR STATUS = 'REPLICA_SIDE_DISABLED'`,
	queryListReplicaSideDisabledEvents: `SELECT EVENT_SCHEMA, EVENT_NAME, DEFINER
										FROM information_schema.EVENTS
										WHERE STATUS = 'REPLICA_SIDE_DISABLED' OR STATUS = 'SLAVESIDE_DISABLED'`,
	queryEnableEvent:           `ALTER DEFINER = :user@:host EVENT :schema.:name ENABLE`,
	querySetLockTimeout:        `SET SESSION lock_wait_timeout = ?`,
	queryKillQuery:             `KILL :kill_id`,
	queryGetProcessIDs:         `SELECT ID FROM information_schema.PROCESSLIST p WHERE USER NOT IN (?) AND COMMAND != 'Killed'`,
	queryEnableOfflineMode:     `SET GLOBAL offline_mode = ON`,
	queryDisableOfflineMode:    `SET GLOBAL offline_mode = OFF`,
	queryGetOfflineMode:        `SELECT @@GLOBAL.offline_mode AS OfflineMode`,
	queryHasWaitingSemiSyncAck: `SELECT count(*) <> 0 AS IsWaiting FROM information_schema.PROCESSLIST WHERE state like 'Waiting for semi-sync ACK from%'`,
	queryGetLastStartupTime:    `SELECT UNIX_TIMESTAMP(DATE_SUB(now(), INTERVAL variable_value SECOND)) AS LastStartup FROM performance_schema.global_status WHERE variable_name='Uptime'`,
	queryGetExternalReplicationSettings: `SELECT 
								channel_name AS ChannelName,
								source_host AS SourceHost,
								source_user AS SourceUser,
								source_port AS SourcePort,
								source_password AS SourcePassword,
								source_ssl_ca AS SourceSslCa,
								source_delay AS SourceDelay,
								replication_status AS ReplicationStatus,
								replication_filter AS ReplicationFilter
							FROM mysql.replication_settings
							WHERE channel_name = :channel`,
	queryChangeSource: `CHANGE REPLICATION SOURCE TO
								SOURCE_HOST = :host,
								SOURCE_PORT = :port,
								SOURCE_USER = :user,
								SOURCE_PASSWORD = :password,
								SOURCE_SSL = :ssl,
								SOURCE_SSL_CA = :sslCa,
								SOURCE_SSL_VERIFY_SERVER_CERT = 1,
								SOURCE_AUTO_POSITION = 1,
								SOURCE_CONNECT_RETRY = :connectRetry,
								SOURCE_RETRY_COUNT = :retryCount,
								SOURCE_HEARTBEAT_PERIOD = :heartbeatPeriod,
								GET_SOURCE_PUBLIC_KEY = 1
						FOR CHANNEL :channel`,
	queryChangeSourceWithDelay: `CHANGE REPLICATION SOURCE TO
						SOURCE_HOST = :host,
						SOURCE_PORT = :port,
						SOURCE_USER = :user,
						SOURCE_PASSWORD = :password,
						SOURCE_SSL = :ssl,
						SOURCE_SSL_CA = :sslCa,
						SOURCE_SSL_VERIFY_SERVER_CERT = 1,
						SOURCE_AUTO_POSITION = 1,
						SOURCE_CONNECT_RETRY = :connectRetry,
						SOURCE_RETRY_COUNT = :retryCount,
						SOURCE_HEARTBEAT_PERIOD = :heartbeatPeriod,
						GET_SOURCE_PUBLIC_KEY = 1,
						SOURCE_DELAY = :delay
				FOR CHANNEL :channel`,
	queryIgnoreDB:                     `CHANGE REPLICATION FILTER REPLICATE_IGNORE_DB = (:ignoreList) FOR CHANNEl :channel`,
	querySetReplFilter:                `CHANGE REPLICATION FILTER :filter FOR CHANNEl :channel`,
	querySetInnodbFlushLogAtTrxCommit: `SET GLOBAL innodb_flush_log_at_trx_commit = :level`,
	queryGetReplicationSettings:       `SELECT @@GLOBAL.innodb_flush_log_at_trx_commit as InnodbFlushLogAtTrxCommit, @@GLOBAL.sync_binlog as SyncBinlog`,
	querySetSyncBinlog:                `SET GLOBAL sync_binlog = :sync_binlog`,
	queryGetReplMonTS:                 `SELECT UNIX_TIMESTAMP(ts) AS ts FROM :replMonSchemeName.:replMonTable`,
	queryCalcReplMonTSDelay:           `SELECT FLOOR(CAST(:ts AS DECIMAL(20,3)) - UNIX_TIMESTAMP(ts)) AS delay FROM :replMonSchemeName.:replMonTable`,
	queryCreateReplMonTable: `CREATE TABLE IF NOT EXISTS :replMonSchemeName.:replMonTable(
												id INT NOT NULL PRIMARY KEY,
												ts TIMESTAMP(3)
										)
										ENGINE=INNODB`,
	queryUpdateReplMon: `INSERT INTO :replMonSchemeName.:replMonTable(id, ts)
										(
											SELECT 1, CURRENT_TIMESTAMP(3)
											WHERE @@read_only = 0
										)
									ON DUPLICATE KEY UPDATE ts = CURRENT_TIMESTAMP(3)`,
	queryGetExternalReplicationSources: `SELECT
								source_host AS SourceHost,
								priority AS Priority
							FROM mysql.replication_sources
							WHERE channel_name = :channel
							ORDER BY Priority DESC`,
	queryChangeSourceHost: `CHANGE REPLICATION SOURCE TO
								SOURCE_HOST = :host
						FOR CHANNEL :channel`,

	queryGetProcessIDsPerfSchema: `SELECT ID FROM performance_schema.processlist p WHERE USER NOT IN (?) AND COMMAND != 'Killed'`,
	queryHasWaitingAckPerfSchema: `SELECT count(*) <> 0 AS IsWaiting FROM performance_schema.processlist WHERE state like 'Waiting for semi-sync ACK from%'`,
	queryGetPerfSchema:           `SELECT @@GLOBAL.performance_schema AS PerformanceSchema`,
}
