Feature: maintenance mode

  Scenario: mysync maintenance control via zookeeper
    Given cluster is up and running
    Then mysql host "mysql1" should be master
    And mysql host "mysql2" should be replica of "mysql1"
    And mysql host "mysql3" should be replica of "mysql1"
    And zookeeper node "/test/active_nodes" should match json_exactly within "30" seconds
      """
      ["mysql1","mysql2","mysql3"]
      """
    When I set zookeeper node "/test/maintenance" to
      """
      {
        "initiated_by": "test"
      }
      """
    Then zookeeper node "/test/maintenance" should match json within "30" seconds
      """
      {
        "mysync_paused": true
      }
      """
    And zookeeper node "/test/active_nodes" should not exist
    When I set zookeeper node "/test/maintenance" to
      """
      {
        "initiated_by": "test",
        "should_leave": true
      }
      """
    Then zookeeper node "/test/maintenance" should not exist within "30" seconds
    And zookeeper node "/test/active_nodes" should match json_exactly
      """
      ["mysql1","mysql2","mysql3"]
      """
    When I set zookeeper node "/test/maintenance" to
      """
      {
        "initiated_by": "test"
      }
      """
    Then zookeeper node "/test/maintenance" should match json within "30" seconds
      """
      {
        "mysync_paused": true
      }
      """
    And zookeeper node "/test/active_nodes" should not exist
    When I delete zookeeper node "/test/maintenance"
    Then zookeeper node "/test/active_nodes" should match json_exactly within "30" seconds
      """
      ["mysql1","mysql2","mysql3"]
      """

  Scenario: mysync disables SemySync replication in maintenance mode
    Given cluster is up and running
    Then mysql host "mysql1" should be master
    And mysql host "mysql2" should be replica of "mysql1"
    And mysql host "mysql3" should be replica of "mysql1"
    And zookeeper node "/test/active_nodes" should match json_exactly within "30" seconds
      """
      ["mysql1","mysql2","mysql3"]
      """
    When I run SQL on mysql host "mysql2"
      """
      SHOW GLOBAL VARIABLES LIKE 'rpl_semi_sync_%_enabled'
      """
    Then SQL result should match json
      """
      [
        {
          "Value":"OFF",
          "Variable_name":"rpl_semi_sync_master_enabled"
        },
        {
          "Value":"ON",
          "Variable_name":"rpl_semi_sync_slave_enabled"
        }
      ]
      """
    When I run SQL on mysql host "mysql1"
      """
      SHOW GLOBAL VARIABLES LIKE 'rpl_semi_sync_%_enabled'
      """
    Then SQL result should match json
      """
      [
        {
          "Value":"ON",
          "Variable_name":"rpl_semi_sync_master_enabled"
        },
        {
          "Value":"OFF",
          "Variable_name":"rpl_semi_sync_slave_enabled"
        }
      ]
      """
    When I run command on host "mysql1"
      """
      mysync maint on
      """
    Then command return code should be "0"
    And command output should match regexp
      """
      maintenance enabled
      """
    And I wait for "5" seconds
    And zookeeper node "/test/maintenance" should match json
      """
      {
        "mysync_paused": true
      }
      """
    And zookeeper node "/test/active_nodes" should not exist
    When I run SQL on mysql host "mysql2"
      """
      SHOW GLOBAL VARIABLES LIKE 'rpl_semi_sync_%_enabled'
      """
    Then SQL result should match json
      """
      [
        {
          "Value":"OFF",
          "Variable_name":"rpl_semi_sync_master_enabled"
        },
        {
          "Value":"ON",
          "Variable_name":"rpl_semi_sync_slave_enabled"
        }
      ]
      """
    When I run SQL on mysql host "mysql1"
      """
      SHOW GLOBAL VARIABLES LIKE 'rpl_semi_sync_%_enabled'
      """
    Then SQL result should match json
      """
      [
        {
          "Value":"OFF",
          "Variable_name":"rpl_semi_sync_master_enabled"
        },
        {
          "Value":"OFF",
          "Variable_name":"rpl_semi_sync_slave_enabled"
        }
      ]
      """
    When I run command on host "mysql1"
      """
      mysync maint off
      """
    Then command return code should be "0"
    And zookeeper node "/test/maintenance" should not exist
    And zookeeper node "/test/active_nodes" should match json_exactly
      """
      ["mysql1","mysql2","mysql3"]
      """
    When I run SQL on mysql host "mysql2"
      """
      SHOW GLOBAL VARIABLES LIKE 'rpl_semi_sync_%_enabled'
      """
    Then SQL result should match json
      """
      [
        {
          "Value":"OFF",
          "Variable_name":"rpl_semi_sync_master_enabled"
        },
        {
          "Value":"ON",
          "Variable_name":"rpl_semi_sync_slave_enabled"
        }
      ]
      """
    When I run SQL on mysql host "mysql1"
      """
      SHOW GLOBAL VARIABLES LIKE 'rpl_semi_sync_%_enabled'
      """
    Then SQL result should match json
      """
      [
        {
          "Value":"ON",
          "Variable_name":"rpl_semi_sync_master_enabled"
        },
        {
          "Value":"OFF",
          "Variable_name":"rpl_semi_sync_slave_enabled"
        }
      ]
      """

  Scenario: master host in DCS updated correctly after manual master change
    Given cluster is up and running
    Then mysql host "mysql1" should be master
    And mysql host "mysql2" should be replica of "mysql1"
    And mysql host "mysql3" should be replica of "mysql1"
    Then zookeeper node "/test/master" should match json
      """
      "mysql1"
      """
    When I run command on host "mysql1"
      """
      mysync maint on
      """
    Then command return code should be "0"
    And command output should match regexp
      """
      maintenance enabled
      """
    And I wait for "5" seconds
    And zookeeper node "/test/maintenance" should match json
      """
      {
        "initiated_by": "REGEXP:.*@mysql1"
      }
      """
    When I run command on host "mysql1"
      """
      mysync maint get
      """
    Then command return code should be "0"
    And command output should match regexp
      """
      on
      """
    When I run SQL on mysql host "mysql1"
    """
      SET GLOBAL super_read_only = 1
    """
    And I run SQL on mysql host "mysql1"
    """
      CHANGE REPLICATION SOURCE TO SOURCE_USER = 'repl', SOURCE_PASSWORD = 'repl_pwd', SOURCE_HOST = 'mysql2', SOURCE_AUTO_POSITION = 1  FOR CHANNEL ''
    """
    And I run SQL on mysql host "mysql1"
    """
      START REPLICA
    """
    And I run SQL on mysql host "mysql3"
    """
      STOP REPLICA
    """
    And I run SQL on mysql host "mysql3"
    """
      CHANGE REPLICATION SOURCE TO SOURCE_USER = 'repl', SOURCE_PASSWORD = 'repl_pwd', SOURCE_HOST = 'mysql2', SOURCE_AUTO_POSITION = 1  FOR CHANNEL ''
    """
    And I run SQL on mysql host "mysql3"
    """
      START REPLICA
    """
    And I run SQL on mysql host "mysql2"
    """
      STOP REPLICA
    """
    And I run SQL on mysql host "mysql2"
    """
      RESET REPLICA ALL
    """
    And I run SQL on mysql host "mysql2"
    """
      SET GLOBAL read_only = 0
    """
    Then mysql host "mysql2" should be master
    And mysql host "mysql2" should be writable
    And mysql host "mysql1" should be replica of "mysql2"
    And mysql host "mysql1" should be read only
    And mysql host "mysql3" should be replica of "mysql2"
    And mysql host "mysql3" should be read only
    And zookeeper node "/test/master" should match json
      """
      "mysql1"
      """
    When I run command on host "mysql1"
      """
      mysync maint off
      """
    Then command return code should be "0"
    And command output should match regexp
      """
      maintenance disabled
      """
    Then zookeeper node "/test/master" should match json within "15" seconds
      """
      "mysql2"
      """
    When I run command on host "mysql1"
      """
      mysync maint get
      """
    Then command return code should be "0"
    And command output should match regexp
      """
      off
      """

Scenario Outline: Restore ACK when a returning replica has <state>
    Given cluster environment is
    """
    MYSYNC_DISABLE_REPLICATION_ON_MAINT=false
    """
    And cluster is up and running
    When I run command on host "mysql1"
    """
    mysync host add mysql3 --stream-from mysql2
    """
    Then command return code should be "0"
    And mysql host "mysql3" should become replica of "mysql2" within "30" seconds
    And mysql host "mysql3" should have variable "rpl_semi_sync_slave_enabled" set to "0" within "30" seconds
    And zookeeper node "/test/active_nodes" should match json_exactly within "30" seconds
    """
    ["mysql1", "mysql2"]
    """
    When I run command on host "mysql1"
    """
    mysync maint on
    """
    Then command return code should be "0"
    And mysql host "mysql1" should have variable "rpl_semi_sync_master_enabled" set to "1"
    When I run SQL on mysql host "mysql1"
    """
    CREATE TABLE mysql.semisync_recovery (id INT PRIMARY KEY)
    """
    And I run SQL on mysql host "mysql2"
    """
    SET GLOBAL rpl_semi_sync_slave_enabled = OFF, sync_binlog = 1000, innodb_flush_log_at_trx_commit = 2;
    STOP REPLICA IO_THREAD;
    START REPLICA IO_THREAD
    """
    And I run async command on host "mysql1"
    """
    mysql -uadmin -padmin_pwd -e "INSERT INTO mysql.semisync_recovery VALUES (1)" >/tmp/recovery-insert.log 2>&1
    """
    # Receiving a transaction proves that the IO handshake completed with semi-sync disabled.
    Then I run command on host "mysql2" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) FROM mysql.semisync_recovery WHERE id = 1" 2>/dev/null
    """
    # Enabling the plugin without reconnecting IO models a failed STOP after a successful SET.
    When I run SQL on mysql host "mysql2"
    """
    SET GLOBAL rpl_semi_sync_slave_enabled = <enabled>
    """
    And I run command on host "mysql1" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT VARIABLE_VALUE = '0' FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Rpl_semi_sync_master_clients'" 2>/dev/null
    """
    And I run command on host "mysql1" until result match regexp "1\s*$" with timeout "10" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) > 0 FROM information_schema.PROCESSLIST WHERE STATE LIKE 'Waiting for semi-sync ACK%'" 2>/dev/null
    """
    And I run command on host "mysql1"
    """
    mysync maint off --wait=0s
    """
    Then command return code should be "0"
    And zookeeper node "/test/maintenance" should not exist within "45" seconds
    And I run command on host "mysql1" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT VARIABLE_VALUE = '1' FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Rpl_semi_sync_master_clients'" 2>/dev/null
    """
    And I run command on host "mysql1" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) FROM mysql.semisync_recovery WHERE id = 1" 2>/dev/null
    """
    And zookeeper node "/test/active_nodes" should match json_exactly
    """
    ["mysql1", "mysql2"]
    """
    And mysql host "mysql1" should have variable "rpl_semi_sync_master_wait_for_slave_count" set to "1"
    And mysql host "mysql2" should have variable "sync_binlog" set to "1"
    And mysql host "mysql2" should have variable "innodb_flush_log_at_trx_commit" set to "1"

    Examples:
        | state                                   | enabled |
        | its semi-sync plugin disabled           | 0       |
        | its plugin enabled without IO reconnect | 1       |

Scenario: ACK recovery waits for a quick IO reconnect before the next manager pass
    Given cluster environment is
    """
    MYSYNC_DISABLE_REPLICATION_ON_MAINT=false
    """
    And cluster is up and running
    When I run command on host "mysql1"
    """
    mysync host add mysql3 --stream-from mysql2
    """
    Then command return code should be "0"
    And mysql host "mysql3" should become replica of "mysql2" within "30" seconds
    And mysql host "mysql3" should have variable "rpl_semi_sync_slave_enabled" set to "0" within "30" seconds
    And zookeeper node "/test/active_nodes" should match json_exactly within "30" seconds
    """
    ["mysql1", "mysql2"]
    """
    When I run command on host "mysql1"
    """
    mysync maint on
    """
    Then command return code should be "0"
    When I run SQL on mysql host "mysql1"
    """
    CREATE TABLE mysql.semisync_reconnect (id INT PRIMARY KEY)
    """
    And I run SQL on mysql host "mysql2"
    """
    SET GLOBAL rpl_semi_sync_slave_enabled = OFF;
    STOP REPLICA IO_THREAD;
    START REPLICA IO_THREAD
    """
    And I run async command on host "mysql1"
    """
    mysql -uadmin -padmin_pwd -e "INSERT INTO mysql.semisync_reconnect VALUES (1)" >/tmp/reconnect-insert.log 2>&1
    """
    # The existing asynchronous connection receives the transaction without ACKing it.
    Then I run command on host "mysql2" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) FROM mysql.semisync_reconnect WHERE id = 1" 2>/dev/null
    """
    When I run SQL on mysql host "mysql2"
    """
    SET GLOBAL rpl_semi_sync_slave_enabled = ON
    """
    # Keep the existing connection working, but temporarily delay recovery's connection.
    And I run command on host "mysql2"
    """
    iptables -A OUTPUT -d mysql1 -p tcp --dport 3306 --syn -j DROP
    """
    Then command return code should be "0"
    # Run the manager on the source so its checks do not use the blocked connection.
    When I run command on host "mysql1" with timeout "20" seconds
    """
    supervisorctl stop mysync
    """
    Then command return code should be "0"
    When I run command on host "mysql2" with timeout "20" seconds
    """
    supervisorctl stop mysync
    """
    Then command return code should be "0"
    When I run command on host "mysql3" with timeout "20" seconds
    """
    supervisorctl stop mysync
    """
    Then command return code should be "0"
    When I set zookeeper node "/test/maintenance" to
    """
    {"initiated_by": "test", "mode": "light"}
    """
    And I run command on host "mysql1" with timeout "20" seconds
    """
    supervisorctl start mysync
    """
    Then command return code should be "0"
    And I run command on host "mysql2" until result match regexp "Replica_IO_Running: Connecting" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd --vertical -e "SHOW REPLICA STATUS"
    """
    # The COMMIT is still waiting while recovery reconnects the IO thread.
    When I run command on host "mysql1"
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) > 0 FROM information_schema.PROCESSLIST WHERE STATE LIKE 'Waiting for semi-sync ACK%'" 2>/dev/null
    """
    Then command output should match regexp
    """
    1\s*$
    """
    # Resume the connection after two manager ticks, within the recovery wait timeout.
    When I run async command on host "mysql2"
    """
    sleep 4
    iptables -D OUTPUT -d mysql1 -p tcp --dport 3306 --syn -j DROP
    mysql -uadmin -padmin_pwd -e "STOP REPLICA IO_THREAD; START REPLICA IO_THREAD"
    """
    Then mysql host "mysql1" should have variable "rpl_semi_sync_master_enabled" set to "1" for "10" seconds
    And zookeeper node "/test/active_nodes" should match json_exactly
    """
    ["mysql1", "mysql2"]
    """
    Then I run command on host "mysql1" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT VARIABLE_VALUE = '1' FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Rpl_semi_sync_master_clients'" 2>/dev/null
    """
    And I run command on host "mysql1" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) FROM mysql.semisync_reconnect WHERE id = 1" 2>/dev/null
    """
    And mysql host "mysql1" should have variable "rpl_semi_sync_master_enabled" set to "1"
    And zookeeper node "/test/active_nodes" should match json_exactly
    """
    ["mysql1", "mysql2"]
    """

Scenario: Restore multiple published ACK clients
    Given cluster environment is
    """
    MYSYNC_DISABLE_REPLICATION_ON_MAINT=false
    """
    And cluster is up and running
    When I run command on host "mysql1"
    """
    mysync maint on
    """
    Then command return code should be "0"
    When I run SQL on mysql host "mysql1"
    """
    CREATE TABLE mysql.semisync_recovery (id INT PRIMARY KEY)
    """
    And I run SQL on mysql host "mysql2"
    """
    SET GLOBAL rpl_semi_sync_master_enabled = OFF, rpl_semi_sync_slave_enabled = OFF, sync_binlog = 1000, innodb_flush_log_at_trx_commit = 2;
    STOP REPLICA IO_THREAD;
    START REPLICA IO_THREAD
    """
    And I run SQL on mysql host "mysql3"
    """
    SET GLOBAL rpl_semi_sync_master_enabled = OFF, rpl_semi_sync_slave_enabled = OFF, sync_binlog = 1000, innodb_flush_log_at_trx_commit = 2;
    STOP REPLICA IO_THREAD;
    START REPLICA IO_THREAD
    """
    And I run async command on host "mysql1"
    """
    mysql -uadmin -padmin_pwd -e "INSERT INTO mysql.semisync_recovery VALUES (1)" >/tmp/recovery-insert.log 2>&1
    """
    Then I run command on host "mysql2" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) FROM mysql.semisync_recovery WHERE id = 1" 2>/dev/null
    """
    And I run command on host "mysql3" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) FROM mysql.semisync_recovery WHERE id = 1" 2>/dev/null
    """
    # Both plugins are enabled without reconnecting their asynchronous IO sessions.
    When I run SQL on mysql host "mysql2"
    """
    SET GLOBAL rpl_semi_sync_slave_enabled = ON
    """
    And I run SQL on mysql host "mysql3"
    """
    SET GLOBAL rpl_semi_sync_slave_enabled = ON
    """
    Then zookeeper node "/test/health/mysql2" should match json within "15" seconds
    """
    {"semi_sync_state": {"slave_enabled": true}}
    """
    And zookeeper node "/test/health/mysql3" should match json within "15" seconds
    """
    {"semi_sync_state": {"slave_enabled": true}}
    """
    When I run SQL on mysql host "mysql1"
    """
    SET GLOBAL rpl_semi_sync_master_wait_for_slave_count = 2
    """
    And I run command on host "mysql1" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT VARIABLE_VALUE = '0' FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Rpl_semi_sync_master_clients'" 2>/dev/null
    """
    And I run command on host "mysql1" until result match regexp "1\s*$" with timeout "10" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) > 0 FROM information_schema.PROCESSLIST WHERE STATE LIKE 'Waiting for semi-sync ACK%'" 2>/dev/null
    """
    And I run command on host "mysql1"
    """
    mysync maint off --wait=0s
    """
    Then command return code should be "0"
    And zookeeper node "/test/maintenance" should not exist within "45" seconds
    And I run command on host "mysql1" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT VARIABLE_VALUE = '2' FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Rpl_semi_sync_master_clients'" 2>/dev/null
    """
    And I run command on host "mysql1" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) FROM mysql.semisync_recovery WHERE id = 1" 2>/dev/null
    """
    And zookeeper node "/test/active_nodes" should match json_exactly
    """
    ["mysql1", "mysql2", "mysql3"]
    """
    And mysql host "mysql2" should have variable "rpl_semi_sync_slave_enabled" set to "1"
    And mysql host "mysql3" should have variable "rpl_semi_sync_slave_enabled" set to "1"
    And mysql host "mysql2" should have variable "sync_binlog" set to "1"
    And mysql host "mysql3" should have variable "sync_binlog" set to "1"
    And mysql host "mysql2" should have variable "innodb_flush_log_at_trx_commit" set to "1"
    And mysql host "mysql3" should have variable "innodb_flush_log_at_trx_commit" set to "1"

Scenario Outline: ACK recovery handles <reason>
    Given cluster environment is
    """
    MYSYNC_DISABLE_REPLICATION_ON_MAINT=false
    MYSYNC_WAIT_FOR_SLAVE_COUNT=3
    MYSYNC_SEMI_SYNC_ENABLE_LAG=32768
    """
    And cluster is up and running
    When I run command on host "mysql1"
    """
    mysync maint on
    """
    Then command return code should be "0"
    # Prepare a receiver lag without blocking writes on the source.
    When I run SQL on mysql host "mysql1"
    """
    SET GLOBAL rpl_semi_sync_master_enabled = OFF;
    CREATE TABLE mysql.semisync_lag (id INT PRIMARY KEY, payload LONGBLOB)
    """
    And I run SQL on mysql host "mysql2"
    """
    SET GLOBAL replica_net_timeout = 600, rpl_semi_sync_slave_enabled = OFF;
    STOP REPLICA IO_THREAD;
    START REPLICA IO_THREAD
    """
    And I run SQL on mysql host "mysql1"
    """
    INSERT INTO mysql.semisync_lag VALUES (0, 'handshake')
    """
    Then I run command on host "mysql2" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) FROM mysql.semisync_lag WHERE id = 0" 2>/dev/null
    """
    # Drop the test row's payload, keeping health queries and IO handshakes available.
    When I run command on host "mysql2"
    """
    iptables -A INPUT -s mysql1 -p tcp --sport 3306 -m string --algo bm --string xxxxxxxxxxxxxxxx -j DROP
    """
    Then command return code should be "0"
    When I run command on host "mysql1" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -e "INSERT INTO mysql.semisync_lag VALUES (1, REPEAT('x', 8 * 1024 * 1024))"
    """
    Then command return code should be "0"
    And I run command on host "mysql3" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) FROM mysql.semisync_lag WHERE id = 1" 2>/dev/null
    """
    And mysql replication on host "mysql2" should run fine
    When I run SQL on mysql host "mysql1"
    """
    SET GLOBAL rpl_semi_sync_master_enabled = ON, rpl_semi_sync_master_wait_for_slave_count = <wait_count>
    """
    And I run SQL on mysql host "mysql3"
    """
    STOP REPLICA IO_THREAD;
    START REPLICA IO_THREAD
    """
    And I set zookeeper node "/test/active_nodes" to
    """
    <members>
    """
    And I run command on host "mysql1" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT VARIABLE_VALUE = '1' FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Rpl_semi_sync_master_clients'" 2>/dev/null
    """
    # Verify that the payload filter created the receiver lag before testing recovery.
    And I run SQL on mysql host "mysql2"
    """
    SELECT COUNT(*) AS received FROM mysql.semisync_lag WHERE id = 1
    """
    Then SQL result should match json
    """
    [{"received": 0}]
    """
    When I run command on host "mysql1"
    """
    mysync maint off --wait=0s
    """
    Then command return code should be "0"
    # A lagging published replica can restore missing ACKs; other cases use ordinary activation.
    And mysql host "mysql2" should have variable "rpl_semi_sync_slave_enabled" set to "<enabled>" within "30" seconds
    And mysql host "mysql2" should have variable "rpl_semi_sync_slave_enabled" set to "<enabled>" for "10" seconds
    And zookeeper node "/test/maintenance" should not exist within "30" seconds
    And mysql host "mysql1" should have variable "rpl_semi_sync_master_enabled" set to "1"
    And mysql host "mysql1" should have variable "rpl_semi_sync_master_wait_for_slave_count" set to "1"
    When I run SQL on mysql host "mysql2"
    """
    SELECT COUNT(*) AS received FROM mysql.semisync_lag WHERE id = 1
    """
    Then SQL result should match json
    """
    [{"received": 0}]
    """
    # Removing the filter lets the replica catch up in both paths.
    When I run command on host "mysql2"
    """
    iptables -D INPUT -s mysql1 -p tcp --sport 3306 -m string --algo bm --string xxxxxxxxxxxxxxxx -j DROP
    """
    Then command return code should be "0"
    And I run command on host "mysql2" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT COUNT(*) FROM mysql.semisync_lag WHERE id = 1" 2>/dev/null
    """
    And mysql host "mysql2" should have variable "rpl_semi_sync_slave_enabled" set to "1" within "30" seconds
    And mysql host "mysql1" should have variable "rpl_semi_sync_master_wait_for_slave_count" set to "1"

    # Six published voters require three ACKs, so two ACKs are below quorum.
    Examples:
        | reason                                | members                                                 | wait_count | enabled |
        | already sufficient clients            | ["mysql1","mysql2","mysql3"]                            | 1          | 0       |
        | an unpublished replica                | ["mysql1","mysql3"]                                     | 2          | 0       |
        | ACK count below quorum                | ["mysql1","mysql2","mysql3","mysql4","mysql5","mysql6"] | 2          | 0       |
        | one missing client with receiver lag  | ["mysql1","mysql2","mysql3"]                            | 2          | 1       |
        | two missing clients with receiver lag | ["mysql1","mysql2","mysql3"]                            | 3          | 1       |
