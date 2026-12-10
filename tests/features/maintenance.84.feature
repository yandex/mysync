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
        | state                                  | enabled |
        | its semi-sync plugin disabled          | 0       |
        | its plugin enabled without IO reconnect | 1       |

Scenario Outline: ACK recovery skips <reason>
    Given cluster environment is
    """
    MYSYNC_DISABLE_REPLICATION_ON_MAINT=false
    MYSYNC_WAIT_FOR_SLAVE_COUNT=2
    """
    And cluster is up and running
    Then zookeeper node "/test/active_nodes" should match json_exactly within "30" seconds
    """
    ["mysql1", "mysql2", "mysql3"]
    """
    When I run command on host "mysql1"
    """
    mysync maint on
    """
    Then command return code should be "0"
    When I get zookeeper node "/test/manager"
    And I save zookeeper query result as "manager"
    And I run SQL on mysql host "mysql2"
    """
    SET GLOBAL rpl_semi_sync_slave_enabled = OFF;
    STOP REPLICA IO_THREAD;
    START REPLICA IO_THREAD
    """
    And I run SQL on mysql host "mysql3"
    """
    SET GLOBAL rpl_semi_sync_slave_enabled = <peer_enabled>;
    STOP REPLICA IO_THREAD;
    START REPLICA IO_THREAD
    """
    And I run SQL on mysql host "mysql1"
    """
    SET GLOBAL rpl_semi_sync_master_wait_for_slave_count = <wait_count>
    """
    And I set zookeeper node "/test/active_nodes" to
    """
    <members>
    """
    And I run command on host "mysql1" until result match regexp "1\s*$" with timeout "30" seconds
    """
    mysql -uadmin -padmin_pwd -Nse "SELECT VARIABLE_VALUE = '<clients>' FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Rpl_semi_sync_master_clients'" 2>/dev/null
    """
    And I run command on host "{{.manager.hostname}}"
    """
    : > /var/log/mysync.log
    """
    And I run command on host "mysql1"
    """
    mysync maint off --wait=0s
    """
    Then command return code should be "0"
    And zookeeper node "/test/maintenance" should not exist within "30" seconds
    And I run command on host "{{.manager.hostname}}" until return code is "0" with timeout "30" seconds
    """
    grep -q 'update active nodes: active nodes are:' /var/log/mysync.log
    """
    # The ordinary admission path can enable the replicas after checking their lag.
    When I run command on host "{{.manager.hostname}}"
    """
    ! grep -q 'semi-sync recovery: reconnecting' /var/log/mysync.log
    """
    Then command return code should be "0"

    Examples:
        | reason                     | members                                | wait_count | peer_enabled | clients |
        | already sufficient clients | ["mysql1","mysql2","mysql3"]           | 1          | 1            | 1       |
        | an unpublished replica     | ["mysql1","mysql3"]                    | 2          | 1            | 1       |
        | ACK count below quorum     | ["mysql1","mysql2","mysql3","mysql4"]  | 1          | 0            | 0       |
        | two missing clients        | ["mysql1","mysql2","mysql3"]           | 2          | 0            | 0       |
