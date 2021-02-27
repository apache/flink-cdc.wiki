## v1.2.0
Relased at 2021-02-26

1. [common] DebeziumSourceFunction only stores monitored table DDLs which cause error in some situation
2. [common] offset state missing if no binlog fetched tile checkpoint after restore
3. [common] Bump up Flink version to 1.12.1
4. [mysql] Support read from specific MySQL Binlog position
5. [mysql] Support "initial", "earliest-offset", "latest-offset" startup mode options
6. [mysql] Support read binlog from specific timestamp
7. [common] Remove logging security properties
8. [common] Bump Debezium version to 1.4.1.Final
9. [postgres] Support 'slot.name' option for postgres-cdc connector
10. [postgres] Flush LSN offset to PG after checkpoint complete to avoid infinite WAL segments

## v1.1.0
Relased at 2020-09-02

1. [mysql][postgres] Support `debezium.*` options to pass through the Debezium's properties
2. Bump up Debezium dependency to `1.2.1.Final` to fix several Debezium bugs
3. [mysql] Support to parse MySQL TIMESTAMP data and support `server-time-zone` option
4. [mysql] Ignore exceptions when encountered unparseable DDL


## v1.0.0
Relased at 2020-08-04

1. Support `mysql-cdc` source connector
2. Support `postgres-cdc` source connector
3. Support `changelog-json` format