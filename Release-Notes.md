
## v1.1.0

1. [mysql][postgres] Support `debezium.*` options to pass through the Debezium's properties
2. Bump up Debezium dependency to `1.2.1.Final` to fix several Debezium bugs
3. [mysql] Support to parse MySQL TIMESTAMP data and support `server-time-zone` option
4. [mysql] Ignore exceptions when encountered unparseable DDL


## v1.0.0

1. Support `mysql-cdc` source connector
2. Support `postgres-cdc` source connector
3. Support `changelog-json` format