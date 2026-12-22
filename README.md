# Kafka Connect JDBC Connector

kafka-connect-jdbc is a [Kafka Connector](http://kafka.apache.org/documentation.html#connect)
for loading data to and from any JDBC-compatible database.

Documentation for this connector can be found [here](http://docs.confluent.io/current/connect/connect-jdbc/docs/index.html).

## Run a JDBC source once

Set `"poll.interval.ms": "-1"` in the source connector configuration. The connector
uses one task even when `tasks.max` is larger. It reads each assigned table or the
custom query once, using the configured mode and existing offsets. One run can
produce many batches. Empty result sets also complete the run.

After the queue drains and Connect calls `commitRecord` for every returned record,
the task sends `PUT /connectors/{name}/stop` to the worker. This stops only this
connector. Use a Connect worker supporting that endpoint. The default REST base
URL is `http://localhost:8083`. To change it, set the JVM option
`-Djdbc.source.connect.url=https://connect.example.org:8443` on each worker.
The endpoint must accept the request without additional authorization headers.
A failed stop request fails the task.

Resume the connector for another run. A restart or rebalance can repeat work
before the stop takes effect. Bulk mode reads the full result again on restart.
Intervals of zero or more keep the normal polling behavior.

# Development

To build a development version you'll need a recent version of Kafka as well as a set of upstream Confluent projects, which you'll have to build from their appropriate snapshot branch. See the [FAQ](https://github.com/confluentinc/kafka-connect-jdbc/wiki/FAQ)
for guidance on this process.

You can build kafka-connect-jdbc with Maven using the standard lifecycle phases.

# FAQ

Refer frequently asked questions on Kafka Connect JDBC here -
https://github.com/confluentinc/kafka-connect-jdbc/wiki/FAQ

# Contribute

Contributions can only be accepted if they contain appropriate testing. For example, adding a new dialect of JDBC will require an integration test.

- Source Code: https://github.com/confluentinc/kafka-connect-jdbc
- Issue Tracker: https://github.com/confluentinc/kafka-connect-jdbc/issues
- Learn how to work with the connector's source code by reading our [Development and Contribution guidelines](CONTRIBUTING.md).

# Information

For more information, check the documentation for the JDBC connector on the [confluent.io](https://docs.confluent.io/current/connect/kafka-connect-jdbc/index.html) website. Questions related to the connector can be asked on [Community Slack](https://launchpass.com/confluentcommunity) or the [Confluent Platform Google Group](https://groups.google.com/forum/#!topic/confluent-platform/).

# License

This project is licensed under the [Confluent Community License](LICENSE).

