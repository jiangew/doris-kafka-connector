# Doris Kafka Connector

A unified Apache Kafka Connect plugin providing **Doris Source** (CDC → Kafka) and **Doris Sink** (Kafka → Doris) connectors.

## Overview

- **Source Connector**: Streams Doris change data capture (CDC) events into Kafka with timestamp or incremental polling strategies.
- **Sink Connector**: Consumes Kafka topics and writes to Doris using Stream Load / Copy Into with batching, schema evolution, and delivery guarantees.

## Source Connector Features

- **Real-time CDC**: Captures insert, update, and delete operations from Doris tables
- **Multiple CDC Modes**: Supports timestamp-based and incremental polling modes
- **Automatic Schema Discovery**: Automatically detects primary keys and timestamp columns
- **Connection Pooling**: Uses HikariCP for efficient database connections
- **Flexible Topic Mapping**: Configurable topic naming patterns
- **Offset Management**: Built-in offset tracking for exactly-once semantics
- **Scalable Architecture**: Supports multiple tasks for parallel processing

## Sink Connector Features

- **High-throughput ingestion** using Doris Stream Load / Copy Into pipelines
- **Flexible batching**: configurable buffer size/count/flush intervals
- **Schema evolution**: Debezium-aware converters and schema change manager
- **Delivery guarantees**: At-least-once or exactly-once (with Doris 2.1+ and 2PC)
- **Advanced settings**: 2PC, delete handling, combine flush, custom Stream Load properties
- **Monitoring**: Metrics via JMX and Doris Connect Monitor

## Prerequisites

- Apache Kafka 2.6.0 or later
- Apache Doris 1.0.0 or later
- Java 8 or later
- MySQL JDBC Driver (included)

## Installation

1. Build the connector:
   ```bash
   mvn clean package
   ```

2. Copy the JAR file to your Kafka Connect plugins directory:
   ```bash
   cp target/doris-kafka-connector-1.0.0-SNAPSHOT.jar $KAFKA_HOME/plugins/
   ```

3. Restart Kafka Connect

## Source Connector Configuration

### Basic Configuration

```json
{
  "name": "doris-source-connector",
  "config": {
    "connector.class": "org.apache.doris.kafka.connector.source.DorisSourceConnector",
    "tasks.max": "1",
    "doris.host": "localhost",
    "doris.port": "9030",
    "doris.user": "root",
    "doris.password": "",
    "doris.database": "test_db",
    "doris.table": "test_table",
    "doris.topic.prefix": "doris-cdc",
    "doris.mode": "timestamp",
    "doris.poll.interval.ms": "5000",
    "doris.batch.size": "1000"
  }
}
```

### Source Configuration Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `doris.host` | localhost | Doris FE host address |
| `doris.port` | 9030 | Doris FE port number |
| `doris.user` | root | Doris username |
| `doris.password` | "" | Doris password |
| `doris.database` | null | Doris database name |
| `doris.table` | null | Doris table name |
| `doris.databases` | null | Comma-separated list of databases |
| `doris.tables` | null | Comma-separated list of tables |
| `doris.mode` | timestamp | CDC mode: 'timestamp' or 'incremental' |
| `doris.poll.interval.ms` | 5000 | Polling interval in milliseconds |
| `doris.batch.size` | 1000 | Maximum batch size |
| `doris.topic.prefix` | doris-cdc | Topic name prefix |
| `doris.topic` | null | Explicit topic name (overrides prefix) |

## CDC Modes

### Timestamp Mode
- Uses timestamp columns to track changes
- Automatically detects timestamp columns with common patterns
- Falls back to the first timestamp/datetime column found
- Best for tables with reliable timestamp columns

### Incremental Mode
- Uses primary key columns for incremental polling
- Requires tables with primary keys
- Best for tables without reliable timestamp columns

## Data Format

The connector publishes change records in the following format:

```json
{
  "op_type": "I|U|D",
  "op_time": 1640995200000,
  "database": "test_db",
  "table": "test_table",
  "data": {
    "id": "1",
    "name": "John Doe",
    "email": "john@example.com",
    "created_at": "2023-01-01 00:00:00"
  }
}
```

### Operation Types
- `I`: Insert
- `U`: Update  
- `D`: Delete

## Topic Naming

Topics are named using the following patterns:
- With `doris.topic.prefix`: `{prefix}.{database}.{table}`
- With explicit `doris.topic`: `{topic}`

## Usage Examples

### Single Table CDC
```json
{
  "name": "doris-single-table",
  "config": {
    "connector.class": "org.apache.doris.kafka.connector.source.DorisSourceConnector",
    "doris.host": "doris-fe.example.com",
    "doris.port": "9030",
    "doris.user": "admin",
    "doris.password": "password",
    "doris.database": "ecommerce",
    "doris.table": "orders",
    "doris.topic": "orders-cdc"
  }
}
```

### Multiple Tables CDC
```json
{
  "name": "doris-multiple-tables",
  "config": {
    "connector.class": "org.apache.doris.kafka.connector.source.DorisSourceConnector",
    "tasks.max": "3",
    "doris.host": "doris-fe.example.com",
    "doris.port": "9030",
    "doris.user": "admin",
    "doris.password": "password",
    "doris.databases": "ecommerce,inventory",
    "doris.tables": "orders,products,customers",
    "doris.topic.prefix": "doris-cdc"
  }
}
```

## Sink Connector Configuration

### Sink Basic Configuration

```json
{
  "name": "doris-sink",
  "config": {
    "connector.class": "org.apache.doris.kafka.connector.sink.DorisSinkConnector",
    "tasks.max": "2",
    "topics": "orders,refunds",
    "doris.urls": "fe-1:8030;fe-2:8030",
    "doris.query.port": "9030",
    "doris.http.port": "8040",
    "doris.user": "sink_user",
    "doris.password": "secret",
    "doris.database": "warehouse",
    "doris.topic2table.map": "{\"orders\":\"warehouse.orders\",\"refunds\":\"warehouse.refunds\"}",
    "buffer.count.records": "20000",
    "buffer.size.bytes": "52428800",
    "buffer.flush.time": "15",
    "delivery.guarantee": "AT_LEAST_ONCE",
    "converter.mode": "normal"
  }
}
```

### Sink Configuration Highlights

| Parameter | Description |
| --------- | ----------- |
| `doris.urls` | Doris FE HTTP endpoints (`host:port`, semicolon separated) |
| `doris.topic2table.map` | Mapping from Kafka topic to Doris table (JSON) |
| `buffer.count.records` / `buffer.size.bytes` / `buffer.flush.time` | Batch thresholds before flushing |
| `delivery.guarantee` | `AT_LEAST_ONCE` (default) or `EXACTLY_ONCE` (requires Doris 2.1+ & 2PC) |
| `load.model` | `STREAM_LOAD` or `COPY` |
| `converter.mode` | `normal` or `debezium_ingestion` |
| `enable.delete` | Whether to translate delete events |
| `sink.properties.*` | Pass-through Stream Load properties |

### Sink Usage Tips

1. Ensure the Doris user has Stream Load permissions on target tables.
2. When using exactly-once delivery, enable `enable.2pc=true` and configure Doris FE/BE accordingly.
3. For Debezium payloads, set `converter.mode=debezium_ingestion` and configure schema evolution mode.

## Monitoring

The connector provides metrics through Kafka Connect's monitoring endpoints:

- Number of records processed
- Polling latency
- Connection pool status
- Error rates

Sink-specific metrics include load success/failure counts, retry counts, buffer sizes, and Doris Stream Load latency.

## Limitations

1. **Delete Detection**: Current implementation primarily detects inserts. Updates and deletes require additional table setup (triggers, audit columns, etc.)
2. **Schema Evolution**: Schema changes require connector restart
3. **Performance**: High-frequency changes may require tuning of batch size and polling intervals

## Troubleshooting

### Common Issues

1. **Connection Errors**
   - Verify Doris FE host and port
   - Check network connectivity
   - Validate credentials

2. **No Data Flowing**
   - Check if CDC mode matches table structure
   - Verify timestamp/primary key columns exist
   - Check table permissions

3. **Performance Issues**
   - Increase `doris.batch.size`
   - Adjust `doris.poll.interval.ms`
   - Monitor connection pool metrics

### Logging

Enable debug logging for troubleshooting:
```bash
log4j.logger.org.apache.doris.kafka.connector=DEBUG
```

## Development

### Building

```bash
mvn clean compile
mvn test
mvn package
```

### Testing

```bash
mvn test
```

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## License

This project is licensed under the Apache License 2.0 - see the LICENSE file for details.

## Support

- Issues: [GitHub Issues](https://github.com/apache/doris-kafka-connector/issues)
- Community: [Apache Doris Slack](https://apachedoriscommunity.slack.com/)
- Documentation: [Apache Doris Website](https://doris.apache.org/)
