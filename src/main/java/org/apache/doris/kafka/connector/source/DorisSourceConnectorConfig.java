/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.doris.kafka.connector.source;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Configuration class for Doris Source Connector
 */
public class DorisSourceConnectorConfig {

    // Connection Configuration
    public static final String HOST_CONFIG = "doris.host";
    private static final String HOST_DOC = "Doris FE host address";
    public static final String PORT_CONFIG = "doris.port";
    private static final String PORT_DOC = "Doris FE port number";
    public static final String USER_CONFIG = "doris.user";
    private static final String USER_DOC = "Doris username";
    public static final String PASSWORD_CONFIG = "doris.password";
    private static final String PASSWORD_DOC = "Doris password";

    // Table Configuration
    public static final String DATABASE_CONFIG = "doris.database";
    private static final String DATABASE_DOC = "Doris database name to capture changes from";
    public static final String TABLE_CONFIG = "doris.table";
    private static final String TABLE_DOC = "Doris table name to capture changes from";
    public static final String DATABASES_CONFIG = "doris.databases";
    private static final String DATABASES_DOC = "Comma-separated list of Doris databases to capture changes from";
    public static final String TABLES_CONFIG = "doris.tables";
    private static final String TABLES_DOC = "Comma-separated list of Doris tables to capture changes from";

    // CDC Configuration
    public static final String POLL_INTERVAL_MS_CONFIG = "doris.poll.interval.ms";
    private static final String POLL_INTERVAL_MS_DOC = "Interval in milliseconds between polling for changes";
    public static final String BATCH_SIZE_CONFIG = "doris.batch.size";
    private static final String BATCH_SIZE_DOC = "Maximum number of records to fetch in a single batch";
    public static final String MODE_CONFIG = "doris.mode";
    private static final String MODE_DOC = "CDC mode: 'timestamp' (poll by timestamp) or 'incremental' (poll by primary key)";

    // Topic Configuration
    public static final String TOPIC_PREFIX_CONFIG = "doris.topic.prefix";
    private static final String TOPIC_PREFIX_DOC = "Prefix for Kafka topics. Topics will be named as prefix.database.table";
    public static final String TOPIC_CONFIG = "doris.topic";
    private static final String TOPIC_DOC = "Kafka topic name (overrides topic prefix pattern)";

    // Default Values
    public static final String DEFAULT_HOST = "localhost";
    public static final int DEFAULT_PORT = 9030;
    public static final String DEFAULT_USER = "root";
    public static final String DEFAULT_PASSWORD = "";
    public static final int DEFAULT_POLL_INTERVAL_MS = 5000;
    public static final int DEFAULT_BATCH_SIZE = 1000;
    public static final String DEFAULT_MODE = "timestamp";
    public static final String DEFAULT_TOPIC_PREFIX = "doris-cdc";

    private final Map<String, String> props;
    private final String host;
    private final int port;
    private final String user;
    private final Password password;
    private final List<String> databases;
    private final List<String> tables;
    private final long pollIntervalMs;
    private final int batchSize;
    private final String mode;
    private final String topicPrefix;
    private final String topic;

    public DorisSourceConnectorConfig(Map<String, String> props) {
        this.props = props;
        this.host = props.getOrDefault(HOST_CONFIG, DEFAULT_HOST);
        this.port = Integer.parseInt(props.getOrDefault(PORT_CONFIG, String.valueOf(DEFAULT_PORT)));
        this.user = props.getOrDefault(USER_CONFIG, DEFAULT_USER);
        this.password = new Password(props.getOrDefault(PASSWORD_CONFIG, DEFAULT_PASSWORD));
        this.pollIntervalMs = Long.parseLong(props.getOrDefault(POLL_INTERVAL_MS_CONFIG, String.valueOf(DEFAULT_POLL_INTERVAL_MS)));
        this.batchSize = Integer.parseInt(props.getOrDefault(BATCH_SIZE_CONFIG, String.valueOf(DEFAULT_BATCH_SIZE)));
        this.mode = props.getOrDefault(MODE_CONFIG, DEFAULT_MODE);
        this.topicPrefix = props.getOrDefault(TOPIC_PREFIX_CONFIG, DEFAULT_TOPIC_PREFIX);
        this.topic = props.get(TOPIC_CONFIG);

        // Parse databases and tables
        String databasesStr = props.get(DATABASES_CONFIG);
        if (databasesStr != null && !databasesStr.trim().isEmpty()) {
            this.databases = Arrays.stream(databasesStr.split(","))
                    .map(String::trim)
                    .filter(s -> !s.isEmpty())
                    .collect(Collectors.toList());
        } else {
            this.databases = Collections.emptyList();
        }

        String tablesStr = props.get(TABLES_CONFIG);
        if (tablesStr != null && !tablesStr.trim().isEmpty()) {
            this.tables = Arrays.stream(tablesStr.split(","))
                    .map(String::trim)
                    .filter(s -> !s.isEmpty())
                    .collect(Collectors.toList());
        } else {
            this.tables = Collections.emptyList();
        }
    }

    public void validate() {
        if (host == null || host.trim().isEmpty()) {
            throw new ConfigException("Doris host must be specified");
        }
        if (port <= 0 || port > 65535) {
            throw new ConfigException("Doris port must be between 1 and 65535");
        }
        if (user == null || user.trim().isEmpty()) {
            throw new ConfigException("Doris user must be specified");
        }
        if (pollIntervalMs <= 0) {
            throw new ConfigException("Poll interval must be positive");
        }
        if (batchSize <= 0) {
            throw new ConfigException("Batch size must be positive");
        }
        if (!"timestamp".equals(mode) && !"incremental".equals(mode)) {
            throw new ConfigException("Mode must be either 'timestamp' or 'incremental'");
        }
    }

    public static ConfigDef conf() {
        return new ConfigDef()
                .define(HOST_CONFIG, ConfigDef.Type.STRING, DEFAULT_HOST, ConfigDef.Importance.HIGH, HOST_DOC)
                .define(PORT_CONFIG, ConfigDef.Type.INT, DEFAULT_PORT, ConfigDef.Importance.HIGH, PORT_DOC)
                .define(USER_CONFIG, ConfigDef.Type.STRING, DEFAULT_USER, ConfigDef.Importance.HIGH, USER_DOC)
                .define(PASSWORD_CONFIG, ConfigDef.Type.PASSWORD, DEFAULT_PASSWORD, ConfigDef.Importance.HIGH, PASSWORD_DOC)
                .define(DATABASE_CONFIG, ConfigDef.Type.STRING, null, ConfigDef.Importance.HIGH, DATABASE_DOC)
                .define(TABLE_CONFIG, ConfigDef.Type.STRING, null, ConfigDef.Importance.HIGH, TABLE_DOC)
                .define(DATABASES_CONFIG, ConfigDef.Type.LIST, null, ConfigDef.Importance.MEDIUM, DATABASES_DOC)
                .define(TABLES_CONFIG, ConfigDef.Type.LIST, null, ConfigDef.Importance.MEDIUM, TABLES_DOC)
                .define(POLL_INTERVAL_MS_CONFIG, ConfigDef.Type.LONG, DEFAULT_POLL_INTERVAL_MS, ConfigDef.Importance.MEDIUM, POLL_INTERVAL_MS_DOC)
                .define(BATCH_SIZE_CONFIG, ConfigDef.Type.INT, DEFAULT_BATCH_SIZE, ConfigDef.Importance.MEDIUM, BATCH_SIZE_DOC)
                .define(MODE_CONFIG, ConfigDef.Type.STRING, DEFAULT_MODE, ConfigDef.Importance.MEDIUM, MODE_DOC)
                .define(TOPIC_PREFIX_CONFIG, ConfigDef.Type.STRING, DEFAULT_TOPIC_PREFIX, ConfigDef.Importance.MEDIUM, TOPIC_PREFIX_DOC)
                .define(TOPIC_CONFIG, ConfigDef.Type.STRING, null, ConfigDef.Importance.MEDIUM, TOPIC_DOC);
    }

    // Getters
    public String getHost() { return host; }
    public int getPort() { return port; }
    public String getUser() { return user; }
    public Password getPassword() { return password; }
    public List<String> getDatabases() { return databases; }
    public List<String> getTables() { return tables; }
    public long getPollIntervalMs() { return pollIntervalMs; }
    public int getBatchSize() { return batchSize; }
    public String getMode() { return mode; }
    public String getTopicPrefix() { return topicPrefix; }
    public String getTopic() { return topic; }
    public Map<String, String> getOriginalProps() { return props; }
}
