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

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Manages database connections to Doris using connection pooling
 */
public class DorisConnectionManager {

    private static final Logger LOG = LoggerFactory.getLogger(DorisConnectionManager.class);
    
    private final DorisSourceConnectorConfig config;
    private HikariDataSource dataSource;

    public DorisConnectionManager(DorisSourceConnectorConfig config) {
        this.config = config;
    }

    public void initialize() throws SQLException {
        LOG.info("Initializing Doris connection pool");
        
        HikariConfig hikariConfig = new HikariConfig();
        hikariConfig.setJdbcUrl(String.format("jdbc:mysql://%s:%d", config.getHost(), config.getPort()));
        hikariConfig.setUsername(config.getUser());
        hikariConfig.setPassword(config.getPassword().value());
        hikariConfig.setDriverClassName("com.mysql.cj.jdbc.Driver");
        
        // Connection pool settings
        hikariConfig.setMaximumPoolSize(10);
        hikariConfig.setMinimumIdle(2);
        hikariConfig.setConnectionTimeout(30000);
        hikariConfig.setIdleTimeout(600000);
        hikariConfig.setMaxLifetime(1800000);
        hikariConfig.setLeakDetectionThreshold(60000);
        
        // MySQL specific settings
        hikariConfig.addDataSourceProperty("useSSL", "false");
        hikariConfig.addDataSourceProperty("allowPublicKeyRetrieval", "true");
        hikariConfig.addDataSourceProperty("serverTimezone", "UTC");
        hikariConfig.addDataSourceProperty("rewriteBatchedStatements", "true");
        
        this.dataSource = new HikariDataSource(hikariConfig);
        
        // Test connection
        try (Connection connection = getConnection()) {
            if (!connection.isValid(5)) {
                throw new SQLException("Failed to establish valid connection to Doris");
            }
        }
        
        LOG.info("Doris connection pool initialized successfully");
    }

    public Connection getConnection() throws SQLException {
        if (dataSource == null) {
            throw new SQLException("Connection manager not initialized");
        }
        return dataSource.getConnection();
    }

    public void close() throws SQLException {
        if (dataSource != null) {
            LOG.info("Closing Doris connection pool");
            dataSource.close();
            dataSource = null;
        }
    }

    public boolean isInitialized() {
        return dataSource != null && !dataSource.isClosed();
    }
}
