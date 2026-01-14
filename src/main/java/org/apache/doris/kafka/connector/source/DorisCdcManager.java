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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Manages CDC (Change Data Capture) operations for Doris tables
 */
public class DorisCdcManager {

    private static final Logger LOG = LoggerFactory.getLogger(DorisCdcManager.class);
    
    private final DorisSourceConnectorConfig config;
    private final DorisConnectionManager connectionManager;
    private String database;
    private String table;
    private Map<String, Object> lastOffset;
    private String primaryKeyColumn;
    private String timestampColumn;

    public DorisCdcManager(DorisSourceConnectorConfig config, DorisConnectionManager connectionManager) {
        this.config = config;
        this.connectionManager = connectionManager;
    }

    public void initialize(String database, String table, Map<String, Object> lastOffset) throws SQLException {
        this.database = database;
        this.table = table;
        this.lastOffset = new HashMap<>(lastOffset != null ? lastOffset : new HashMap<>());
        
        // Discover table metadata
        discoverTableMetadata();
        
        LOG.info("Initialized CDC manager for {}.{} with offset: {}", database, table, this.lastOffset);
    }

    private void discoverTableMetadata() throws SQLException {
        String query = String.format(
                "SELECT COLUMN_NAME, COLUMN_KEY, EXTRA FROM INFORMATION_SCHEMA.COLUMNS " +
                "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                database, table
        );

        try (Connection conn = connectionManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(query)) {
            
            stmt.setString(1, database);
            stmt.setString(2, table);
            
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    String columnName = rs.getString("COLUMN_NAME");
                    String columnKey = rs.getString("COLUMN_KEY");
                    String extra = rs.getString("EXTRA");
                    
                    // Find primary key column
                    if ("PRI".equals(columnKey)) {
                        primaryKeyColumn = columnName;
                    }
                    
                    // Find timestamp column (common patterns)
                    if ((columnName.toLowerCase().contains("time") || 
                         columnName.toLowerCase().contains("timestamp") ||
                         columnName.toLowerCase().contains("update") ||
                         columnName.toLowerCase().contains("create")) &&
                        (extra != null && extra.contains("on update"))) {
                        timestampColumn = columnName;
                    }
                }
            }
        }

        // Fallback timestamp column detection
        if (timestampColumn == null) {
            detectTimestampColumn();
        }

        LOG.info("Discovered metadata for {}.{} - Primary key: {}, Timestamp column: {}", 
                database, table, primaryKeyColumn, timestampColumn);
    }

    private void detectTimestampColumn() throws SQLException {
        String query = String.format(
                "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS " +
                "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? " +
                "AND DATA_TYPE IN ('timestamp', 'datetime') " +
                "ORDER BY ORDINAL_POSITION LIMIT 1",
                database, table
        );

        try (Connection conn = connectionManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(query)) {
            
            stmt.setString(1, database);
            stmt.setString(2, table);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    timestampColumn = rs.getString("COLUMN_NAME");
                }
            }
        }
    }

    public List<DorisChangeRecord> pollChanges() throws SQLException {
        List<DorisChangeRecord> records = new ArrayList<>();
        
        String mode = config.getMode();
        
        if ("timestamp".equals(mode)) {
            records.addAll(pollByTimestamp());
        } else if ("incremental".equals(mode)) {
            records.addAll(pollByIncremental());
        } else {
            throw new IllegalArgumentException("Unsupported CDC mode: " + mode);
        }
        
        return records;
    }

    private List<DorisChangeRecord> pollByTimestamp() throws SQLException {
        List<DorisChangeRecord> records = new ArrayList<>();
        
        if (timestampColumn == null) {
            LOG.warn("No timestamp column found for {}.{}. Skipping timestamp-based polling", database, table);
            return records;
        }

        String lastTimestampStr = (String) lastOffset.get("timestamp");
        Timestamp lastTimestamp = lastTimestampStr != null ? 
                Timestamp.valueOf(lastTimestampStr) : new Timestamp(0);

        String query = String.format(
                "SELECT *, '%s' as __op_type FROM %s.%s WHERE %s > ? ORDER BY %s ASC LIMIT ?",
                DorisChangeRecord.OperationType.INSERT.getCode(), // Default operation type
                database, table, timestampColumn, timestampColumn
        );

        try (Connection conn = connectionManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(query)) {
            
            stmt.setTimestamp(1, lastTimestamp);
            stmt.setInt(2, config.getBatchSize());
            
            try (ResultSet rs = stmt.executeQuery()) {
                Timestamp maxTimestamp = lastTimestamp;
                
                while (rs.next()) {
                    Map<String, Object> data = extractRowData(rs);
                    Timestamp currentTimestamp = rs.getTimestamp(timestampColumn);
                    
                    // Update max timestamp
                    if (currentTimestamp.after(maxTimestamp)) {
                        maxTimestamp = currentTimestamp;
                    }
                    
                    // Create offset
                    Map<String, Object> offset = new HashMap<>();
                    offset.put("timestamp", currentTimestamp.toString());
                    
                    // Create change record
                    DorisChangeRecord record = new DorisChangeRecord(
                            database, table,
                            DorisChangeRecord.OperationType.INSERT,
                            currentTimestamp.getTime(),
                            data,
                            offset
                    );
                    
                    records.add(record);
                }
                
                // Update last offset
                if (maxTimestamp.after(lastTimestamp)) {
                    lastOffset.put("timestamp", maxTimestamp.toString());
                }
            }
        }
        
        return records;
    }

    private List<DorisChangeRecord> pollByIncremental() throws SQLException {
        List<DorisChangeRecord> records = new ArrayList<>();
        
        if (primaryKeyColumn == null) {
            LOG.warn("No primary key column found for {}.{}. Skipping incremental polling", database, table);
            return records;
        }

        Object lastId = lastOffset.get(primaryKeyColumn);
        if (lastId == null) {
            lastId = 0; // Start from 0 for numeric keys
        }

        String query = String.format(
                "SELECT *, '%s' as __op_type FROM %s.%s WHERE %s > ? ORDER BY %s ASC LIMIT ?",
                DorisChangeRecord.OperationType.INSERT.getCode(),
                database, table, primaryKeyColumn, primaryKeyColumn
        );

        try (Connection conn = connectionManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(query)) {
            
            stmt.setObject(1, lastId);
            stmt.setInt(2, config.getBatchSize());
            
            try (ResultSet rs = stmt.executeQuery()) {
                Object maxId = lastId;
                
                while (rs.next()) {
                    Map<String, Object> data = extractRowData(rs);
                    Object currentId = rs.getObject(primaryKeyColumn);
                    
                    // Update max ID
                    if (compareIds(currentId, maxId) > 0) {
                        maxId = currentId;
                    }
                    
                    // Create offset
                    Map<String, Object> offset = new HashMap<>();
                    offset.put(primaryKeyColumn, currentId.toString());
                    
                    // Create change record
                    DorisChangeRecord record = new DorisChangeRecord(
                            database, table,
                            DorisChangeRecord.OperationType.INSERT,
                            System.currentTimeMillis(),
                            data,
                            offset
                    );
                    
                    records.add(record);
                }
                
                // Update last offset
                if (compareIds(maxId, lastId) > 0) {
                    lastOffset.put(primaryKeyColumn, maxId.toString());
                }
            }
        }
        
        return records;
    }

    private Map<String, Object> extractRowData(ResultSet rs) throws SQLException {
        Map<String, Object> data = new HashMap<>();
        
        // Get metadata to extract column names and types
        java.sql.ResultSetMetaData metaData = rs.getMetaData();
        int columnCount = metaData.getColumnCount();
        
        for (int i = 1; i <= columnCount; i++) {
            String columnName = metaData.getColumnName(i);
            
            // Skip internal columns
            if (columnName.startsWith("__")) {
                continue;
            }
            
            Object value = rs.getObject(i);
            if (value != null) {
                data.put(columnName, value.toString());
            } else {
                data.put(columnName, null);
            }
        }
        
        return data;
    }

    @SuppressWarnings("unchecked")
    private int compareIds(Object id1, Object id2) {
        if (id1 instanceof Comparable && id2 instanceof Comparable) {
            return ((Comparable<Object>) id1).compareTo(id2);
        }
        return id1.toString().compareTo(id2.toString());
    }
}
