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

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.sql.SQLException;

/**
 * DorisSourceTask is responsible for pulling change data from Doris tables
 * and converting them into SourceRecord objects for Kafka Connect.
 */
public class DorisSourceTask extends SourceTask {

    private static final Logger LOG = LoggerFactory.getLogger(DorisSourceTask.class);
    
    private DorisSourceConnectorConfig config;
    private DorisConnectionManager connectionManager;
    private DorisCdcManager cdcManager;
    private Map<String, Object> sourcePartition;
    private Map<String, Object> currentOffset;

    @Override
    public String version() {
        return "1.0.0-SNAPSHOT";
    }

    @Override
    public void start(Map<String, String> props) {
        LOG.info("Starting Doris Source Task");
        
        this.config = new DorisSourceConnectorConfig(props);
        this.connectionManager = new DorisConnectionManager(config);
        this.cdcManager = new DorisCdcManager(config, connectionManager);
        
        // Initialize source partition (database.table)
        String database = props.get(DorisSourceConnectorConfig.DATABASE_CONFIG);
        String table = props.get(DorisSourceConnectorConfig.TABLE_CONFIG);
        this.sourcePartition = new HashMap<>();
        this.sourcePartition.put("database", database);
        this.sourcePartition.put("table", table);
        
        // Initialize offset from context
        this.currentOffset = context.offsetStorageReader().offset(sourcePartition);
        if (currentOffset == null) {
            currentOffset = new HashMap<>();
            LOG.info("No existing offset found, starting from beginning");
        } else {
            LOG.info("Resuming from offset: {}", currentOffset);
        }
        
        try {
            connectionManager.initialize();
            cdcManager.initialize(database, table, currentOffset);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to initialize Doris connection", e);
        }
        
        LOG.info("Doris Source Task started successfully");
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        try {
            List<DorisChangeRecord> changeRecords = cdcManager.pollChanges();
            
            if (changeRecords.isEmpty()) {
                // No changes, sleep for a bit
                Thread.sleep(config.getPollIntervalMs());
                return null;
            }
            
            List<SourceRecord> sourceRecords = new ArrayList<>();
            
            for (DorisChangeRecord changeRecord : changeRecords) {
                SourceRecord sourceRecord = convertToSourceRecord(changeRecord);
                sourceRecords.add(sourceRecord);
                
                // Update offset
                currentOffset = changeRecord.getOffset();
            }
            
            LOG.debug("Polled {} change records from Doris", sourceRecords.size());
            return sourceRecords;
            
        } catch (SQLException e) {
            LOG.error("Error polling changes from Doris", e);
            // Sleep to avoid tight error loops
            Thread.sleep(config.getPollIntervalMs());
            return null;
        }
    }

    @Override
    public void stop() {
        LOG.info("Stopping Doris Source Task");
        
        try {
            if (connectionManager != null) {
                connectionManager.close();
            }
        } catch (SQLException e) {
            LOG.error("Error closing Doris connection", e);
        }
        
        LOG.info("Doris Source Task stopped");
    }

    private SourceRecord convertToSourceRecord(DorisChangeRecord changeRecord) {
        // Determine topic name
        String topic = determineTopicName(changeRecord);
        
        // Create schema for the change record
        Schema schema = createSchema(changeRecord);
        
        // Create value struct
        Struct value = new Struct(schema);
        value.put("op_type", changeRecord.getOperationType());
        value.put("op_time", changeRecord.getOperationTime());
        value.put("database", changeRecord.getDatabase());
        value.put("table", changeRecord.getTable());
        value.put("data", changeRecord.getData());
        
        return new SourceRecord(
                sourcePartition,
                changeRecord.getOffset(),
                topic,
                null, // key schema
                null, // key
                schema,
                value
        );
    }

    private String determineTopicName(DorisChangeRecord changeRecord) {
        // If explicit topic is configured, use it
        if (config.getTopic() != null) {
            return config.getTopic();
        }
        
        // Otherwise use topic prefix pattern
        return String.format("%s.%s.%s", 
                config.getTopicPrefix(), 
                changeRecord.getDatabase(), 
                changeRecord.getTable());
    }

    private Schema createSchema(DorisChangeRecord changeRecord) {
        return SchemaBuilder.struct()
                .name("org.apache.doris.kafka.connector.source.ChangeRecord")
                .field("op_type", Schema.STRING_SCHEMA)
                .field("op_time", Schema.INT64_SCHEMA)
                .field("database", Schema.STRING_SCHEMA)
                .field("table", Schema.STRING_SCHEMA)
                .field("data", SchemaBuilder.map(Schema.STRING_SCHEMA, Schema.STRING_SCHEMA).build())
                .build();
    }
}
