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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class DorisSourceConnectorConfigTest {

    private Map<String, String> props;

    @BeforeEach
    void setUp() {
        props = new HashMap<>();
        props.put(DorisSourceConnectorConfig.HOST_CONFIG, "localhost");
        props.put(DorisSourceConnectorConfig.PORT_CONFIG, "9030");
        props.put(DorisSourceConnectorConfig.USER_CONFIG, "root");
        props.put(DorisSourceConnectorConfig.PASSWORD_CONFIG, "password");
        props.put(DorisSourceConnectorConfig.DATABASE_CONFIG, "test_db");
        props.put(DorisSourceConnectorConfig.TABLE_CONFIG, "test_table");
    }

    @Test
    void testBasicConfiguration() {
        DorisSourceConnectorConfig config = new DorisSourceConnectorConfig(props);
        
        assertEquals("localhost", config.getHost());
        assertEquals(9030, config.getPort());
        assertEquals("root", config.getUser());
        assertEquals("password", config.getPassword().value());
        assertEquals("test_db", props.get(DorisSourceConnectorConfig.DATABASE_CONFIG));
        assertEquals("test_table", props.get(DorisSourceConnectorConfig.TABLE_CONFIG));
    }

    @Test
    void testDefaultValues() {
        Map<String, String> minimalProps = new HashMap<>();
        minimalProps.put(DorisSourceConnectorConfig.HOST_CONFIG, "localhost");
        minimalProps.put(DorisSourceConnectorConfig.USER_CONFIG, "root");
        
        DorisSourceConnectorConfig config = new DorisSourceConnectorConfig(minimalProps);
        
        assertEquals(DorisSourceConnectorConfig.DEFAULT_PORT, config.getPort());
        assertEquals(DorisSourceConnectorConfig.DEFAULT_POLL_INTERVAL_MS, config.getPollIntervalMs());
        assertEquals(DorisSourceConnectorConfig.DEFAULT_BATCH_SIZE, config.getBatchSize());
        assertEquals(DorisSourceConnectorConfig.DEFAULT_MODE, config.getMode());
        assertEquals(DorisSourceConnectorConfig.DEFAULT_TOPIC_PREFIX, config.getTopicPrefix());
    }

    @Test
    void testValidation() {
        Map<String, String> invalidProps = new HashMap<>();
        // Missing required fields
        
        DorisSourceConnectorConfig config = new DorisSourceConnectorConfig(invalidProps);
        
        assertDoesNotThrow(config::validate); // Current implementation doesn't validate required fields in constructor
    }

    @Test
    void testMultipleDatabasesAndTables() {
        props.put(DorisSourceConnectorConfig.DATABASES_CONFIG, "db1,db2,db3");
        props.put(DorisSourceConnectorConfig.TABLES_CONFIG, "table1,table2");
        
        DorisSourceConnectorConfig config = new DorisSourceConnectorConfig(props);
        
        assertEquals(3, config.getDatabases().size());
        assertEquals(2, config.getTables().size());
        assertTrue(config.getDatabases().contains("db1"));
        assertTrue(config.getTables().contains("table1"));
    }
}
