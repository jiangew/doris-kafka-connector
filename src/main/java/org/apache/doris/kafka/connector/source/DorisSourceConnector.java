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
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * DorisSourceConnector is a Kafka Connect source connector for capturing
 * change data from Apache Doris tables and publishing to Kafka topics.
 */
public class DorisSourceConnector extends SourceConnector {

    private static final Logger LOG = LoggerFactory.getLogger(DorisSourceConnector.class);
    
    private Map<String, String> configProps;
    private DorisSourceConnectorConfig config;

    @Override
    public String version() {
        return "1.0.0-SNAPSHOT";
    }

    @Override
    public void start(Map<String, String> props) {
        LOG.info("Starting Doris Source Connector");
        this.configProps = props;
        this.config = new DorisSourceConnectorConfig(props);
        
        // Validate configuration
        config.validate();
        
        LOG.info("Doris Source Connector started successfully");
    }

    @Override
    public Class<? extends Task> taskClass() {
        return DorisSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        List<Map<String, String>> taskConfigs = new ArrayList<>();
        
        // For now, create one task per database/table combination
        // In a more sophisticated implementation, we might distribute tables across tasks
        List<String> databases = config.getDatabases();
        List<String> tables = config.getTables();
        
        if (databases.isEmpty() && tables.isEmpty()) {
            // If no specific databases/tables are configured, create a single task
            taskConfigs.add(configProps);
        } else {
            // Create tasks for each database/table combination
            for (String database : databases) {
                for (String table : tables) {
                    Map<String, String> taskConfig = new java.util.HashMap<>(configProps);
                    taskConfig.put(DorisSourceConnectorConfig.DATABASE_CONFIG, database);
                    taskConfig.put(DorisSourceConnectorConfig.TABLE_CONFIG, table);
                    taskConfigs.add(taskConfig);
                }
            }
        }
        
        LOG.info("Created {} task configurations", taskConfigs.size());
        return taskConfigs;
    }

    @Override
    public void stop() {
        LOG.info("Stopping Doris Source Connector");
    }

    @Override
    public ConfigDef config() {
        return DorisSourceConnectorConfig.conf();
    }
}
