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

import java.util.HashMap;
import java.util.Map;

/**
 * Represents a change record from Doris CDC
 */
public class DorisChangeRecord {

    public enum OperationType {
        INSERT("I"),
        UPDATE("U"),
        DELETE("D");

        private final String code;

        OperationType(String code) {
            this.code = code;
        }

        public String getCode() {
            return code;
        }

        public static OperationType fromCode(String code) {
            for (OperationType type : values()) {
                if (type.code.equals(code)) {
                    return type;
                }
            }
            throw new IllegalArgumentException("Unknown operation code: " + code);
        }
    }

    private final String database;
    private final String table;
    private final OperationType operationType;
    private final long operationTime;
    private final Map<String, Object> data;
    private final Map<String, Object> offset;

    public DorisChangeRecord(String database, String table, OperationType operationType, 
                           long operationTime, Map<String, Object> data, Map<String, Object> offset) {
        this.database = database;
        this.table = table;
        this.operationType = operationType;
        this.operationTime = operationTime;
        this.data = new HashMap<>(data);
        this.offset = new HashMap<>(offset);
    }

    // Getters
    public String getDatabase() { return database; }
    public String getTable() { return table; }
    public OperationType getOperationType() { return operationType; }
    public String getOperationTypeCode() { return operationType.getCode(); }
    public long getOperationTime() { return operationTime; }
    public Map<String, Object> getData() { return new HashMap<>(data); }
    public Map<String, Object> getOffset() { return new HashMap<>(offset); }

    @Override
    public String toString() {
        return "DorisChangeRecord{" +
                "database='" + database + '\'' +
                ", table='" + table + '\'' +
                ", operationType=" + operationType +
                ", operationTime=" + operationTime +
                ", data=" + data +
                ", offset=" + offset +
                '}';
    }
}
