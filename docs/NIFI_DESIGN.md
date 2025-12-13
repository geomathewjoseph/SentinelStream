# Apache NiFi Flow Design

## Table of Contents

- [Overview](#overview)
- [Processor Graph](#processor-graph)
- [Flow Configuration](#flow-configuration)
- [Routing Rules](#routing-rules)
- [Error Handling](#error-handling)
- [Performance Tuning](#performance-tuning)
- [Template Guide](#template-guide)

## Overview

The NiFi ingestion layer handles multi-source data collection, validation, transformation, and routing into the Kafka message backbone. It provides visual flow management, data provenance tracking, and robust error handling with automatic retries.

**Design Goals**:
1. Support diverse input sources (HTTP, MQTT, files, REST APIs)
2. Validate and enforce schema compliance
3. Normalize data to standard format
4. Route intelligently based on event type
5. Handle errors gracefully with DLQ (Dead Letter Queue)
6. Maintain high throughput with backpressure management

## Processor Graph

### High-Level Flow Diagram

```
┌───────────────────────────────────────────────────────────────┐
│                      INPUT SOURCES                            │
└───────────────────────────────────────────────────────────────┘
           │              │              │              │
           ▼              ▼              ▼              ▼
    ┌──────────┐  ┌───────────┐  ┌──────────┐  ┌──────────────┐
    │ListenHTTP│  │ConsumeMQTT│  │ GetFile  │  │ InvokeHTTP   │
    │  :8080   │  │mqtt/events│  │/data/logs│  │ REST APIs    │
    └─────┬────┘  └─────┬─────┘  └────┬─────┘  └──────┬───────┘
          │             │              │                │
          └─────────────┴──────────────┴────────────────┘
                                │
                                ▼
                    ┌───────────────────────┐
                    │   UpdateAttribute     │
                    │ (Add source metadata) │
                    └───────────┬───────────┘
                                │
                                ▼
                    ┌───────────────────────┐
                    │   ValidateRecord      │
                    │  (Schema validation)  │
                    └───────┬───────────────┘
                            │
                      Valid │ │ Invalid
                            │ │
                ┌───────────┘ └──────────┐
                │                        │
                ▼                        ▼
    ┌───────────────────────┐   ┌──────────────────┐
    │   RecordProcessor     │   │   RouteOnAttr    │
    │  (Parse & Enrich)     │   │  (Error Queue)   │
    └───────────┬───────────┘   └────────┬─────────┘
                │                         │
                ▼                         ▼
    ┌───────────────────────┐   ┌──────────────────┐
    │   JoltTransformJSON   │   │  PublishKafka    │
    │ (Normalize structure) │   │  (dlq-errors)    │
    └───────────┬───────────┘   └──────────────────┘
                │
                ▼
    ┌───────────────────────┐
    │   RouteOnAttribute    │
    │ (Event type routing)  │
    └───────┬───────────────┘
            │
            ├──────┬──────┬──────┬──────┬──────────┐
            ▼      ▼      ▼      ▼      ▼          ▼
         LOGIN  API    TRAFFIC ERROR  SENSOR   OTHER
         EVENT  EVENT   EVENT   EVENT  EVENT    EVENT
            │      │      │      │      │          │
            └──────┴──────┴──────┴──────┴──────────┘
                            │
                            ▼
                ┌───────────────────────┐
                │   PublishKafka_2_6    │
                │  Topic: raw-events    │
                │  Key: ${serviceName}  │
                └───────────────────────┘
```

### Detailed Processor Configuration

#### 1. HTTP Input Processor

**Processor**: `ListenHTTP`

**Configuration**:
```properties
Listening Port: 8080
Base Path: /api/events
Authorized DN Pattern: .*
HTTP Context Map: (empty)
Allowed Paths: /api/events.*
Return Code: 200
Multipart Request Max Size: 10 MB
```

**Purpose**: Receive JSON events via HTTP POST from applications

**Example Input**:
```bash
curl -X POST http://nifi-host:8080/api/events \
  -H "Content-Type: application/json" \
  -d '{
    "timestamp": "2024-12-03T20:30:15Z",
    "service": "auth-service",
    "eventType": "LOGIN_FAILURE",
    "userId": "user123",
    "reason": "invalid_password"
  }'
```

#### 2. MQTT Input Processor

**Processor**: `ConsumeMQTT`

**Configuration**:
```properties
Broker URI: tcp://mqtt-broker:1883
Client ID: nifi-consumer-${UUID()}
Topic Filter: events/#
QoS: 1 (At least once)
Max Queue Size: 10000
Session State: false
```

**Purpose**: Subscribe to MQTT topics for IoT sensor data

**Topic Structure**:
```
events/sensors/temperature
events/sensors/pressure
events/application/logs
```

#### 3. File Input Processor

**Processor**: `GetFile`

**Configuration**:
```properties
Input Directory: /data/incoming
File Filter: .*\.(json|csv|log)
Keep Source File: false
Minimum File Age: 5 sec
Polling Interval: 10 sec
Batch Size: 100
Recurse Subdirectories: true
```

**Purpose**: Poll directories for batch file ingestion

#### 4. REST API Polling Processor

**Processor**: `InvokeHTTP`

**Configuration**:
```properties
HTTP Method: GET
Remote URL: https://api.example.com/events?since=${lastTimestamp}
SSL Context Service: StandardSSLContextService
Connection Timeout: 30 sec
Read Timeout: 30 sec
Follow Redirects: true
Attributes to Send: (none)
Basic Authentication Username: ${api.username}
Basic Authentication Password: ${api.password}
```

**Scheduling**:
```properties
Run Schedule: 60 sec (every minute)
Concurrent Tasks: 1
```

**Purpose**: Pull events from external REST APIs periodically

#### 5. Metadata Enrichment

**Processor**: `UpdateAttribute`

**Configuration**:
```properties
source.method: ${source} (HTTP/MQTT/FILE/API)
ingestion.timestamp: ${now():format("yyyy-MM-dd'T'HH:mm:ss'Z'")}
nifi.version: 1.24.0
```

**Purpose**: Add ingestion metadata for tracking and debugging

#### 6. Schema Validation

**Processor**: `ValidateRecord`

**Configuration**:
```properties
Record Reader: JsonTreeReader
Record Writer: JsonRecordSetWriter
Schema Access Strategy: Use 'Schema Text' Property
Schema Text: (see below)
Schema Version: 1.0
Validation Strategy: All Records
Allow Extra Fields: false
Strict Type Checking: true
```

**Schema Definition** (Avro):
```json
{
  "type": "record",
  "name": "RawEvent",
  "namespace": "com.sentinelstream.events",
  "fields": [
    {"name": "timestamp", "type": "string"},
    {"name": "service", "type": ["null", "string"], "default": null},
    {"name": "eventType", "type": "string"},
    {"name": "severity", "type": ["null", "string"], "default": null},
    {"name": "userId", "type": ["null", "string"], "default": null},
    {"name": "metadata", "type": ["null", {"type": "map", "values": "string"}], "default": null}
  ]
}
```

**Purpose**: Ensure all events conform to expected schema before processing

**Relationships**:
- `valid` → Continue to transformation
- `invalid` → Route to error queue

#### 7. JSON Transformation

**Processor**: `JoltTransformJSON`

**Jolt Specification**:
```json
[
  {
    "operation": "shift",
    "spec": {
      "timestamp": "event.timestamp",
      "service": "event.serviceName",
      "eventType": "event.type",
      "severity": "event.severity",
      "userId": "context.userId",
      "metadata": "context.metadata",
      "@": "raw"
    }
  },
  {
    "operation": "default",
    "spec": {
      "event": {
        "version": "1.0",
        "severity": "INFO"
      },
      "ingestion": {
        "source": "${source.method}",
        "ingestedAt": "${ingestion.timestamp}"
      }
    }
  },
  {
    "operation": "remove",
    "spec": {
      "raw": ""
    }
  }
]
```

**Purpose**: Normalize to standard event structure

**Input**:
```json
{
  "timestamp": "2024-12-03T20:30:15Z",
  "service": "auth-service",
  "eventType": "LOGIN_FAILURE",
  "userId": "user123"
}
```

**Output**:
```json
{
  "event": {
    "timestamp": "2024-12-03T20:30:15Z",
    "serviceName": "auth-service",
    "type": "LOGIN_FAILURE",
    "severity": "INFO",
    "version": "1.0"
  },
  "context": {
    "userId": "user123"
  },
  "ingestion": {
    "source": "HTTP",
    "ingestedAt": "2024-12-03T20:30:16Z"
  }
}
```

#### 8. Event Type Routing

**Processor**: `RouteOnAttribute`

**Routing Strategy**: Route to Property name

**Properties**:
```properties
LOGIN_EVENT: ${event.type:equals('LOGIN_FAILURE'):or(${event.type:equals('LOGIN_SUCCESS')})}
API_EVENT: ${event.type:startsWith('API_')}
TRAFFIC_EVENT: ${event.type:equals('TRAFFIC_BURST')}
ERROR_EVENT: ${event.type:contains('ERROR')}
SENSOR_EVENT: ${event.serviceName:startsWith('sensor-')}
```

**Purpose**: Route events to appropriate downstream processing or enrichment

#### 9. Kafka Publisher

**Processor**: `PublishKafka_2_6`

**Configuration**:
```properties
Kafka Brokers: kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092
Topic Name: raw-events
Delivery Guarantee: Best Effort (At least once)
Use Transactions: false
Attributes to Send as Headers: source.method,ingestion.timestamp
Message Key Field: event.serviceName
Key Attribute Encoding: UTF-8
Partitioner Class: DefaultPartitioner
Compression Type: snappy
Max Request Size: 1 MB
Acknowledgement Wait Time: 5 sec
Max Metadata Wait Time: 30 sec
Request Timeout: 30 sec
```

**Security** (if Kafka auth enabled):
```properties
Security Protocol: SASL_SSL
SASL Mechanism: PLAIN
Username: ${kafka.username}
Password: ${kafka.password}
SSL Context Service: StandardSSLContextService
```

**Purpose**: Publish validated and transformed events to Kafka

## Routing Rules

### Event Classification Logic

```javascript
// Event type categorization
if (event.type matches 'LOGIN_*') {
  category = "AUTHENTICATION"
  priority = "HIGH"
}
else if (event.type matches 'API_*') {
  category = "API_MONITORING"
  priority = service.criticality // from lookup
}
else if (event.type matches 'ERROR_*' or event.severity == 'ERROR') {
  category = "APPLICATION_ERROR"
  priority = event.frequency > threshold ? "HIGH" : "MEDIUM"
}
else if (event.serviceName matches 'sensor-*') {
  category = "IOT_TELEMETRY"
  priority = "LOW"
}
else {
  category = "GENERAL"
  priority = "LOW"
}
```

### Dynamic Routing Table

Create a `LookupService` for dynamic routing:

**Controller Service**: `JSONRecordLookupService`

**Lookup File** (`routing-rules.json`):
```json
{
  "auth-service": {
    "criticality": "HIGH",
    "team": "security-team",
    "escalation": "slack-security"
  },
  "payment-service": {
    "criticality": "CRITICAL",
    "team": "payments-team",
    "escalation": "pagerduty"
  },
  "analytics-service": {
    "criticality": "MEDIUM",
    "team": "data-team",
    "escalation": "email"
  }
}
```

**LookupRecord Processor**:
```properties
Record Reader: JsonTreeReader
Record Writer: JsonRecordSetWriter
Lookup Service: JSONRecordLookupService
Lookup Key: /event/serviceName
Result RecordPath: /enrichment
```

## Error Handling

### Error Queue Strategy

```
┌────────────────────────────────────────────┐
│         Error Handling Flow                │
└────────────────────────────────────────────┘

Validation Failure
      │
      ▼
┌──────────────┐
│ RouteOnAttr  │
│ (Error Type) │
└──────┬───────┘
       │
       ├──────┬────────┬──────────────┐
       │      │        │              │
       ▼      ▼        ▼              ▼
   SCHEMA  PARSING  TIMEOUT      UNKNOWN
   ERROR   ERROR    ERROR         ERROR
       │      │        │              │
       └──────┴────────┴──────────────┘
                  │
                  ▼
       ┌──────────────────┐
       │  UpdateAttribute │
       │ (Add error info) │
       └────────┬─────────┘
                │
                ▼
       ┌──────────────────┐
       │   PutFile        │
       │ /errors/YYYYMMDD │
       └────────┬─────────┘
                │
                ▼
       ┌──────────────────┐
       │  PublishKafka    │
       │ Topic: dlq-errors│
       └──────────────────┘
```

### Error Metadata Enrichment

**Processor**: `UpdateAttribute` (on error path)

```properties
error.type: ${error.category}
error.timestamp: ${now():format("yyyy-MM-dd'T'HH:mm:ss'Z'")}
error.processor: ${processor.name}
error.message: ${error.message}
error.flowfile.uuid: ${uuid}
retry.count: ${retry.count:plus(1)}
retry.max: 3
```

### Retry Logic

**Processor**: `RouteOnAttribute` (before error queue)

**Condition**:
```properties
RETRY: ${retry.count:toNumber():lt(${retry.max:toNumber()})}
SEND_TO_DLQ: ${retry.count:toNumber():ge(${retry.max:toNumber()})}
```

**Retry Relationship**:
- Connect back to validation processor with `RETRY`
- Connect to DLQ Kafka publisher with `SEND_TO_DLQ`

**RetryFlowFile Processor**:
```properties
Retry Delay: ${retry.count:multiply(30)} sec (exponential backoff)
Maximum Retries: 3
```

### Dead Letter Queue Format

```json
{
  "originalEvent": {
    // Original FlowFile content
  },
  "error": {
    "type": "SCHEMA_VALIDATION_ERROR",
    "message": "Field 'timestamp' is required but missing",
    "processor": "ValidateRecord",
    "timestamp": "2024-12-03T20:30:20Z",
    "flowFileUuid": "abc123-def456-789"
  },
  "retry": {
    "attemptCount": 3,
    "lastAttemptAt": "2024-12-03T20:32:15Z"
  },
  "source": {
    "method": "HTTP",
    "ingestionTimestamp": "2024-12-03T20:30:16Z"
  }
}
```

## Performance Tuning

### Connection Backpressure

Configure queue backpressure thresholds for each connection:

```properties
Object Threshold: 10000 FlowFiles
Size Threshold: 1 GB
Backpressure Strategy: Pressure source processor
```

**Critical Connections** (high volume):
- Pre-Kafka publisher: 50,000 FlowFiles / 5 GB
- Validation → Transform: 20,000 FlowFiles / 2 GB

### Processor Scheduling

| Processor | Strategy | Concurrent Tasks | Run Duration |
|-----------|----------|-----------------|--------------|
| ListenHTTP | Timer | 2 | 0 ms (event-driven) |
| ConsumeMQTT | Timer | 1 | 0 ms (event-driven) |
| GetFile | Timer | 1 | 25 ms |
| ValidateRecord | Timer | 4 | 50 ms |
| JoltTransform | Timer | 6 | 25 ms |
| PublishKafka | Timer | 8 | 0 ms |

### Batch Processing

**PublishKafka Configuration**:
```properties
Messages Per FlowFile: 1
Batch Size: 100
Max Batch Size: 500
Batch Wait Time: 1 second
```

**Benefits**:
- Increased throughput via batching
- Reduced network overhead
- Lower CPU usage per event

### Resource Allocation

**NiFi JVM Settings** (`bootstrap.conf`):
```properties
java.arg.2=-Xms8g
java.arg.3=-Xmx8g
java.arg.14=-XX:+UseG1GC
java.arg.15=-XX:MaxGCPauseMillis=500
```

**NiFi Properties** (`nifi.properties`):
```properties
# Core settings
nifi.flowfile.repository.implementation=org.apache.nifi.controller.repository.WriteAheadFlowFileRepository
nifi.content.repository.implementation=org.apache.nifi.controller.repository.FileSystemRepository
nifi.provenance.repository.implementation=org.apache.nifi.provenance.WriteAheadProvenanceRepository

# Performance tuning
nifi.flowfile.repository.checkpoint.interval=30 sec
nifi.content.claim.max.appendable.size=1 MB
nifi.content.repository.archive.max.retention.period=7 days
nifi.content.repository.archive.max.usage.percentage=80%

# Queue settings
nifi.queue.swap.threshold=20000
nifi.swap.in.period=5 sec
nifi.swap.in.threads=2
```

## Template Guide

### Creating the Flow Template

1. **Design Flow** in NiFi UI
2. **Select Process Group**
3. **Download Template** (XML format)
4. **Version Control** via Git

### Template Structure

**File**: `nifi/templates/data-ingestion-flow.xml`

```xml
<?xml version="1.0" encoding="UTF-8"?>
<template encoding-version="1.3">
  <description>SentinelStream Multi-Source Data Ingestion Flow</description>
  <groupId>sentinel-ingestion</groupId>
  <name>SentinelStream-Ingestion-v1.0</name>
  <snippet>
    <processGroups>
      <id>pg-input-sources</id>
      <name>Input Sources</name>
      <processors>
        <!-- ListenHTTP processor -->
        <processor>
          <id>proc-listen-http</id>
          <name>HTTP Event Listener</name>
          <class>org.apache.nifi.processors.standard.ListenHTTP</class>
          <properties>
            <entry>
              <key>Listening Port</key>
              <value>8080</value>
            </entry>
            <entry>
              <key>Base Path</key>
              <value>/api/events</value>
            </entry>
          </properties>
        </processor>
        
        <!-- ConsumeMQTT processor -->
        <processor>
          <id>proc-mqtt-consumer</id>
          <name>MQTT Event Consumer</name>
          <class>org.apache.nifi.processors.mqtt.ConsumeMQTT</class>
          <properties>
            <entry>
              <key>Broker URI</key>
              <value>tcp://mqtt-broker:1883</value>
            </entry>
            <entry>
              <key>Topic Filter</key>
              <value>events/#</value>
            </entry>
          </properties>
        </processor>
        
        <!-- Additional processors... -->
      </processors>
      
      <connections>
        <connection>
          <id>conn-1</id>
          <sourceId>proc-listen-http</sourceId>
          <destinationId>proc-update-attribute</destinationId>
          <selectedRelationships>success</selectedRelationships>
        </connection>
        <!-- Additional connections... -->
      </connections>
    </processGroups>
  </snippet>
</template>
```

### Parameterization

Use NiFi **Parameter Contexts** for environment-specific values:

**Context**: `SentinelStream-Prod`

```json
{
  "kafka.brokers": "kafka-1:9092,kafka-2:9092,kafka-3:9092",
  "kafka.topic.raw": "raw-events",
  "kafka.topic.dlq": "dlq-errors",
  "mqtt.broker.uri": "tcp://mqtt.prod.internal:1883",
  "api.polling.url": "https://api.production.com/events",
  "input.directory": "/data/incoming/prod",
  "error.directory": "/data/errors/prod"
}
```

**Context**: `SentinelStream-Dev`

```json
{
  "kafka.brokers": "localhost:9092",
  "kafka.topic.raw": "raw-events-dev",
  "kafka.topic.dlq": "dlq-errors-dev",
  "mqtt.broker.uri": "tcp://localhost:1883",
  "api.polling.url": "http://localhost:3000/mock-events",
  "input.directory": "/data/incoming/dev",
  "error.directory": "/data/errors/dev"
}
```

### Deploying Template

**Via NiFi UI**:
1. Upload template via Templates menu
2. Drag template onto canvas
3. Configure Parameter Context
4. Start Process Group

**Via NiFi REST API**:
```bash
# Upload template
curl -X POST \
  http://nifi-host:8080/nifi-api/templates \
  -F template=@data-ingestion-flow.xml

# Instantiate template
curl -X POST \
  http://nifi-host:8080/nifi-api/process-groups/root/template-instance \
  -H "Content-Type: application/json" \
  -d '{
    "templateId": "template-id-from-upload",
    "originX": 100,
    "originY": 100
  }'
```

### Version Control with NiFi Registry

**Setup**:
```bash
# Start NiFi Registry
docker run -d -p 18080:18080 --name nifi-registry apache/nifi-registry:latest

# Configure in NiFi
# Settings → Registry Clients → Add Registry Client
```

**Versioning Workflow**:
1. **Initial Commit**: `Version → Start version control`
2. **Changes**: Make modifications to flow
3. **Commit**: `Version → Commit local changes`
4. **Deploy**: `Version → Change version` on target environment

**Git Integration**:
```bash
# NiFi Registry flow storage
cd /opt/nifi-registry/flow-storage
git init
git remote add origin https://github.com/yourorg/sentinelstream-flows.git
git add .
git commit -m "Initial flow version"
git push origin main
```

## Monitoring & Observability

### Data Provenance

NiFi tracks full lineage for each FlowFile:

**Query Examples**:
```
"Where did this event come from?"
→ Provenance: RECEIVE event from ListenHTTP at 20:30:15

"What happened to this event?"
→ Provenance: RECEIVE → MODIFY (validate) → MODIFY (transform) → SEND (Kafka)

"Why was this event dropped?"
→ Provenance: RECEIVE → DROP (validation failed: schema mismatch)
```

### Metrics Exposed

**Prometheus Metrics** (via `nifi-prometheus-reporting-task`):
```
nifi_flowfile_repository_size
nifi_content_repository_size
nifi_provenance_repository_size
nifi_processor_bytes_read
nifi_processor_bytes_written
nifi_processor_flowfiles_received
nifi_processor_flowfiles_sent
nifi_connection_queued_count
nifi_connection_queued_bytes
```

### Alerting Rules

```yaml
# Prometheus alerting rules
groups:
- name: nifi_alerts
  rules:
  - alert: NiFiBackpressure
    expr: nifi_connection_queued_count > 10000
    for: 5m
    labels:
      severity: warning
    annotations:
      summary: "NiFi queue backpressure detected"
      
  - alert: NiFiHighErrorRate
    expr: rate(nifi_errors_total[5m]) > 10
    for: 2m
    labels:
      severity: critical
    annotations:
      summary: "High error rate in NiFi flow"
```

## Best Practices

### 1. Process Group Organization
- Group related processors logically
- Name groups clearly (e.g., "HTTP Input", "MQTT Input", "Validation", "Kafka Output")
- Use labels and colors for visual clarity

### 2. Connection Queue Sizing
- Size queues based on expected traffic patterns
- Set appropriate backpressure thresholds
- Monitor queue depth regularly

### 3. Error Handling
- Always handle all processor relationships
- Implement retry logic for transient failures
- Send to DLQ after max retries exceeded
- Log errors with sufficient context

### 4. Performance
- Use concurrent tasks for CPU-bound processors
- Batch where possible to reduce overhead
- Monitor processor run durations
- Tune JVM garbage collection settings

### 5. Security
- Use SSL/TLS for external connections
- Implement authentication where supported
- Encrypt sensitive properties
- Restrict NiFi UI access with authentication

---

**Document Version**: 1.0  
**Last Updated**: December 3, 2024  
**Author**: SentinelStream Engineering Team
