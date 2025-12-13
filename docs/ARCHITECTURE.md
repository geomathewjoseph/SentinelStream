# SentinelStream: System Architecture

## Table of Contents

- [High-Level Architecture](#high-level-architecture)
- [Component Breakdown](#component-breakdown)
- [Data Lifecycle](#data-lifecycle)
- [Technology Justification](#technology-justification)
- [Integration Patterns](#integration-patterns)
- [Scaling Strategy](#scaling-strategy)
- [Fault Tolerance](#fault-tolerance)

## High-Level Architecture

```mermaid
graph TB
    subgraph "Data Sources"
        A1[Application Logs]
        A2[API Events]
        A3[MQTT Sensors]
        A4[CSV/JSON Files]
        A5[REST APIs]
    end
    
    subgraph "Ingestion Layer - Apache NiFi"
        B1[ConsumeHTTP]
        B2[ConsumeMQTT]
        B3[GetFile]
        B4[InvokeHTTP]
        B5[Schema Validator]
        B6[JSON Parser]
        B7[Routing Logic]
        B8[Error Queue]
        B9[PublishKafka]
    end
    
    subgraph "Message Backbone"
        C1[Kafka Topic: raw-events]
        C2[Kafka Topic: processed-events]
        C3[Kafka Topic: incidents]
    end
    
    subgraph "Stream Processing - Apache Flink"
        D1[Event Source]
        D2[Schema Parser]
        D3[Event Enrichment]
        D4[Windowing Aggregator]
        D5[Threshold Detector]
        D6[Statistical Detector]
        D7[CEP Pattern Matcher]
        D8[Incident Scorer]
        D9[Kafka Sink]
    end
    
    subgraph "Backend Platform - Spring Boot"
        E1[Kafka Consumer]
        E2[Incident Service]
        E3[Classification Engine]
        E4[Message Builder]
        E5[Notification Service]
        E6[REST Controllers]
    end
    
    subgraph "Storage Layer"
        F1[(PostgreSQL<br/>Incidents)]
        F2[(Redis<br/>Cache)]
    end
    
    subgraph "Notification Channels"
        G1[Slack]
        G2[Email]
        G3[SMS]
        G4[Webhooks]
    end
    
    subgraph "Monitoring Stack"
        H1[Prometheus]
        H2[Grafana]
    end
    
    A1 --> B1
    A2 --> B1
    A3 --> B2
    A4 --> B3
    A5 --> B4
    
    B1 --> B5
    B2 --> B5
    B3 --> B5
    B4 --> B5
    
    B5 --> B6
    B6 --> B7
    B7 --> B9
    B7 --> B8
    B9 --> C1
    
    C1 --> D1
    D1 --> D2
    D2 --> D3
    D3 --> D4
    D4 --> D5
    D4 --> D6
    D4 --> D7
    D5 --> D8
    D6 --> D8
    D7 --> D8
    D8 --> D9
    D9 --> C3
    
    C3 --> E1
    E1 --> E2
    E2 --> E3
    E3 --> E4
    E4 --> E5
    E5 --> G1
    E5 --> G2
    E5 --> G3
    E5 --> G4
    
    E2 --> F1
    E2 --> F2
    E6 --> E2
    
    E6 --> H1
    D8 --> H1
    H1 --> H2
```

## Component Breakdown

### 1. Data Ingestion Layer (Apache NiFi)

**Purpose**: Collect data from diverse sources, validate, normalize, and route to processing layer.

**Key Responsibilities**:
- Multi-protocol data ingestion (HTTP, MQTT, File, REST)
- Schema validation and enforcement
- Data transformation and standardization
- Intelligent routing based on event type
- Error handling with retry logic and dead-letter queues
- Backpressure management

**Processors Used**:
- `ConsumeHTTP` / `ListenHTTP`: Receive HTTP POST requests
- `ConsumeMQTT`: Subscribe to MQTT topics
- `GetFile` / `ListFile`: Poll file directories
- `InvokeHTTP`: Pull from REST APIs
- `ValidateRecord`: Schema validation
- `JoltTransformJSON`: JSON transformation
- `RouteOnAttribute`: Conditional routing
- `PublishKafka`: Send to Kafka topics

**Data Flow**:
```
Source → Validate → Transform → Route → Kafka/ErrorQueue
```

### 2. Stream Processing Layer (Apache Flink)

**Purpose**: Real-time anomaly detection, pattern matching, and incident generation.

**Key Responsibilities**:
- Continuous event stream processing
- Windowed aggregations (sliding/tumbling/session windows)
- Anomaly detection using multiple algorithms
- Complex Event Processing (CEP) for sequence detection
- Stateful computations with fault tolerance
- Exactly-once processing guarantees

**Core Components**:

#### a. Event Source & Parsing
```java
DataStream<RawEvent> source = env
    .addSource(new FlinkKafkaConsumer<>("raw-events", 
        new RawEventSchema(), kafkaProps))
    .name("Kafka Source");
```

#### b. Windowing Strategy
```java
// Sliding window: 5-minute window, 1-minute slide
stream.keyBy(event -> event.getServiceName())
    .window(SlidingEventTimeWindows.of(
        Time.minutes(5), Time.minutes(1)))
    .aggregate(new MetricsAggregator())
```

#### c. Anomaly Detectors

**Threshold Detector**:
- Simple threshold crossing (e.g., error rate > 5%)
- Configurable per metric type

**Statistical Detector**:
- Z-score analysis: `z = (x - μ) / σ`
- Detects values > 3 standard deviations
- Rolling statistics over time windows

**Spike Detector**:
- Rate-of-change detection
- Compares current vs. baseline (e.g., 3× increase)

**CEP Pattern Detector**:
```java
Pattern<Event, ?> loginFailurePattern = Pattern
    .<Event>begin("start")
    .where(evt -> evt.getType() == "LOGIN_FAILURE")
    .times(5).within(Time.minutes(2))
    .followedBy("repeated")
    .where(evt -> evt.getType() == "LOGIN_FAILURE")
    .times(10).within(Time.minutes(1));
```

#### d. State Management
- Uses Flink's managed keyed state
- RocksDB state backend for large state
- Checkpointing every 30 seconds
- Exactly-once semantics via two-phase commit

### 3. Backend Platform (Spring Boot)

**Purpose**: Orchestration, business logic, notifications, and API layer.

**Architecture**:

```
┌─────────────────────────────────────┐
│         REST Controllers            │
│  (Incidents, Alerts, Metrics, UI)   │
└──────────────┬──────────────────────┘
               │
┌──────────────▼──────────────────────┐
│         Service Layer               │
│  ┌────────────────────────────────┐ │
│  │   Incident Service             │ │
│  │   Classification Service       │ │
│  │   Notification Service         │ │
│  │   Kafka Consumer Service       │ │
│  └────────────────────────────────┘ │
└──────────────┬──────────────────────┘
               │
┌──────────────▼──────────────────────┐
│      Intelligence Engine            │
│  ┌────────────────────────────────┐ │
│  │   Severity Scorer              │ │
│  │   Rule Engine                  │ │
│  │   Message Builder              │ │
│  │   Recommendation Engine        │ │
│  └────────────────────────────────┘ │
└──────────────┬──────────────────────┘
               │
┌──────────────▼──────────────────────┐
│      Repository Layer               │
│  (JPA Repositories + Redis)         │
└─────────────────────────────────────┘
```

**Key Components**:

#### a. Kafka Consumer Service
```java
@KafkaListener(topics = "incidents", groupId = "sentinel-backend")
public void consumeIncident(IncidentEvent event) {
    // Classify incident
    // Build human message
    // Store in database
    // Send notifications
}
```

#### b. Intelligence Engine

**Severity Scoring**:
```
Score = (magnitude × 0.4) + (frequency × 0.3) + 
        (service_criticality × 0.2) + (historical_impact × 0.1)

Severity Levels:
  CRITICAL: score >= 8.0
  HIGH:     score >= 6.0
  MEDIUM:   score >= 4.0
  LOW:      score < 4.0
```

**Classification Rules**:
```yaml
rules:
  - pattern: "LOGIN_FAILURE + spike > 5x"
    category: "AUTHENTICATION_ATTACK"
    actions: ["Check auth service", "Review IP patterns"]
    
  - pattern: "API_LATENCY + p95 > threshold"
    category: "PERFORMANCE_DEGRADATION"
    actions: ["Check database", "Review slow queries"]
```

#### c. Message Builder
Converts technical data to human language:
```
Input:  {type: "spike", metric: "login_failures", 
         baseline: 15, current: 92, window: "2m"}

Output: "Login failures spiked 6× in the last 2 minutes 
         (from 15/min to 92/min). Possible authentication 
         service issue or brute-force attack."
```

### 4. Storage Layer

#### PostgreSQL Schema

```sql
-- Incidents table
CREATE TABLE incidents (
    id BIGSERIAL PRIMARY KEY,
    incident_id VARCHAR(50) UNIQUE NOT NULL,
    severity VARCHAR(20) NOT NULL,
    category VARCHAR(50) NOT NULL,
    title VARCHAR(255) NOT NULL,
    description TEXT,
    detected_at TIMESTAMP NOT NULL,
    resolved_at TIMESTAMP,
    status VARCHAR(20) NOT NULL,
    affected_service VARCHAR(100),
    metadata JSONB,
    created_at TIMESTAMP DEFAULT NOW()
);

-- Alerts table
CREATE TABLE alerts (
    id BIGSERIAL PRIMARY KEY,
    incident_id VARCHAR(50) REFERENCES incidents(incident_id),
    channel VARCHAR(50) NOT NULL,
    sent_at TIMESTAMP NOT NULL,
    status VARCHAR(20) NOT NULL,
    recipient VARCHAR(255)
);

-- Metrics table
CREATE TABLE metrics (
    id BIGSERIAL PRIMARY KEY,
    metric_name VARCHAR(100) NOT NULL,
    metric_value DOUBLE PRECISION NOT NULL,
    service VARCHAR(100),
    timestamp TIMESTAMP NOT NULL,
    tags JSONB
);

CREATE INDEX idx_incidents_status ON incidents(status);
CREATE INDEX idx_incidents_severity ON incidents(severity);
CREATE INDEX idx_incidents_detected_at ON incidents(detected_at DESC);
CREATE INDEX idx_metrics_timestamp ON metrics(timestamp DESC);
```

#### Redis Usage
```
Key Pattern                  Purpose                   TTL
-----------                  -------                   ---
metrics:{service}:{name}     Hot metrics cache        5 min
incident:recent:{id}         Recent incident cache    1 hour
stats:baseline:{service}     Baseline statistics      24 hours
```

### 5. Message Backbone (Apache Kafka)

**Topic Design**:

| Topic | Partitions | Retention | Purpose |
|-------|-----------|-----------|---------|
| `raw-events` | 12 | 24 hours | Unprocessed events from NiFi |
| `processed-events` | 12 | 7 days | Normalized events |
| `incidents` | 6 | 30 days | Detected incidents |
| `alerts` | 3 | 7 days | Triggered alerts |
| `dlq-errors` | 3 | 7 days | Dead-letter queue |

**Partitioning Strategy**:
- Key by `service_name` for event ordering per service
- Enables parallel processing while maintaining causality

## Data Lifecycle

### End-to-End Flow

```
1. EVENT GENERATION
   Application generates log entry or API event
   ↓
2. INGESTION (NiFi)
   - Receive via HTTP/MQTT/File
   - Validate against schema
   - Parse and normalize to standard format
   - Route to Kafka topic: raw-events
   ↓
3. STREAM PROCESSING (Flink)
   - Consume from raw-events
   - Parse and enrich with context
   - Apply windowing (5-min sliding, 1-min slide)
   - Run anomaly detectors in parallel:
     * Threshold check
     * Statistical analysis
     * Spike detection
     * CEP pattern matching
   - If anomaly detected:
     * Calculate severity score
     * Create incident event
     * Publish to Kafka topic: incidents
   ↓
4. INCIDENT PROCESSING (Spring Boot)
   - Consume from incidents topic
   - Classify incident category
   - Build human-readable message
   - Determine recommended actions
   - Store in PostgreSQL
   - Cache in Redis
   ↓
5. NOTIFICATION (Spring Boot)
   - Route to appropriate channels (Slack, Email, SMS)
   - Apply notification rules (de-duplication, throttling)
   - Send alerts
   - Track delivery status
   ↓
6. API ACCESS
   - REST APIs for querying incidents
   - Real-time metrics endpoints
   - WebSocket for live updates
```

### Event Schema Evolution

**Raw Event** (from sources):
```json
{
  "timestamp": "2024-12-03T20:30:15Z",
  "source": "auth-service",
  "eventType": "LOGIN_FAILURE",
  "userId": "user123",
  "ipAddress": "192.168.1.100",
  "metadata": {
    "reason": "invalid_password"
  }
}
```

**Processed Event** (post-Flink):
```json
{
  "timestamp": "2024-12-03T20:30:15Z",
  "source": "auth-service",
  "eventType": "LOGIN_FAILURE",
  "userId": "user123",
  "ipAddress": "192.168.1.100",
  "enriched": {
    "geoLocation": "Mumbai, India",
    "userAgent": "Mozilla/5.0...",
    "sessionId": "sess_abc123"
  },
  "processingTime": "2024-12-03T20:30:16Z"
}
```

**Incident Event** (anomaly detected):
```json
{
  "incidentId": "INC-2024-001234",
  "detectedAt": "2024-12-03T20:30:17Z",
  "anomalyType": "SPIKE",
  "metric": "login_failures",
  "service": "auth-service",
  "window": {
    "start": "2024-12-03T20:28:00Z",
    "end": "2024-12-03T20:30:00Z"
  },
  "statistics": {
    "baseline": 15.0,
    "current": 92.0,
    "percentageChange": 513.3,
    "zScore": 7.2
  },
  "rawScore": 8.5,
  "events": [/* sample events */]
}
```

**Final Alert** (human-readable):
```json
{
  "incidentId": "INC-2024-001234",
  "severity": "HIGH",
  "category": "AUTHENTICATION_FAILURE",
  "title": "🔴 Login Failure Spike Detected",
  "message": "Login failures spiked 6× in the last 2 minutes (from 15/min to 92/min) on auth-service. This could indicate a brute-force attack or authentication service issue.",
  "detectedAt": "2024-12-03T20:30:17Z",
  "affectedService": "auth-service",
  "metrics": {
    "baselineRate": 15,
    "currentRate": 92,
    "percentageIncrease": 513
  },
  "recommendedActions": [
    "1. Check authentication service health and error logs",
    "2. Review failed login attempts for IP patterns",
    "3. Consider implementing rate limiting if attack detected",
    "4. Monitor for continued spikes over next 10 minutes"
  ],
  "severity": "HIGH",
  "priority": 2,
  "assignTo": "security-team"
}
```

## Technology Justification

### Why Apache NiFi?

**Strengths**:
- ✅ Visual flow-based programming - easy to design and debug
- ✅ 300+ processors for diverse data sources and formats
- ✅ Built-in data provenance - track every event
- ✅ Backpressure handling - prevents overload
- ✅ REST API for automation
- ✅ No coding required for basic flows

**Use Case Fit**:
- Need to ingest from many different sources
- Schema validation before processing
- Error handling and retry logic
- Data routing and transformation

**Alternatives Considered**:
- **Apache Kafka Connect**: Less flexible for complex routing
- **Logstash**: Heavier resource footprint
- **Fluentd**: Less powerful for REST API integration

### Why Apache Flink?

**Strengths**:
- ✅ True stream processing (not micro-batching)
- ✅ Exactly-once semantics via checkpointing
- ✅ Powerful windowing and time semantics
- ✅ Native CEP library for pattern detection
- ✅ Stateful computations with RocksDB backend
- ✅ High throughput (millions of events/sec)
- ✅ Sub-second latency

**Use Case Fit**:
- Real-time anomaly detection requires low latency
- Need stateful operations (rolling averages, window aggregates)
- CEP for detecting complex incident patterns
- Exactly-once guarantees for critical alerts

**Alternatives Considered**:
- **Apache Spark Streaming**: Micro-batching introduces latency
- **Apache Storm**: Less mature state management
- **Kafka Streams**: Limited CEP capabilities

### Why Spring Boot?

**Strengths**:
- ✅ Rapid development with auto-configuration
- ✅ Rich ecosystem (Spring Data, Spring Security, Spring Kafka)
- ✅ Production-ready features (actuator, metrics, health checks)
- ✅ Easy REST API development
- ✅ Excellent integration with Kafka, PostgreSQL, Redis
- ✅ Strong community and enterprise support

**Use Case Fit**:
- Need robust REST APIs for incident management
- Notification orchestration across multiple channels
- Business logic for incident classification
- Integration layer across storage systems

**Alternatives Considered**:
- **Quarkus**: Newer, less mature ecosystem
- **Micronaut**: Smaller community
- **Plain Java**: Too much boilerplate

### Why Kafka?

**Strengths**:
- ✅ High throughput message streaming
- ✅ Durable storage with configurable retention
- ✅ Partitioning for scalability
- ✅ Native integration with Flink and Spring Boot
- ✅ Replay capability for recovery
- ✅ Industry standard for event streaming

**Use Case Fit**:
- Decoupling between NiFi, Flink, and Spring Boot
- Buffering during traffic spikes
- Event replay for testing and recovery
- Multiple consumers for same event stream

### Why PostgreSQL?

**Strengths**:
- ✅ ACID compliance for critical incident data
- ✅ JSONB for flexible schema
- ✅ Excellent indexing and query performance
- ✅ Time-series optimization (partitioning, BRIN indexes)
- ✅ Rich SQL capabilities

**Use Case Fit**:
- Persistent storage for incident history
- Complex queries for incident analysis
- JSONB for flexible metadata storage

**Alternatives Considered**:
- **MongoDB**: Less strong for time-series queries
- **Elasticsearch**: Optimized for search, not transactions
- **TimescaleDB**: Considered for metrics, PostgreSQL sufficient for MVP

## Integration Patterns

### NiFi → Kafka Integration

```
NiFi Flow:
  [Source Processor] 
    → [ValidateRecord] 
      → [TransformJSON] 
        → [PublishKafka_2_6]

Configuration:
  - Topic: raw-events
  - Key: ${serviceName}
  - Serialization: JSON
  - Delivery Guarantee: At-least-once
  - Compression: snappy
```

### Kafka ↔ Flink Integration

```java
// Source (Kafka → Flink)
FlinkKafkaConsumer<RawEvent> kafkaSource = 
    new FlinkKafkaConsumer<>(
        "raw-events",
        new RawEventDeserializationSchema(),
        kafkaProperties
    );
kafkaSource.setStartFromLatest();

// Sink (Flink → Kafka)
FlinkKafkaProducer<IncidentEvent> kafkaSink = 
    new FlinkKafkaProducer<>(
        "incidents",
        new IncidentEventSerializationSchema(),
        kafkaProperties,
        FlinkKafkaProducer.Semantic.EXACTLY_ONCE
    );
```

### Flink → Spring Boot Integration

```java
@Service
public class KafkaIncidentConsumer {
    
    @KafkaListener(
        topics = "incidents",
        groupId = "sentinel-backend",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeIncident(
        @Payload IncidentEvent incident,
        @Header(KafkaHeaders.RECEIVED_TIMESTAMP) Long timestamp
    ) {
        log.info("Received incident: {}", incident.getIncidentId());
        incidentService.processIncident(incident);
    }
}
```

## Scaling Strategy

### Horizontal Scaling

| Component | Scaling Method | Bottleneck Indicator |
|-----------|---------------|---------------------|
| **NiFi** | Add nodes to cluster | FlowFile queue depth > 10K |
| **Kafka** | Add brokers | Partition lag > 1 minute |
| **Flink** | Increase task parallelism | Backpressure or high checkpoint duration |
| **Spring Boot** | Add replicas | CPU > 70% or response time > 500ms |
| **PostgreSQL** | Read replicas | QPS > 5000 or slow queries |
| **Redis** | Redis Cluster | Memory > 80% or connection pool exhaustion |

### Flink Scaling Configuration

```yaml
# Parallelism configuration
taskmanager.numberOfTaskSlots: 4
parallelism.default: 8

# Memory configuration
taskmanager.memory.process.size: 4096m
taskmanager.memory.managed.fraction: 0.4

# State backend
state.backend: rocksdb
state.checkpoints.dir: s3://sentinelstream/checkpoints
```

### Auto-Scaling (Kubernetes)

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: backend-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: sentinel-backend
  minReplicas: 2
  maxReplicas: 10
  metrics:
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 70
  - type: Pods
    pods:
      metric:
        name: kafka_consumer_lag
      target:
        type: AverageValue
        averageValue: "1000"
```

## Fault Tolerance

### Failure Scenarios & Handling

#### 1. NiFi Node Failure
- **Detection**: ZooKeeper heartbeat timeout
- **Recovery**: Cluster redistributes FlowFiles automatically
- **Data Loss**: None (FlowFiles persisted to disk)
- **RTO**: < 30 seconds

#### 2. Kafka Broker Failure
- **Detection**: Controller detects broker down
- **Recovery**: Partition replicas elect new leader
- **Data Loss**: None (min 2 replicas, acks=all)
- **RTO**: < 10 seconds

#### 3. Flink TaskManager Failure
- **Detection**: JobManager heartbeat timeout
- **Recovery**: Restart from last successful checkpoint
- **Data Loss**: None (exactly-once semantics)
- **RTO**: < 60 seconds (checkpoint interval)

#### 4. Spring Boot Instance Failure
- **Detection**: Kubernetes liveness probe
- **Recovery**: Start new pod automatically
- **Data Loss**: In-flight requests may fail
- **RTO**: < 45 seconds (pod startup time)

#### 5. PostgreSQL Failure
- **Detection**: Connection pool exception
- **Recovery**: Failover to standby replica
- **Data Loss**: None (synchronous replication)
- **RTO**: < 2 minutes

#### 6. Redis Failure
- **Detection**: Connection timeout
- **Recovery**: Cache miss, read from PostgreSQL
- **Data Loss**: Hot cache data (non-critical)
- **RTO**: Immediate (degraded performance)

### Disaster Recovery

**Backup Strategy**:
```
Component       Backup Method           Frequency    Retention
---------       -------------           ---------    ---------
PostgreSQL      WAL archiving + pg_dump  Hourly       30 days
Kafka           Mirror Maker 2          Real-time    7 days
Flink State     S3 checkpoints          30 seconds   7 days
NiFi Config     Git repository          On change    Forever
```

**Recovery Procedures**:
1. **Database**: Restore from latest backup + replay WAL
2. **Flink**: Resume from latest checkpoint
3. **Kafka**: Switch to mirror cluster
4. **NiFi**: Redeploy from Git config

### Monitoring & Alerting

**Key Metrics**:
```
Metric                          Threshold        Alert Level
------                          ---------        -----------
Event processing lag            > 60 seconds     WARNING
Flink checkpoint duration       > 30 seconds     WARNING
Kafka consumer lag              > 5000 messages  CRITICAL
API response time P95           > 1 second       WARNING
Database connection pool        > 80% used       WARNING
Error rate                      > 1%             CRITICAL
```

**Health Checks**:
```yaml
Spring Boot Actuator:
  /actuator/health              Overall health
  /actuator/health/db           PostgreSQL connectivity
  /actuator/health/kafka        Kafka consumer status
  /actuator/health/redis        Redis connectivity
  /actuator/metrics             Prometheus metrics
  /actuator/prometheus          Prometheus scrape endpoint
```

## Performance Characteristics

**Throughput** (per node):
- NiFi: 50,000 events/sec
- Kafka: 500 MB/sec per broker
- Flink: 1M events/sec per TaskManager
- Spring Boot: 10,000 requests/sec
- PostgreSQL: 10,000 TPS

**Latency** (end-to-end):
- P50: 800ms
- P95: 1.5s
- P99: 3s

**Resource Requirements** (per component):
```
Component       CPU      Memory    Disk      Network
---------       ---      ------    ----      -------
NiFi Node       2 cores  4 GB      100 GB    1 Gbps
Kafka Broker    4 cores  8 GB      500 GB    10 Gbps
Flink TM        4 cores  8 GB      50 GB     10 Gbps
Spring Boot     2 cores  2 GB      10 GB     1 Gbps
PostgreSQL      8 cores  16 GB     1 TB      10 Gbps
Redis           2 cores  4 GB      10 GB     1 Gbps
```

---

**Document Version**: 1.0  
**Last Updated**: December 3, 2024  
**Author**: SentinelStream Architecture Team
