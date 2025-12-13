# SentinelStream: Deployment Guide

## Table of Contents

- [Prerequisites](#prerequisites)
- [Local Development Setup](#local-development-setup)
- [Docker Compose Deployment](#docker-compose-deployment)
- [Kubernetes Production Deployment](#kubernetes-production-deployment)
- [Configuration](#configuration)
- [Monitoring](#monitoring)
- [Troubleshooting](#troubleshooting)

## Prerequisites

### Required Software

- **Java 17+** - For building Flink and Spring Boot applications
- **Maven 3.9+** - Build tool
- **Docker 24+** and **Docker Compose 2.20+** - Container runtime
- **   Kubernetes 1.28+** (for production) - Container orchestration
- **kubectl** - Kubernetes CLI
- **Git** - Version control

### System Requirements

**Minimum (Development)**:
- CPU: 4 cores
- RAM: 8 GB
- Disk: 50 GB

**Recommended (Production)**:
- CPU: 16+ cores
- RAM: 32+ GB
- Disk: 500+ GB SSD
- Network: 10 Gbps

## Local Development Setup

### 1. Clone Repository

```bash
git clone https://github.com/yourorg/sentinelstream.git
cd sentinelstream
```

### 2. Build Flink Processor

```bash
cd flink-processor
mvn clean package
cd ..
```

**Output**: `flink-processor/target/flink-processor-1.0.0.jar`

### 3. Build Spring Boot Backend

```bash
cd backend
mvn clean package
cd ..
```

**Output**: `backend/target/backend-1.0.0.jar`

### 4. Start Infrastructure with Docker Compose

```bash
docker-compose up -d
```

**Services Started**:
- Kafka + Zookeeper
- PostgreSQL
- Redis
- Apache NiFi
- Flink JobManager + TaskManager
- Prometheus
- Grafana

### 5. Verify Services

```bash
# Check all containers are running
docker-compose ps

# View logs
docker-compose logs -f

# Access UIs
# NiFi: http://localhost:8080/nifi (admin / sentinelstream123)
# Flink Dashboard: http://localhost:8081
# Grafana: http://localhost:3000 (admin / sentinelstream)
# Prometheus: http://localhost:9090
```

### 6. Deploy Flink Job

```bash
# Submit Flink job
docker cp flink-processor/target/flink-processor-1.0.0.jar flink-jobmanager:/opt/flink/usrlib/

docker exec -it flink-jobmanager flink run \
  -c com.sentinelstream.flink.FlinkIncidentDetectionJob \
  /opt/flink/usrlib/flink-processor-1.0.0.jar
```

### 7. Start Spring Boot Backend

```bash
cd backend
mvn spring-boot:run
```

Or run the JAR:

```bash
java -jar backend/target/backend-1.0.0.jar
```

**Backend API**: http://localhost:8090

### 8. Configure NiFi Flow

1. Access NiFi UI: http://localhost:8080/nifi
2. Login: `admin` / `sentinelstream123`
3. Upload template: `nifi/templates/data-ingestion-flow.xml`
4. Start process group

### 9. Send Test Events

```bash
# Test event via HTTP
curl -X POST http://localhost:8080/nifi-api/process-groups/{id}/process-event \
  -H "Content-Type: application/json" \
  -d '{
    "timestamp": "2024-12-03T20:30:15Z",
    "serviceName": "auth-service",
    "eventType": "LOGIN_FAILURE",
    "userId": "test-user",
    "metrics": {
      "attempt_count": 5
    }
  }'
```

## Docker Compose Deployment

### Production Configuration

Create `docker-compose.prod.yml`:

```yaml
version: '3.8'

services:
  kafka:
    environment:
      KAFKA_HEAP_OPTS: "-Xms4g -Xmx4g"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
    deploy:
      resources:
        limits:
          cpus: '4'
          memory: 8G

  flink-jobmanager:
    environment:
      - |
        FLINK_PROPERTIES=
        jobmanager.memory.process.size: 4096m
        state.backend: rocksdb
        state.checkpoints.dir: s3://sentinelstream/checkpoints

  flink-taskmanager:
    environment:
      - |
        FLINK_PROPERTIES=
        taskmanager.memory.process.size: 8192m
        taskmanager.numberOfTaskSlots: 8
    deploy:
      replicas: 3
      resources:
        limits:
          cpus: '8'
          memory: 16G

  postgresql:
    environment:
      POSTGRES_PASSWORD: ${DB_PASSWORD}
    volumes:
      - /data/postgresql:/var/lib/postgresql/data
    deploy:
      resources:
        limits:
          cpus: '4'
          memory: 16G

  backend:
    environment:
      SPRING_PROFILES_ACTIVE: prod
      DB_PASSWORD: ${DB_PASSWORD}
      KAFKA_BROKERS: kafka:29092
      REDIS_HOST: redis
    deploy:
      replicas: 3
      resources:
        limits:
          cpus: '2'
          memory: 4G
```

### Start Production Stack

```bash
export DB_PASSWORD=your_secure_password
docker-compose -f docker-compose.yml -f docker-compose.prod.yml up -d
```

## Kubernetes Production Deployment

### 1. Create Namespace

```bash
kubectl create namespace sentinelstream
```

### 2. Deploy Kafka (using Strimzi Operator)

```bash
# Install Strimzi Operator
kubectl create -f 'https://strimzi.io/install/latest?namespace=sentinelstream' -n sentinelstream

# Apply Kafka cluster
kubectl apply -f kubernetes/kafka-cluster.yaml -n sentinelstream
```

**kafka-cluster.yaml**:
```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: Kafka
metadata:
  name: sentinel-kafka
spec:
  kafka:
    version: 3.6.0
    replicas: 3
    listeners:
      - name: plain
        port: 9092
        type: internal
        tls: false
    config:
      offsets.topic.replication.factor: 3
      transaction.state.log.replication.factor: 3
      transaction.state.log.min.isr: 2
    storage:
      type: persistent-claim
      size: 500Gi
      class: fast-ssd
  zookeeper:
    replicas: 3
    storage:
      type: persistent-claim
      size: 100Gi
      class: fast-ssd
```

### 3. Deploy PostgreSQL

```bash
kubectl apply -f kubernetes/postgresql-deployment.yaml -n sentinelstream
```

### 4. Deploy Redis

```bash
kubectl apply -f kubernetes/redis-deployment.yaml -n sentinelstream
```

### 5. Deploy Flink Cluster

```bash
kubectl apply -f kubernetes/flink-jobmanager-deployment.yaml -n sentinelstream
kubectl apply -f kubernetes/flink-taskmanager-deployment.yaml -n sentinelstream
```

### 6. Deploy Spring Boot Backend

```bash
kubectl apply -f kubernetes/backend-deployment.yaml -n sentinelstream
```

### 7. Expose Services

```bash
kubectl apply -f kubernetes/ingress.yaml -n sentinelstream
```

### 8. Verify Deployment

```bash
# Check all pods
kubectl get pods -n sentinelstream

# Check services
kubectl get svc -n sentinelstream

# View logs
kubectl logs -f deployment/backend -n sentinelstream

# Port-forward for testing
kubectl port-forward svc/backend 8090:8090 -n sentinelstream
```

## Configuration

### Environment Variables

**Flink Job**:
```bash
KAFKA_BROKERS=kafka:9092
KAFKA_SOURCE_TOPIC=raw-events
KAFKA_SINK_TOPIC=incidents
KAFKA_GROUP_ID=flink-detector
CHECKPOINT_PATH=s3://sentinelstream/checkpoints
```

**Spring Boot Backend**:
```bash
DB_HOST=postgresql
DB_PORT=5432
DB_NAME=sentinelstream
DB_USER=postgres
DB_PASSWORD=<secure-password>
REDIS_HOST=redis
REDIS_PORT=6379
KAFKA_BROKERS=kafka:9092
SLACK_WEBHOOK_URL=https://hooks.slack.com/services/YOUR/WEBHOOK/URL
```

### Secrets Management (Kubernetes)

```bash
# Create secrets
kubectl create secret generic db-credentials \
  --from-literal=username=postgres \
  --from-literal=password=<secure-password> \
  -n sentinelstream

kubectl create secret generic kafka-credentials \
  --from-literal=username=kafka-user \
  --from-literal=password=<kafka-password> \
  -n sentinelstream

kubectl create secret generic slack-webhook \
  --from-literal=url=<slack-webhook-url> \
  -n sentinelstream
```

## Monitoring

### Prometheus Scraping

**prometheus.yml**:
```yaml
global:
  scrape_interval: 15s
  evaluation_interval: 15s

scrape_configs:
  - job_name: 'flink-jobmanager'
    static_configs:
      - targets: ['flink-jobmanager:9249']

  - job_name: 'flink-taskmanager'
    static_configs:
      - targets: ['flink-taskmanager:9249']

  - job_name: 'spring-backend'
    metrics_path: '/actuator/prometheus'
    static_configs:
      - targets: ['backend:8090']

  - job_name: 'kafka'
    static_configs:
      - targets: ['kafka:9101']
```

### Grafana Dashboards

1. Access Grafana: http://localhost:3000
2. Login: `admin` / `sentinelstream`
3. Import dashboards from `monitoring/grafana-dashboards/`

**Available Dashboards**:
- Flink Job Metrics
- Kafka Broker Metrics
- Spring Boot Application Metrics
- Incident Detection Overview

### Alerting Rules

**prometheus-alerts.yml**:
```yaml
groups:
- name: sentinelstream_alerts
  rules:
  - alert: FlinkJobDown
    expr: up{job="flink-jobmanager"} == 0
    for: 1m
    labels:
      severity: critical
    annotations:
      summary: "Flink job is down"

  - alert: HighIncidentRate
    expr: rate(incidents_detected_total[5m]) > 100
    for: 2m
    labels:
      severity: warning
    annotations:
      summary: "High incident detection rate"

  - alert: KafkaLag
    expr: kafka_consumer_lag > 5000
    for: 5m
    labels:
      severity: warning
    annotations:
      summary: "Kafka consumer lag is high"
```

## Troubleshooting

### Common Issues

#### Flink Job Fails to Start

**Symptoms**: Job state shows FAILED

**Resolution**:
```bash
# Check Flink logs
docker logs flink-jobmanager
docker logs flink-taskmanager

# Verify Kafka connectivity
docker exec -it flink-jobmanager nc -zv kafka 9092

# Check checkpoint directory
docker exec -it flink-jobmanager ls -la /tmp/flink-checkpoints
```

#### Kafka Connection Refused

**Symptoms**: `Connection refused` errors

**Resolution**:
```bash
# Verify Kafka is running
docker-compose ps kafka

# Check Kafka logs
docker-compose logs kafka

# Test Kafka connectivity
docker exec -it kafka kafka-topics.sh --list --bootstrap-server localhost:9092
```

#### Database Connection Errors

**Symptoms**: `Connection to localhost:5432 refused`

**Resolution**:
```bash
# Check PostgreSQL is running
docker-compose ps postgresql

# Test connection
docker exec -it postgresql psql -U postgres -d sentinelstream -c "SELECT 1;"

# Verify schema
docker exec -it postgresql psql -U postgres -d sentinelstream -c "\dt"
```

#### No Incidents Detected

**Symptoms**: No incidents in database

**Resolution**:
```bash
# Check Flink job is consuming
docker logs flink-taskmanager | grep "Kafka Source"

# Verify Kafka topics have data
docker exec -it kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic raw-events \
  --from-beginning --max-messages 10

# Check backend Kafka consumer
docker logs backend | grep "consumeIncident"
```

### Performance Tuning

**Increase Flink Parallelism**:
```bash
# Submit job with higher parallelism
flink run -p 16 -c com.sentinelstream.flink.FlinkIncidentDetectionJob \
  /opt/flink/usrlib/flink-processor-1.0.0.jar
```

**Tune Kafka**:
```yaml
# Increase partitions
kafka-topics.sh --alter --topic raw-events --partitions 12 --bootstrap-server kafka:9092

# Adjust retention
kafka-configs.sh --alter --entity-type topics --entity-name raw-events \
  --add-config retention.ms=86400000 --bootstrap-server kafka:9092
```

**Optimize PostgreSQL**:
```sql
-- Add indexes
CREATE INDEX CONCURRENTLY idx_incidents_composite 
  ON incidents(status, severity, detected_at DESC);

-- Analyze tables
ANALYZE incidents;
VACUUM ANALYZE incidents;
```

---

**Document Version**: 1.0  
**Last Updated**: December 3, 2024  
**Author**: SentinelStream DevOps Team
