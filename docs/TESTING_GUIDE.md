# SentinelStream Testing Guide

## Overview

This guide covers the testing strategies for the SentinelStream platform, including unit tests, integration tests, and end-to-end performance testing.

## 1. Unit Testing

### Flink Processor
We use JUnit 5 and Flink's `MiniClusterWithClientResource` for testing streaming logic.

**Key Test Classes:**
- `ThresholdDetectorTest`: Verifies boundary logic.
- `StatisticalDetectorTest`: Verifies Z-score calculations.
- `SpikeDetectorTest`: Verifies rate-of-change logic.
- `JsonParserFunctionTest`: Verifies JSON parsing and error handling.

**Command:**
```bash
cd flink-processor
mvn test
```

### Spring Boot Backend
We use JUnit 5 and Mockito for backend services.

**Command:**
```bash
cd backend
mvn test
```

## 2. Integration Testing

### Testcontainers
We use Testcontainers to spin up ephemeral instances of Kafka, PostgreSQL, and Redis for integration tests.

**Example:**
```java
@Testcontainers
class IncidentServiceIntegrationTest {
    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15");
    // ...
}
```

## 3. End-to-End Testing

### Manual Event Injection
Use the provided script to inject synthetic events into NiFi or Kafka.

```bash
./scripts/inject-events.sh --type LOGIN_FAILURE --count 100
```

### Verification
1. Check Flink Dashboard for processed count.
2. Check Backend API for new incident creation.
3. Check Slack for alert delivery.

## 4. Performance Testing

### Apache JMeter
A JMeter test plan is available in `tests/performance/load-test.jmx`.

**Scenarios:**
1. **Baseline**: 1,000 events/sec (Steady state)
2. **Spike**: 50,000 events/sec (Burst)
3. **Endurance**: 10,000 events/sec for 24 hours

**Success Criteria:**
- 99th percentile latency < 2 seconds
- Zero data loss
- CPU usage < 80%
