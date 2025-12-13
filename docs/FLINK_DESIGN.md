# Apache Flink Job Design

## Table of Contents

- [Overview](#overview)
- [Streaming Pipeline Architecture](#streaming-pipeline-architecture)
- [Anomaly Detection Algorithms](#anomaly-detection-algorithms)
- [CEP Pattern Definitions](#cep-pattern-definitions)
- [State Management](#state-management)
- [Event Schemas](#event-schemas)
- [Performance Considerations](#performance-considerations)

## Overview

The Flink stream processing layer performs real-time anomaly detection on continuous event streams using multiple detection algorithms, Complex Event Processing (CEP) for pattern matching, and stateful computations with exactly-once semantics.

**Processing Pipeline**:
```
Kafka Source → Parse & Validate → Enrich → Window → Detect → Score → Kafka Sink
```

**Key Features**:
- Sub-second latency for anomaly detection
- Multiple parallel detection strategies
- CEP for complex incident patterns
- Stateful windowing with RocksDB backend
- Exactly-once processing guarantees
- Checkpoint-based fault tolerance

## Streaming Pipeline Architecture

### Complete Job Flow

```mermaid
graph TB
    A[Kafka Source<br/>raw-events] --> B[Parse JSON]
    B --> C{Valid?}
    C -->|Yes| D[Event Enrichment]
    C -->|No| E[Error Sink]
    
    D --> F[Key By Service]
    F --> G[Windowing<br/>5min slide 1min]
    
    G --> H1[Threshold Detector]
    G --> H2[Statistical Detector]
    G --> H3[Spike Detector]
    G --> H4[CEP Pattern Matcher]
    
    H1 --> I[Union Anomalies]
    H2 --> I
    H3 --> I
    H4 --> I
    
    I --> J[Severity Scoring]
    J --> K[Incident Formatter]
    K --> L[Kafka Sink<br/>incidents]
    
    subgraph "State Management"
        M[RocksDB State Backend]
        N[Checkpointing<br/>30 sec]
    end
```

### Pipeline Pseudocode

```java
// Main Flink Job
public class FlinkIncidentDetectionJob {
    
    public static void main(String[] args) throws Exception {
        // Environment setup
        StreamExecutionEnvironment env = 
            StreamExecutionEnvironment.getExecutionEnvironment();
        
        env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime);
        env.enableCheckpointing(30000); // 30 seconds
        env.setStateBackend(new RocksDBStateBackend("s3://checkpoints"));
        
        // Kafka source configuration
        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers", "kafka:9092");
        kafkaProps.setProperty("group.id", "flink-detector");
        
        FlinkKafkaConsumer<String> kafkaSource = new FlinkKafkaConsumer<>(
            "raw-events",
            new SimpleStringSchema(),
            kafkaProps
        );
        kafkaSource.setStartFromLatest();
        
        // Main processing pipeline
        DataStream<RawEvent> rawEvents = env
            .addSource(kafkaSource)
            .name("Kafka Source: raw-events")
            .uid("kafka-source")
            .map(new JsonParserFunction())
            .name("JSON Parser")
            .uid("json-parser")
            .assignTimestampsAndWatermarks(
                WatermarkStrategy
                    .<RawEvent>forBoundedOutOfOrderness(Duration.ofSeconds(10))
                    .withTimestampAssigner((event, timestamp) -> 
                        event.getTimestamp().toEpochMilli())
            )
            .name("Watermark Assigner");
        
        // Event enrichment
        DataStream<ProcessedEvent> processedEvents = rawEvents
            .map(new EventEnrichmentFunction())
            .name("Event Enrichment")
            .uid("enrichment");
        
        // Keyed stream for stateful operations
        KeyedStream<ProcessedEvent, String> keyedByService = processedEvents
            .keyBy(event -> event.getServiceName());
        
        // Windowed aggregation
        WindowedStream<ProcessedEvent, String, TimeWindow> windowedStream = 
            keyedByService
                .window(SlidingEventTimeWindows.of(
                    Time.minutes(5),  // window size
                    Time.minutes(1)   // slide interval
                ));
        
        // Parallel anomaly detection
        DataStream<AnomalyEvent> thresholdAnomalies = windowedStream
            .process(new ThresholdDetectorFunction())
            .name("Threshold Detector")
            .uid("threshold-detector");
        
        DataStream<AnomalyEvent> statisticalAnomalies = windowedStream
            .process(new StatisticalDetectorFunction())
            .name("Statistical Detector")
            .uid("statistical-detector");
        
        DataStream<AnomalyEvent> spikeAnomalies = windowedStream
            .process(new SpikeDetectorFunction())
            .name("Spike Detector")
            .uid("spike-detector");
        
        // CEP pattern detection
        Pattern<ProcessedEvent, ?> cepPattern = definePatterns();
        PatternStream<ProcessedEvent> patternStream = CEP.pattern(
            processedEvents.keyBy(ProcessedEvent::getServiceName),
            cepPattern
        );
        
        DataStream<AnomalyEvent> cepAnomalies = patternStream
            .process(new CEPPatternProcessor())
            .name("CEP Pattern Detector")
            .uid("cep-detector");
        
        // Union all anomaly streams
        DataStream<AnomalyEvent> allAnomalies = thresholdAnomalies
            .union(statisticalAnomalies, spikeAnomalies, cepAnomalies);
        
        // Severity scoring and incident creation
        DataStream<IncidentEvent> incidents = allAnomalies
            .keyBy(AnomalyEvent::getServiceName)
            .map(new IncidentScoringFunction())
            .name("Incident Scoring")
            .uid("incident-scoring");
        
        // Sink to Kafka
        FlinkKafkaProducer<IncidentEvent> kafkaSink = new FlinkKafkaProducer<>(
            "incidents",
            new IncidentSerializationSchema(),
            kafkaProps,
            FlinkKafkaProducer.Semantic.EXACTLY_ONCE
        );
        
        incidents.addSink(kafkaSink)
            .name("Kafka Sink: incidents")
            .uid("kafka-sink");
        
        // Execute job
        env.execute("SentinelStream Incident Detection");
    }
}
```

## Anomaly Detection Algorithms

### 1. Threshold Detector

**Algorithm**: Simple boundary checking

**Logic**:
```java
public class ThresholdDetectorFunction 
    extends ProcessWindowFunction<ProcessedEvent, AnomalyEvent, String, TimeWindow> {
    
    // Configurable thresholds per metric type
    private static final Map<String, Double> THRESHOLDS = Map.of(
        "error_rate", 0.05,           // 5% error rate
        "login_failures", 100.0,      // 100 failures per window
        "api_latency_p95", 2000.0,    // 2000ms latency
        "traffic_rate", 10000.0       // 10k requests per window
    );
    
    @Override
    public void process(
        String serviceName,
        Context context,
        Iterable<ProcessedEvent> events,
        Collector<AnomalyEvent> out
    ) {
        // Aggregate metrics from window
        Map<String, MetricValue> metrics = aggregateMetrics(events);
        
        // Check each metric against threshold
        for (Map.Entry<String, MetricValue> entry : metrics.entrySet()) {
            String metricName = entry.getKey();
            double value = entry.getValue().getValue();
            double threshold = THRESHOLDS.getOrDefault(metricName, Double.MAX_VALUE);
            
            if (value > threshold) {
                AnomalyEvent anomaly = AnomalyEvent.builder()
                    .detectorType("THRESHOLD")
                    .serviceName(serviceName)
                    .metricName(metricName)
                    .currentValue(value)
                    .threshold(threshold)
                    .percentageOver((value - threshold) / threshold * 100)
                    .windowStart(context.window().getStart())
                    .windowEnd(context.window().getEnd())
                    .rawScore(calculateRawScore(value, threshold))
                    .build();
                
                out.collect(anomaly);
            }
        }
    }
    
    private double calculateRawScore(double value, double threshold) {
        double ratio = value / threshold;
        return Math.min(10.0, 1.0 + Math.log10(ratio) * 3.0);
    }
}
```

**Example**:
```
Metric: login_failures
Window: 20:25:00 - 20:30:00
Value: 156
Threshold: 100
Result: ANOMALY (56% over threshold)
Score: 5.8
```

### 2. Statistical Detector (Z-Score)

**Algorithm**: Standard deviation-based outlier detection

**Formula**:
```
z = (x - μ) / σ

where:
  x = current value
  μ = mean of historical baseline
  σ = standard deviation
  
Anomaly if: |z| > 3.0 (3 standard deviations)
```

**Implementation**:
```java
public class StatisticalDetectorFunction 
    extends ProcessWindowFunction<ProcessedEvent, AnomalyEvent, String, TimeWindow> {
    
    // State for storing historical statistics
    private transient ValueState<StatisticalModel> modelState;
    
    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<StatisticalModel> descriptor = 
            new ValueStateDescriptor<>("statistical-model", StatisticalModel.class);
        modelState = getRuntimeContext().getState(descriptor);
    }
    
    @Override
    public void process(
        String serviceName,
        Context context,
        Iterable<ProcessedEvent> events,
        Collector<AnomalyEvent> out
    ) throws Exception {
        
        // Calculate current window metrics
        Map<String, Double> currentMetrics = calculateMetrics(events);
        
        // Get historical model (or initialize)
        StatisticalModel model = modelState.value();
        if (model == null) {
            model = new StatisticalModel();
        }
        
        // Detect anomalies using z-score
        for (Map.Entry<String, Double> entry : currentMetrics.entrySet()) {
            String metricName = entry.getKey();
            double currentValue = entry.getValue();
            
            BaselineStats baseline = model.getBaseline(metricName);
            
            if (baseline.getSampleCount() >= 10) { // Need minimum samples
                double mean = baseline.getMean();
                double stdDev = baseline.getStdDev();
                double zScore = (currentValue - mean) / stdDev;
                
                if (Math.abs(zScore) > 3.0) {
                    AnomalyEvent anomaly = AnomalyEvent.builder()
                        .detectorType("STATISTICAL")
                        .serviceName(serviceName)
                        .metricName(metricName)
                        .currentValue(currentValue)
                        .baselineMean(mean)
                        .baselineStdDev(stdDev)
                        .zScore(zScore)
                        .windowStart(context.window().getStart())
                        .windowEnd(context.window().getEnd())
                        .rawScore(calculateScore(zScore))
                        .build();
                    
                    out.collect(anomaly);
                }
            }
            
            // Update baseline with current value (exponential moving average)
            baseline.update(currentValue, 0.1); // decay factor
        }
        
        // Update state
        modelState.update(model);
    }
    
    private double calculateScore(double zScore) {
        // Map z-score to 1-10 scale
        return Math.min(10.0, Math.abs(zScore) - 2.0);
    }
}
```

**Example**:
```
Metric: api_latency_p95
Baseline: μ=250ms, σ=50ms
Current: 550ms
Z-Score: (550-250)/50 = 6.0
Result: ANOMALY (6 standard deviations)
Score: 4.0
```

### 3. Spike Detector (Rate of Change)

**Algorithm**: Detect sudden changes compared to baseline

**Logic**:
```java
public class SpikeDetectorFunction 
    extends ProcessWindowFunction<ProcessedEvent, AnomalyEvent, String, TimeWindow> {
    
    private transient ValueState<Map<String, Double>> baselineState;
    
    private static final double SPIKE_THRESHOLD = 3.0; // 3x increase
    
    @Override
    public void process(
        String serviceName,
        Context context,
        Iterable<ProcessedEvent> events,
        Collector<AnomalyEvent> out
    ) throws Exception {
        
        Map<String, Double> currentMetrics = calculateRates(events);
        Map<String, Double> baseline = baselineState.value();
        
        if (baseline == null) {
            baseline = new HashMap<>();
        }
        
        for (Map.Entry<String, Double> entry : currentMetrics.entrySet()) {
            String metricName = entry.getKey();
            double currentRate = entry.getValue();
            double baselineRate = baseline.getOrDefault(metricName, currentRate);
            
            if (baselineRate > 0) {
                double ratio = currentRate / baselineRate;
                
                // Detect spike (increase) or drop (decrease)
                if (ratio > SPIKE_THRESHOLD) {
                    AnomalyEvent anomaly = AnomalyEvent.builder()
                        .detectorType("SPIKE")
                        .anomalySubtype("INCREASE")
                        .serviceName(serviceName)
                        .metricName(metricName)
                        .currentValue(currentRate)
                        .baselineValue(baselineRate)
                        .changeRatio(ratio)
                        .percentageChange((ratio - 1.0) * 100)
                        .windowStart(context.window().getStart())
                        .windowEnd(context.window().getEnd())
                        .rawScore(calculateSpikeScore(ratio))
                        .build();
                    
                    out.collect(anomaly);
                }
                else if (ratio < (1.0 / SPIKE_THRESHOLD)) {
                    // Significant drop
                    AnomalyEvent anomaly = AnomalyEvent.builder()
                        .detectorType("SPIKE")
                        .anomalySubtype("DROP")
                        .serviceName(serviceName)
                        .metricName(metricName)
                        .currentValue(currentRate)
                        .baselineValue(baselineRate)
                        .changeRatio(ratio)
                        .percentageChange((1.0 - ratio) * 100)
                        .rawScore(calculateDropScore(ratio))
                        .build();
                    
                    out.collect(anomaly);
                }
            }
            
            // Update baseline (exponential moving average)
            double updatedBaseline = baselineRate * 0.8 + currentRate * 0.2;
            baseline.put(metricName, updatedBaseline);
        }
        
        baselineState.update(baseline);
    }
    
    private double calculateSpikeScore(double ratio) {
        // Score 1-10 based on magnitude
        return Math.min(10.0, Math.log(ratio) / Math.log(2.0));
    }
}
```

**Example**:
```
Metric: login_failures
Baseline: 15/min
Current: 92/min
Ratio: 6.13x
Result: SPIKE ANOMALY
Score: 7.2
```

### 4. CEP Pattern Detector

**Algorithm**: Complex Event Processing for sequential patterns

**Use Cases**:
1. Repeated failures (same user, multiple attempts)
2. Cascading failures (Service A → Service B → Service C)
3. Burst patterns (sudden traffic, then errors)

## CEP Pattern Definitions

### Pattern 1: Login Failure Burst

**Scenario**: Detect potential brute-force attacks

```java
Pattern<ProcessedEvent, ?> loginFailurePattern = Pattern
    .<ProcessedEvent>begin("start")
    .where(new SimpleCondition<ProcessedEvent>() {
        @Override
        public boolean filter(ProcessedEvent event) {
            return "LOGIN_FAILURE".equals(event.getEventType());
        }
    })
    .times(5)                              // At least 5 failures
    .within(Time.minutes(2))               // Within 2 minutes
    .followedBy("burst")
    .where(new SimpleCondition<ProcessedEvent>() {
        @Override
        public boolean filter(ProcessedEvent event) {
            return "LOGIN_FAILURE".equals(event.getEventType());
        }
    })
    .times(10)                             // Followed by 10 more
    .within(Time.minutes(1));              // Within 1 minute

// Process matched patterns
patternStream.process(new PatternProcessFunction<ProcessedEvent, AnomalyEvent>() {
    @Override
    public void processMatch(
        Map<String, List<ProcessedEvent>> match,
        Context ctx,
        Collector<AnomalyEvent> out
    ) {
        List<ProcessedEvent> startEvents = match.get("start");
        List<ProcessedEvent> burstEvents = match.get("burst");
        
        AnomalyEvent anomaly = AnomalyEvent.builder()
            .detectorType("CEP")
            .patternName("LOGIN_FAILURE_BURST")
            .serviceName(startEvents.get(0).getServiceName())
            .eventCount(startEvents.size() + burstEvents.size())
            .description("Detected 15+ login failures in 3 minutes")
            .rawScore(9.0) // High severity
            .build();
        
        out.collect(anomaly);
    }
});
```

### Pattern 2: Cascading Service Failures

**Scenario**: Detect when failures propagate across services

```java
Pattern<ProcessedEvent, ?> cascadingPattern = Pattern
    .<ProcessedEvent>begin("upstream")
    .where(event -> event.getEventType().contains("ERROR")
            && event.getServiceName().equals("service-a"))
    .next("downstream")
    .where(event -> event.getEventType().contains("ERROR")
            && event.getServiceName().equals("service-b"))
    .within(Time.seconds(30))
    .next("further")
    .where(event -> event.getEventType().contains("ERROR")
            && event.getServiceName().equals("service-c"))
    .within(Time.seconds(30));

// Processing yields:
// "Cascading failure detected: service-a → service-b → service-c"
```

### Pattern 3: API Latency Then Errors

**Scenario**: High latency followed by errors indicates overload

```java
Pattern<ProcessedEvent, ?> overloadPattern = Pattern
    .<ProcessedEvent>begin("high_latency")
    .where(event -> "API_LATENCY".equals(event.getEventType())
            && event.getMetricValue() > 2000) // > 2 seconds
    .times(5).consecutive()
    .followedBy("errors")
    .where(event -> event.getEventType().contains("ERROR"))
    .times(10)
    .within(Time.minutes(5));

// Result: "API overload detected - high latency followed by errors"
```

### Pattern 4: Sensor Delay Sequence

**Scenario**: IoT sensors not reporting

```java
Pattern<ProcessedEvent, ?> sensorDelayPattern = Pattern
    .<ProcessedEvent>begin("normal")
    .where(event -> event.getServiceName().startsWith("sensor-"))
    .followedBy("gap")
    .where(event -> event.getServiceName().startsWith("sensor-"))
    .within(Time.minutes(10))  // Expected within 10 min but didn't arrive
    .times(0);                  // Times 0 = absence pattern

// Result: "Sensor reporting delay detected"
```

## State Management

### State Backend Configuration

```java
// RocksDB for large state
RocksDBStateBackend rocksDB = new RocksDBStateBackend(
    "s3://sentinelstream/checkpoints",
    true  // enable incremental checkpoints
);
rocksDB.setOptions(new OptionsFactory() {
    @Override
    public DBOptions createDBOptions(DBOptions currentOptions) {
        return currentOptions
            .setMaxBackgroundJobs(4)
            .setMaxOpenFiles(-1);
    }
    
    @Override
    public ColumnFamilyOptions createColumnOptions(ColumnFamilyOptions currentOptions) {
        return currentOptions
            .setTableFormatConfig(
                new BlockBasedTableConfig()
                    .setBlockCacheSize(256 * 1024 * 1024) // 256 MB
                    .setBlockSize(128 * 1024)              // 128 KB
            )
            .setWriteBufferSize(256 * 1024 * 1024)         // 256 MB
            .setMaxWriteBufferNumber(3);
    }
});

env.setStateBackend(rocksDB);
```

### Checkpointing Configuration

```java
CheckpointConfig checkpointConfig = env.getCheckpointConfig();

// Checkpoint every 30 seconds
checkpointConfig.setCheckpointInterval(30000);

// Exactly-once mode
checkpointConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);

// Minimum pause between checkpoints
checkpointConfig.setMinPauseBetweenCheckpoints(5000);

// Checkpoint timeout
checkpointConfig.setCheckpointTimeout(60000);

// Allow max 2 concurrent checkpoints
checkpointConfig.setMaxConcurrentCheckpoints(2);

// Retain checkpoints on cancellation
checkpointConfig.enableExternalizedCheckpoints(
    ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
);
```

### State Types Used

#### 1. ValueState - Store single values

```java
// Store statistical model per service
ValueStateDescriptor<StatisticalModel> descriptor = 
    new ValueStateDescriptor<>("model", StatisticalModel.class);
ValueState<StatisticalModel> modelState = getRuntimeContext().getState(descriptor);

// Usage
StatisticalModel model = modelState.value();
model.update(newData);
modelState.update(model);
```

#### 2. MapState - Store key-value pairs

```java
// Store multiple metric baselines
MapStateDescriptor<String, Double> descriptor = 
    new MapStateDescriptor<>("baselines", String.class, Double.class);
MapState<String, Double> baselineState = getRuntimeContext().getMapState(descriptor);

// Usage
baselineState.put("api_latency", 250.0);
Double baseline = baselineState.get("api_latency");
```

#### 3. AggregatingState - Pre-aggregated values

```java
// Count events per window
AggregatingStateDescriptor<ProcessedEvent, Long, Long> descriptor = 
    new AggregatingStateDescriptor<>("event-count",
        new CountAggregator(), Long.class);
AggregatingState<ProcessedEvent, Long> countState = 
    getRuntimeContext().getAggregatingState(descriptor);

// Usage
countState.add(event);
Long total = countState.get();
```

### State TTL (Time-To-Live)

```java
// Auto-cleanup old state
StateTtlConfig ttlConfig = StateTtlConfig
    .newBuilder(Time.days(7))                      // TTL = 7 days
    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
    .cleanupFullSnapshot()                          // Cleanup on snapshot
    .build();

ValueStateDescriptor<BaselineStats> descriptor = 
    new ValueStateDescriptor<>("baseline", BaselineStats.class);
descriptor.enableTimeToLive(ttlConfig);
```

## Event Schemas

### 1. RawEvent (Input from Kafka)

```java
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RawEvent {
    private Instant timestamp;
    private String serviceName;
    private String eventType;
    private String severity;
    private String userId;
    private Map<String, String> metadata;
    private Map<String, Object> metrics;
}
```

**JSON Example**:
```json
{
  "timestamp": "2024-12-03T20:30:15Z",
  "serviceName": "auth-service",
  "eventType": "LOGIN_FAILURE",
  "severity": "INFO",
  "userId": "user123",
  "metadata": {
    "ipAddress": "192.168.1.100",
    "reason": "invalid_password"
  },
  "metrics": {
    "attempt_count": 3
  }
}
```

### 2. ProcessedEvent (Enriched)

```java
@Data
@Builder
public class ProcessedEvent {
    private Instant timestamp;
    private String serviceName;
    private String eventType;
    private String severity;
    private String userId;
    private Map<String, String> metadata;
    private Map<String, Object> metrics;
    
    // Enriched fields
    private String geoLocation;
    private String userAgent;
    private String sessionId;
    private ServiceMetadata serviceMetadata; // from lookup
    private Instant processingTime;
}
```

### 3. AnomalyEvent (Detector Output)

```java
@Data
@Builder
public class AnomalyEvent {
    private String anomalyId;
    private Instant detectedAt;
    private Strategystring detectorType; // THRESHOLD, STATISTICAL, SPIKE, CEP
    private String anomalySubtype;
    private String serviceName;
    private String metricName;
    
    // Threshold detection fields
    private Double currentValue;
    private Double threshold;
    private Double percentageOver;
    
    // Statistical detection fields
    private Double baselineMean;
    private Double baselineStdDev;
    private Double zScore;
    
    // Spike detection fields
    private Double baselineValue;
    private Double changeRatio;
    private Double percentageChange;
    
    // CEP detection fields
    private String patternName;
    private Integer eventCount;
    private List<String> matchedEventIds;
    
    // Window information
    private Long windowStart;
    private Long windowEnd;
    
    // Scoring
    private Double rawScore; // 1-10 scale
    
    private String description;
}
```

### 4. IncidentEvent (Final Output to Kafka)

```java
@Data
@Builder
public class IncidentEvent {
    private String incidentId;
    private Instant detectedAt;
    private String serviceName;
    private String category;      // AUTHENTICATION_FAILURE, API_LATENCY, etc.
    private String severity;      // CRITICAL, HIGH, MEDIUM, LOW
    private Double severityScore; // Calculated score
    
    private String anomalyType;
    private String metricName;
    
    private StatisticsSnapshot statistics;
    private List<AnomalyEvent> contributingAnomalies;
    
    private WindowInfo window;
    private List<String> sampleEventIds; // For traceability
}
```

**JSON Example**:
```json
{
  "incidentId": "INC-2024-001234",
  "detectedAt": "2024-12-03T20:30:17Z",
  "serviceName": "auth-service",
  "category": "AUTHENTICATION_FAILURE",
  "severity": "HIGH",
  "severityScore": 8.5,
  "anomalyType": "SPIKE",
  "metricName": "login_failures",
  "statistics": {
    "baseline": 15.0,
    "current": 92.0,
    "percentageChange": 513.3,
    "zScore": 7.2
  },
  "window": {
    "start": "2024-12-03T20:28:00Z",
    "end": "2024-12-03T20:30:00Z",
    "durationMinutes": 2
  },
  "contributingAnomalies": [
    {
      "detectorType": "SPIKE",
      "rawScore": 7.2
    },
    {
      "detectorType": "STATISTICAL",
      "rawScore": 4.0
    }
  ]
}
```

## Performance Considerations

### Parallelism Configuration

```java
// Set default parallelism
env.setParallelism(8);

// Override for specific operators
dataStream
    .map(new HeavyFunction())
    .setParallelism(16)  // More parallelism for CPU-intensive task
    .name("Heavy Processing");

// Kafka source parallelism should match partition count
kafkaSource.setParallelism(12); // 12 Kafka partitions
```

### Windowing Optimization

```java
// Prefer event-time windows over processing-time
// More accurate but requires watermarks

// Sliding window: balance between freshness and resource usage
.window(SlidingEventTimeWindows.of(
    Time.minutes(5),  // Window size
    Time.minutes(1)   // Slide - smaller = more frequent updates, higher cost
))

// Consider session windows for user behavior
.window(EventTimeSessionWindows.withGap(Time.minutes(30)))
```

### Memory Management

```java
// Task Manager memory configuration
taskmanager.memory.process.size: 4096m
taskmanager.memory.flink.size: 3276m
taskmanager.memory.managed.fraction: 0.4  // For RocksDB
taskmanager.memory.network.fraction: 0.1
```

### Backpressure Handling

Flink automatically handles backpressure:
- Slower operators signal upstream to slow down
- Monitor via Flink UI (green = healthy, red = backpressure)
- Increase parallelism or optimize functions if persistent

### Monitoring Metrics

```java
// Custom metrics for monitoring
public class ThresholdDetectorFunction extends ProcessWindowFunction {
    private transient Counter anomalyCounter;
    private transient Histogram scoreHistogram;
    
    @Override
    public void open(Configuration parameters) {
        anomalyCounter = getRuntimeContext()
            .getMetricGroup()
            .counter("anomalies_detected");
        
        scoreHistogram = getRuntimeContext()
            .getMetricGroup()
            .histogram("anomaly_scores", new DescriptiveStatisticsHistogram(1000));
    }
    
    @Override
    public void process(...) {
        // Detect anomaly
        if (isAnomaly) {
            anomalyCounter.inc();
            scoreHistogram.update((long) score);
        }
    }
}
```

---

**Document Version**: 1.0  
**Last Updated**: December 3, 2024  
**Author**: SentinelStream Engineering Team
