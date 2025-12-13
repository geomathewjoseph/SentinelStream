package com.sentinelstream.flink;

import com.sentinelstream.flink.detectors.SpikeDetectorFunction;
import com.sentinelstream.flink.detectors.StatisticalDetectorFunction;
import com.sentinelstream.flink.detectors.ThresholdDetectorFunction;
import com.sentinelstream.flink.functions.EventEnrichmentFunction;
import com.sentinelstream.flink.functions.IncidentScoringFunction;
import com.sentinelstream.flink.functions.JsonParserFunction;
import com.sentinelstream.flink.models.AnomalyEvent;
import com.sentinelstream.flink.models.IncidentEvent;
import com.sentinelstream.flink.models.ProcessedEvent;
import com.sentinelstream.flink.models.RawEvent;
import com.sentinelstream.flink.serialization.IncidentSerializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.contrib.streaming.state.RocksDBStateBackend;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.filesystem.FsStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;

/**
 * Main Flink Streaming Job for SentinelStream Incident Detection.
 * 
 * This job:
 * 1. Consumes events from Kafka (raw-events topic)
 * 2. Parses and enriches events
 * 3. Applies windowing and multiple anomaly detection algorithms
 * 4. Scores and classifies incidents
 * 5. Publishes incidents to Kafka (incidents topic)
 */
@SuppressWarnings("deprecation")
public class FlinkIncidentDetectionJob {

        private static final Logger LOG = LoggerFactory.getLogger(FlinkIncidentDetectionJob.class);

        // Kafka configuration
        private static final String KAFKA_BROKERS = getEnvOrDefault("KAFKA_BROKERS", "kafka:29092");
        private static final String KAFKA_SOURCE_TOPIC = getEnvOrDefault("KAFKA_SOURCE_TOPIC", "raw-events");
        private static final String KAFKA_SINK_TOPIC = getEnvOrDefault("KAFKA_SINK_TOPIC", "incidents");
        private static final String KAFKA_GROUP_ID = getEnvOrDefault("KAFKA_GROUP_ID", "flink-incident-detector");

        // Checkpointing configuration
        private static final long CHECKPOINT_INTERVAL = 30_000L; // 30 seconds
        private static final String CHECKPOINT_PATH = getEnvOrDefault(
                        "CHECKPOINT_PATH", "file:///tmp/flink-checkpoints");

        // Output tag for errors
        private static final OutputTag<String> ERROR_TAG = new OutputTag<String>("parse-errors") {
        };

        public static void main(String[] args) throws Exception {
                LOG.info("Starting SentinelStream Flink Incident Detection Job");

                // Create execution environment
                final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

                // Configure environment
                configureEnvironment(env);

                // Configure Kafka source
                FlinkKafkaConsumer<String> kafkaSource = createKafkaSource();

                // Main processing pipeline
                DataStream<String> rawJsonStream = env
                                .addSource(kafkaSource)
                                .name("Kafka Source: raw-events")
                                .uid("kafka-source");

                // Parse JSON to RawEvent (with error handling)
                SingleOutputStreamOperator<RawEvent> rawEventStream = rawJsonStream
                                .process(new JsonParserFunction())
                                .name("JSON Parser")
                                .uid("json-parser");

                // Handle parse errors (side output)
                DataStream<String> parseErrors = rawEventStream.getSideOutput(ERROR_TAG);
                parseErrors.print().name("Parse Errors"); // Or send to error topic

                // Assign timestamps and watermarks
                DataStream<RawEvent> timestampedStream = rawEventStream
                                .assignTimestampsAndWatermarks(
                                                WatermarkStrategy
                                                                .<RawEvent>forBoundedOutOfOrderness(
                                                                                Duration.ofSeconds(10))
                                                                .withTimestampAssigner((event, timestamp) -> event
                                                                                .getTimestamp().toEpochMilli()))
                                .name("Watermark Assigner")
                                .uid("watermark-assigner");

                // Enrich events
                DataStream<ProcessedEvent> processedEvents = timestampedStream
                                .map(new EventEnrichmentFunction())
                                .name("Event Enrichment")
                                .uid("event-enrichment");

                // Key by service name for stateful operations
                KeyedStream<ProcessedEvent, String> keyedStream = processedEvents
                                .keyBy(ProcessedEvent::getServiceName);

                // Apply sliding window
                var windowedStream = keyedStream
                                .window(SlidingEventTimeWindows.of(
                                                org.apache.flink.streaming.api.windowing.time.Time.minutes(5),
                                                org.apache.flink.streaming.api.windowing.time.Time.minutes(1)))
                                .allowedLateness(org.apache.flink.streaming.api.windowing.time.Time.minutes(1));

                // Parallel anomaly detection streams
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

                // Union all anomaly streams
                DataStream<AnomalyEvent> allAnomalies = thresholdAnomalies
                                .union(statisticalAnomalies, spikeAnomalies);
                // .name("Union Anomalies"); // DataStream does not support name()

                // Score and convert to incidents
                DataStream<IncidentEvent> incidents = allAnomalies
                                .keyBy(AnomalyEvent::getServiceName)
                                .map(new IncidentScoringFunction())
                                .name("Incident Scoring")
                                .uid("incident-scoring");

                // Sink to Kafka
                FlinkKafkaProducer<IncidentEvent> kafkaSink = createKafkaSink();
                incidents.addSink(kafkaSink)
                                .name("Kafka Sink: incidents")
                                .uid("kafka-sink");

                // Debug logging (remove in production)
                incidents.print().name("Incident Logger");

                // Execute job
                LOG.info("Executing Flink job: SentinelStream Incident Detection");
                env.execute("SentinelStream Incident Detection");
        }

        /**
         * Configure Flink execution environment.
         */
        private static void configureEnvironment(StreamExecutionEnvironment env) {
                // Checkpointing
                env.enableCheckpointing(CHECKPOINT_INTERVAL);

                CheckpointConfig checkpointConfig = env.getCheckpointConfig();
                checkpointConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
                checkpointConfig.setMinPauseBetweenCheckpoints(5000L);
                checkpointConfig.setCheckpointTimeout(60000L);
                checkpointConfig.setMaxConcurrentCheckpoints(1);
                checkpointConfig.enableExternalizedCheckpoints(
                                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

                // State backend (use RocksDB for production, FS for local dev)
                try {
                        if (CHECKPOINT_PATH.startsWith("s3://") || CHECKPOINT_PATH.startsWith("hdfs://")) {
                                StateBackend stateBackend = new RocksDBStateBackend(CHECKPOINT_PATH, true);
                                env.setStateBackend(stateBackend);
                                LOG.info("Using RocksDB state backend with path: {}", CHECKPOINT_PATH);
                        } else {
                                StateBackend stateBackend = new FsStateBackend(CHECKPOINT_PATH, true);
                                env.setStateBackend(stateBackend);
                                LOG.info("Using Filesystem state backend with path: {}", CHECKPOINT_PATH);
                        }
                } catch (Exception e) {
                        LOG.error("Failed to configure state backend", e);
                }

                // Restart strategy
                env.setRestartStrategy(
                                RestartStrategies.fixedDelayRestart(
                                                3, // Number of restart attempts
                                                Time.seconds(10) // Delay between restarts
                                ));

                // Parallelism (override with -p flag in production)
                // env.setParallelism(8); // Uncomment for fixed parallelism

                LOG.info("Flink environment configured successfully");
        }

        /**
         * Create Kafka source consumer.
         */
        private static FlinkKafkaConsumer<String> createKafkaSource() {
                Properties kafkaProps = new Properties();
                kafkaProps.setProperty("bootstrap.servers", KAFKA_BROKERS);
                kafkaProps.setProperty("group.id", KAFKA_GROUP_ID);
                kafkaProps.setProperty("auto.offset.reset", "latest");
                kafkaProps.setProperty("enable.auto.commit", "false"); // Flink manages offsets

                FlinkKafkaConsumer<String> consumer = new FlinkKafkaConsumer<>(
                                KAFKA_SOURCE_TOPIC,
                                new SimpleStringSchema(),
                                kafkaProps);

                consumer.setStartFromLatest(); // Or setStartFromEarliest() for testing

                LOG.info("Created Kafka source: brokers={}, topic={}, group={}",
                                KAFKA_BROKERS, KAFKA_SOURCE_TOPIC, KAFKA_GROUP_ID);

                return consumer;
        }

        /**
         * Create Kafka sink producer.
         */
        private static FlinkKafkaProducer<IncidentEvent> createKafkaSink() {
                Properties kafkaProps = new Properties();
                kafkaProps.setProperty("bootstrap.servers", KAFKA_BROKERS);
                kafkaProps.setProperty("transaction.timeout.ms", "900000"); // 15 min for exactly-once

                FlinkKafkaProducer<IncidentEvent> producer = new FlinkKafkaProducer<>(
                                KAFKA_SINK_TOPIC,
                                new IncidentSerializationSchema(KAFKA_SINK_TOPIC),
                                kafkaProps,
                                FlinkKafkaProducer.Semantic.EXACTLY_ONCE);

                LOG.info("Created Kafka sink: brokers={}, topic={}", KAFKA_BROKERS, KAFKA_SINK_TOPIC);

                return producer;
        }

        /**
         * Get environment variable with default value.
         */
        private static String getEnvOrDefault(String envVar, String defaultValue) {
                String value = System.getenv(envVar);
                return value != null ? value : defaultValue;
        }
}
