package com.sentinelstream.flink.detectors;

import com.sentinelstream.flink.models.AnomalyEvent;
import com.sentinelstream.flink.models.ProcessedEvent;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Threshold-based anomaly detector.
 * Alerts when metric values exceed configured thresholds.
 */
public class ThresholdDetectorFunction
        extends ProcessWindowFunction<ProcessedEvent, AnomalyEvent, String, TimeWindow> {

    private static final Logger LOG = LoggerFactory.getLogger(ThresholdDetectorFunction.class);

    // Configurable thresholds per metric type
    private static final Map<String, Double> THRESHOLDS = Map.of(
            "error_rate", 0.05, // 5% error rate
            "login_failures", 100.0, // 100 failures per window
            "api_latency_p95", 2000.0, // 2000ms P95 latency
            "api_latency_p99", 5000.0, // 5000ms P99 latency
            "traffic_rate", 10000.0, // 10k requests per window
            "memory_usage_percent", 85.0, // 85% memory
            "cpu_usage_percent", 80.0, // 80% CPU
            "disk_usage_percent", 90.0 // 90% disk
    );

    @Override
    public void process(
            String serviceName,
            Context context,
            Iterable<ProcessedEvent> events,
            Collector<AnomalyEvent> out) {
        // Aggregate metrics from all events in the window
        Map<String, MetricAggregation> metrics = aggregateMetrics(events);

        int count = 0;
        for (ProcessedEvent ignored : events) {
            count++;
        }
        LOG.info("Processing window for service: {}, event count: {}", serviceName, count);

        // Check each metric against its threshold
        for (Map.Entry<String, MetricAggregation> entry : metrics.entrySet()) {
            String metricName = entry.getKey();
            MetricAggregation aggregation = entry.getValue();

            double threshold = THRESHOLDS.getOrDefault(metricName, Double.MAX_VALUE);
            double value = aggregation.getMaxValue(); // Use max value in window
            LOG.info("Checking metric {} for service {}: value={}, threshold={}", metricName, serviceName, value,
                    threshold);

            if (value > threshold) {
                double percentageOver = ((value - threshold) / threshold) * 100.0;
                double rawScore = calculateRawScore(value, threshold);

                AnomalyEvent anomaly = AnomalyEvent.builder()
                        .anomalyId(UUID.randomUUID().toString())
                        .detectedAt(Instant.now())
                        .detectorType(AnomalyEvent.DetectorType.THRESHOLD)
                        .serviceName(serviceName)
                        .metricName(metricName)
                        .currentValue(value)
                        .threshold(threshold)
                        .percentageOver(percentageOver)
                        .windowStart(context.window().getStart())
                        .windowEnd(context.window().getEnd())
                        .rawScore(rawScore)
                        .description(String.format(
                                "%s exceeded threshold: %.2f > %.2f (%.1f%% over)",
                                metricName, value, threshold, percentageOver))
                        .build();

                LOG.info("Threshold anomaly detected: {} on {} - value={}, threshold={}",
                        metricName, serviceName, value, threshold);

                out.collect(anomaly);
            }
        }
    }

    /**
     * Aggregate metrics from events in the window.
     */
    private Map<String, MetricAggregation> aggregateMetrics(Iterable<ProcessedEvent> events) {
        Map<String, MetricAggregation> aggregations = new HashMap<>();

        int eventCount = 0;
        int errorCount = 0;

        for (ProcessedEvent event : events) {
            eventCount++;

            if ("ERROR".equals(event.getSeverity())) {
                errorCount++;
            }

            // Aggregate each metric from the event
            for (Map.Entry<String, Object> metricEntry : event.getMetrics().entrySet()) {
                String metricName = metricEntry.getKey();
                Object metricValue = metricEntry.getValue();

                if (metricValue instanceof Number) {
                    double value = ((Number) metricValue).doubleValue();
                    aggregations.computeIfAbsent(metricName, k -> new MetricAggregation())
                            .addValue(value);
                }
            }

            // Handle specific event types
            if ("LOGIN_FAILURE".equals(event.getEventType())) {
                aggregations.computeIfAbsent("login_failures", k -> new MetricAggregation())
                        .addValue(1.0);
            }
        }

        // Calculate error rate
        if (eventCount > 0) {
            double errorRate = (double) errorCount / eventCount;
            aggregations.computeIfAbsent("error_rate", k -> new MetricAggregation())
                    .addValue(errorRate);
        }

        return aggregations;
    }

    /**
     * Calculate raw anomaly score based on threshold violation.
     * Score range: 1.0 to 10.0
     */
    private double calculateRawScore(double value, double threshold) {
        double ratio = value / threshold;
        // Logarithmic scaling: 2x threshold = ~3.5, 10x = ~10.0
        return Math.min(10.0, 1.0 + Math.log10(ratio) * 3.0);
    }

    /**
     * Helper class for metric aggregation within a window.
     */
    @SuppressWarnings("unused") // Utility methods for future use
    private static class MetricAggregation {
        private double sum = 0.0;
        private double min = Double.MAX_VALUE;
        private double max = Double.MIN_VALUE;
        private int count = 0;

        public void addValue(double value) {
            sum += value;
            min = Math.min(min, value);
            max = Math.max(max, value);
            count++;
        }

        public double getMaxValue() {
            return max;
        }

        public double getAverage() {
            return count > 0 ? sum / count : 0.0;
        }

        public double getSum() {
            return sum;
        }
    }
}
