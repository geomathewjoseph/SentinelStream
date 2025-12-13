package com.sentinelstream.flink.detectors;

import com.sentinelstream.flink.models.AnomalyEvent;
import com.sentinelstream.flink.models.ProcessedEvent;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Statistical anomaly detector using Z-score analysis.
 * Detects values that deviate significantly from historical baseline.
 */
public class StatisticalDetectorFunction 
    extends ProcessWindowFunction<ProcessedEvent, AnomalyEvent, String, TimeWindow> {

    private static final Logger LOG = LoggerFactory.getLogger(StatisticalDetectorFunction.class);

   // Z-score threshold (3 standard deviations = 99.7% confidence)
    private static final double Z_SCORE_THRESHOLD = 3.0;
    
    // Minimum samples required before detecting anomalies
    private static final int MIN_SAMPLES = 10;
    
    // Decay factor for exponential moving average (0.1 = slower adaptation)
    private static final double DECAY_FACTOR = 0.1;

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

            // Only detect if we have enough historical data
            if (baseline.getSampleCount() >= MIN_SAMPLES) {
                double mean = baseline.getMean();
                double stdDev = baseline.getStdDev();

                if (stdDev > 0) {  // Avoid division by zero
                    double zScore = (currentValue - mean) / stdDev;

                    if (Math.abs(zScore) > Z_SCORE_THRESHOLD) {
                        double rawScore = calculateScore(zScore);

                        AnomalyEvent anomaly = AnomalyEvent.builder()
                            .anomalyId(UUID.randomUUID().toString())
                            .detectedAt(Instant.now())
                            .detectorType(AnomalyEvent.DetectorType.STATISTICAL)
                            .anomalySubtype(zScore > 0 ? "HIGH" : "LOW")
                            .serviceName(serviceName)
                            .metricName(metricName)
                            .currentValue(currentValue)
                            .baselineMean(mean)
                            .baselineStdDev(stdDev)
                            .zScore(zScore)
                            .windowStart(context.window().getStart())
                            .windowEnd(context.window().getEnd())
                            .rawScore(rawScore)
                            .description(String.format(
                                "%s shows statistical anomaly: value=%.2f, baseline=%.2f±%.2f, z-score=%.2f",
                                metricName, currentValue, mean, stdDev, zScore
                            ))
                            .build();

                        LOG.info("Statistical anomaly detected: {} on {} - z-score={}",
                            metricName, serviceName, zScore);
                        
                        out.collect(anomaly);
                    }
                }
            }

            // Update baseline with current value
            baseline.update(currentValue, DECAY_FACTOR);
        }

        // Update state
        modelState.update(model);
    }

    /**
     * Calculate metrics from events in the window.
     */
    private Map<String, Double> calculateMetrics(Iterable<ProcessedEvent> events) {
        Map<String, Double> metrics = new HashMap<>();
        Map<String, MetricAccumulator> accumulators = new HashMap<>();

        for (ProcessedEvent event : events) {
            // Process each metric in the event
            for (Map.Entry<String, Object> metricEntry : event.getMetrics().entrySet()) {
                String metricName = metricEntry.getKey();
                Object metricValue = metricEntry.getValue();

                if (metricValue instanceof Number) {
                    double value = ((Number) metricValue).doubleValue();
                    accumulators.computeIfAbsent(metricName, k -> new MetricAccumulator())
                        .addValue(value);
                }
            }
        }

        // Convert accumulators to average values
        for (Map.Entry<String, MetricAccumulator> entry : accumulators.entrySet()) {
            metrics.put(entry.getKey(), entry.getValue().getAverage());
        }

        return metrics;
    }

    /**
     * Calculate anomaly score from z-score.
     * Maps z-score to 1-10 scale.
     */
    private double calculateScore(double zScore) {
        double absZScore = Math.abs(zScore);
        // Map: 3.0 → 1.0, 4.0 → 2.0, 5.0 → 3.0, ..., 10+ → 10.0
        return Math.min(10.0, Math.max(1.0, absZScore - 2.0));
    }

    /**
     * Statistical model storing baseline statistics for each metric.
     */
    public static class StatisticalModel implements Serializable {
        private static final long serialVersionUID = 1L;
        
        private Map<String, BaselineStats> baselines = new HashMap<>();

        public BaselineStats getBaseline(String metricName) {
            return baselines.computeIfAbsent(metricName, k -> new BaselineStats());
        }
    }

    /**
     * Baseline statistics for a single metric using exponential moving average.
     */
    public static class BaselineStats implements Serializable {
        private static final long serialVersionUID = 1L;
        
        private double mean = 0.0;
        private double variance = 0.0;
        private int sampleCount = 0;

        public void update(double newValue, double decayFactor) {
            if (sampleCount == 0) {
                mean = newValue;
                variance = 0.0;
            } else {
                // Exponential moving average
                double delta = newValue - mean;
                mean = mean + decayFactor * delta;
                variance = (1 - decayFactor) * (variance + decayFactor * delta * delta);
            }
            sampleCount++;
        }

        public double getMean() {
            return mean;
        }

        public double getStdDev() {
            return Math.sqrt(variance);
        }

        public int getSampleCount() {
            return sampleCount;
        }
    }

    /**
     * Helper for accumulating metric values.
     */
    private static class MetricAccumulator {
        private double sum = 0.0;
        private int count = 0;

        public void addValue(double value) {
            sum += value;
            count++;
        }

        public double getAverage() {
            return count > 0 ? sum / count : 0.0;
        }
    }
}
