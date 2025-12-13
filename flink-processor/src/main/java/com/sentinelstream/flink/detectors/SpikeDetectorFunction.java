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
 * Spike detector for identifying sudden rate changes.
 * Detects both spikes (sudden increases) and drops (sudden decreases).
 */
public class SpikeDetectorFunction
        extends ProcessWindowFunction<ProcessedEvent, AnomalyEvent, String, TimeWindow> {

    private static final Logger LOG = LoggerFactory.getLogger(SpikeDetectorFunction.class);

    // Spike thresholds
    private static final double SPIKE_THRESHOLD = 3.0; // 3x increase = spike
    private static final double DROP_THRESHOLD = 0.33; // 1/3 decrease = drop

    // Exponential moving average factor
    private static final double EMA_FACTOR = 0.2; // 20% weight to new value

    private transient ValueState<Map<String, Double>> baselineState;

    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<Map<String, Double>> descriptor = new ValueStateDescriptor<>("spike-baseline",
                (Class<Map<String, Double>>) (Class<?>) HashMap.class);
        baselineState = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void process(
            String serviceName,
            Context context,
            Iterable<ProcessedEvent> events,
            Collector<AnomalyEvent> out) throws Exception {

        // Calculate current window rates
        Map<String, Double> currentRates = calculateRates(events, context.window());

        // Get baseline rates
        Map<String, Double> baseline = baselineState.value();
        if (baseline == null) {
            baseline = new HashMap<>();
        }

        // Detect spikes and drops
        for (Map.Entry<String, Double> entry : currentRates.entrySet()) {
            String metricName = entry.getKey();
            double currentRate = entry.getValue();
            double baselineRate = baseline.getOrDefault(metricName, currentRate);

            if (baselineRate > 0) { // Avoid division by zero
                double ratio = currentRate / baselineRate;

                // Detect spike (significant increase)
                if (ratio >= SPIKE_THRESHOLD) {
                    double percentageChange = (ratio - 1.0) * 100.0;
                    double rawScore = calculateSpikeScore(ratio);

                    AnomalyEvent anomaly = AnomalyEvent.builder()
                            .anomalyId(UUID.randomUUID().toString())
                            .detectedAt(Instant.now())
                            .detectorType(AnomalyEvent.DetectorType.SPIKE)
                            .anomalySubtype("INCREASE")
                            .serviceName(serviceName)
                            .metricName(metricName)
                            .currentValue(currentRate)
                            .baselineValue(baselineRate)
                            .changeRatio(ratio)
                            .percentageChange(percentageChange)
                            .windowStart(context.window().getStart())
                            .windowEnd(context.window().getEnd())
                            .rawScore(rawScore)
                            .description(String.format(
                                    "%s spiked %.1fx: from %.2f to %.2f (%.1f%% increase)",
                                    metricName, ratio, baselineRate, currentRate, percentageChange))
                            .build();

                    LOG.info("Spike detected: {} on {} - {}x increase",
                            metricName, serviceName, ratio);

                    out.collect(anomaly);
                }
                // Detect drop (significant decrease)
                else if (ratio <= DROP_THRESHOLD) {
                    double percentageChange = (1.0 - ratio) * 100.0;
                    double rawScore = calculateDropScore(ratio);

                    AnomalyEvent anomaly = AnomalyEvent.builder()
                            .anomalyId(UUID.randomUUID().toString())
                            .detectedAt(Instant.now())
                            .detectorType(AnomalyEvent.DetectorType.SPIKE)
                            .anomalySubtype("DROP")
                            .serviceName(serviceName)
                            .metricName(metricName)
                            .currentValue(currentRate)
                            .baselineValue(baselineRate)
                            .changeRatio(ratio)
                            .percentageChange(percentageChange)
                            .windowStart(context.window().getStart())
                            .windowEnd(context.window().getEnd())
                            .rawScore(rawScore)
                            .description(String.format(
                                    "%s dropped to %.1fx: from %.2f to %.2f (%.1f%% decrease)",
                                    metricName, ratio, baselineRate, currentRate, percentageChange))
                            .build();

                    LOG.info("Drop detected: {} on {} - {}% decrease",
                            metricName, serviceName, percentageChange);

                    out.collect(anomaly);
                }
            }

            // Update baseline using exponential moving average
            double updatedBaseline = baselineRate * (1 - EMA_FACTOR) + currentRate * EMA_FACTOR;
            baseline.put(metricName, updatedBaseline);
        }

        // Update state
        baselineState.update(baseline);
    }

    /**
     * Calculate metric rates from events in the window.
     */
    private Map<String, Double> calculateRates(Iterable<ProcessedEvent> events, TimeWindow window) {
        Map<String, RateAccumulator> accumulators = new HashMap<>();

        long windowDurationMillis = window.getEnd() - window.getStart();
        double windowDurationMinutes = windowDurationMillis / 60000.0;

        for (ProcessedEvent event : events) {
            // Count events by type
            String eventType = event.getEventType();
            accumulators.computeIfAbsent(eventType + "_rate", k -> new RateAccumulator())
                    .increment();

            // Process metric values
            for (Map.Entry<String, Object> metricEntry : event.getMetrics().entrySet()) {
                String metricName = metricEntry.getKey();
                Object metricValue = metricEntry.getValue();

                if (metricValue instanceof Number) {
                    double value = ((Number) metricValue).doubleValue();
                    accumulators.computeIfAbsent(metricName + "_rate", k -> new RateAccumulator())
                            .addValue(value);
                }
            }
        }

        // Convert counts to rates (per minute)
        Map<String, Double> rates = new HashMap<>();
        for (Map.Entry<String, RateAccumulator> entry : accumulators.entrySet()) {
            double rate = entry.getValue().getRate(windowDurationMinutes);
            rates.put(entry.getKey(), rate);
        }

        return rates;
    }

    /**
     * Calculate score for spike (1-10 scale).
     */
    private double calculateSpikeScore(double ratio) {
        // Logarithmic scaling: 3x = ~5.0, 10x = ~10.0
        return Math.min(10.0, Math.log(ratio) / Math.log(2.0));
    }

    /**
     * Calculate score for drop (1-10 scale).
     */
    private double calculateDropScore(double ratio) {
        // Inverse ratio: 0.33 = 3x drop
        double inverseRatio = 1.0 / ratio;
        return Math.min(10.0, Math.log(inverseRatio) / Math.log(2.0));
    }

    /**
     * Helper for accumulating rates.
     */
    private static class RateAccumulator implements Serializable {
        private static final long serialVersionUID = 1L;

        private double sum = 0.0;
        private int count = 0;

        public void increment() {
            count++;
        }

        public void addValue(double value) {
            sum += value;
            count++;
        }

        public double getRate(double durationMinutes) {
            if (durationMinutes <= 0)
                return 0.0;
            return (count > 0 ? sum : count) / durationMinutes;
        }
    }
}
