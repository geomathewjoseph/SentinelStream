package com.sentinelstream.flink.functions;

import com.sentinelstream.flink.models.AnomalyEvent;
import com.sentinelstream.flink.models.IncidentEvent;
import org.apache.flink.api.common.functions.RichMapFunction;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.UUID;

/**
 * Score anomalies and convert to incidents.
 */
public class IncidentScoringFunction extends RichMapFunction<AnomalyEvent, IncidentEvent> {

    @Override
    public IncidentEvent map(AnomalyEvent anomaly) {
        // Calculate final severity
        double severityScore = calculateSeverityScore(anomaly);
        IncidentEvent.Severity severity = determineSeverity(severityScore);
        IncidentEvent.IncidentCategory category = categorizeIncident(anomaly);

        // Create statistics snapshot
        IncidentEvent.StatisticsSnapshot stats = IncidentEvent.StatisticsSnapshot.builder()
                .baseline(anomaly.getBaselineValue() != null ? anomaly.getBaselineValue() : anomaly.getBaselineMean())
                .current(anomaly.getCurrentValue())
                .percentageChange(anomaly.getPercentageChange() != null ? anomaly.getPercentageChange()
                        : anomaly.getPercentageOver())
                .zScore(anomaly.getZScore())
                .build();

        // Create window info
        IncidentEvent.WindowInfo window = IncidentEvent.WindowInfo.builder()
                .start(Instant.ofEpochMilli(anomaly.getWindowStart()))
                .end(Instant.ofEpochMilli(anomaly.getWindowEnd()))
                .durationMinutes(Duration.ofMillis(anomaly.getWindowEnd() - anomaly.getWindowStart()).toMinutes())
                .build();

        // Create contributing anomaly info
        IncidentEvent.AnomalyInfo anomalyInfo = IncidentEvent.AnomalyInfo.builder()
                .detectorType(anomaly.getDetectorType().name())
                .rawScore(anomaly.getRawScore())
                .description(anomaly.getDescription())
                .build();

        return IncidentEvent.builder()
                .incidentId("INC-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase())
                .detectedAt(Instant.now())
                .serviceName(anomaly.getServiceName())
                .category(category)
                .severity(severity)
                .severityScore(severityScore)
                .anomalyType(anomaly.getDetectorType().name())
                .metricName(anomaly.getMetricName())
                .statistics(stats)
                .contributingAnomalies(Collections.singletonList(anomalyInfo))
                .window(window)
                .sampleEventIds(Collections.emptyList())
                .build();
    }

    /**
     * Calculate final severity score (1-10 scale).
     */
    private double calculateSeverityScore(AnomalyEvent anomaly) {
        double baseScore = anomaly.getRawScore() != null ? anomaly.getRawScore() : 5.0;

        // Adjust based on detector type (some are more reliable)
        double detectorWeight = switch (anomaly.getDetectorType()) {
            case THRESHOLD -> 0.8; // Less severe
            case STATISTICAL -> 1.0; // Baseline
            case SPIKE -> 1.2; // More severe
            case CEP -> 1.5; // Most severe (complex pattern)
        };

        return Math.min(10.0, baseScore * detectorWeight);
    }

    /**
     * Determine severity level from score.
     */
    private IncidentEvent.Severity determineSeverity(double score) {
        if (score >= 8.0)
            return IncidentEvent.Severity.CRITICAL;
        if (score >= 6.0)
            return IncidentEvent.Severity.HIGH;
        if (score >= 4.0)
            return IncidentEvent.Severity.MEDIUM;
        return IncidentEvent.Severity.LOW;
    }

    /**
     * Categorize incident based on metric name and event type.
     */
    private IncidentEvent.IncidentCategory categorizeIncident(AnomalyEvent anomaly) {
        String metricName = anomaly.getMetricName() != null ? anomaly.getMetricName().toLowerCase() : "";

        if (metricName.contains("login") || metricName.contains("auth")) {
            return IncidentEvent.IncidentCategory.AUTHENTICATION_FAILURE;
        } else if (metricName.contains("latency") || metricName.contains("response_time")) {
            return IncidentEvent.IncidentCategory.API_LATENCY;
        } else if (metricName.contains("traffic") || metricName.contains("request")) {
            return IncidentEvent.IncidentCategory.TRAFFIC_BURST;
        } else if (metricName.contains("error")) {
            return IncidentEvent.IncidentCategory.APPLICATION_ERROR;
        } else if (metricName.contains("sensor")) {
            return IncidentEvent.IncidentCategory.SENSOR_DELAY;
        }

        return IncidentEvent.IncidentCategory.UNKNOWN;
    }
}
