package com.sentinelstream.flink.models;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Final incident event sent to Kafka for backend processing.
 * Aggregates multiple anomalies and includes severity scoring.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class IncidentEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    @JsonProperty("incidentId")
    private String incidentId;

    @JsonProperty("detectedAt")
    @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss'Z'", timezone = "UTC")
    private Instant detectedAt;

    @JsonProperty("serviceName")
    private String serviceName;

    @JsonProperty("category")
    private IncidentCategory category;

    @JsonProperty("severity")
    private Severity severity;

    @JsonProperty("severityScore")
    private Double severityScore;

    @JsonProperty("anomalyType")
    private String anomalyType;

    @JsonProperty("metricName")
    private String metricName;

    @JsonProperty("statistics")
    private StatisticsSnapshot statistics;

    @JsonProperty("contributingAnomalies")
    @Builder.Default
    private List<AnomalyInfo> contributingAnomalies = new ArrayList<>();

    @JsonProperty("window")
    private WindowInfo window;

    @JsonProperty("sampleEventIds")
    @Builder.Default
    private List<String> sampleEventIds = new ArrayList<>();

    /**
     * Incident category enum.
     */
    public enum IncidentCategory {
        AUTHENTICATION_FAILURE,
        API_LATENCY,
        TRAFFIC_BURST,
        APPLICATION_ERROR,
        SENSOR_DELAY,
        SUSPICIOUS_ACTIVITY,
        UNKNOWN
    }

    /**
     * Severity levels.
     */
    public enum Severity {
        CRITICAL,
        HIGH,
        MEDIUM,
        LOW
    }

    /**
     * Statistics snapshot.
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class StatisticsSnapshot implements Serializable {
        private Double baseline;
        private Double current;
        private Double percentageChange;
        private Double zScore;
    }

    /**
     * Contributing anomaly information.
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class AnomalyInfo implements Serializable {
        private String detectorType;
        private Double rawScore;
        private String description;
    }

    /**
     * Window information.
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class WindowInfo implements Serializable {
        @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss'Z'", timezone = "UTC")
        private Instant start;
        
        @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss'Z'", timezone = "UTC")
        private Instant end;
        
        private Long durationMinutes;
    }
}
