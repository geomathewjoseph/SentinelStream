package com.sentinelstream.flink.models;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Raw event received from Kafka (ingested by NiFi).
 * Represents the initial data structure before processing.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RawEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    @JsonProperty("timestamp")
    @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss'Z'", timezone = "UTC")
    private Instant timestamp;

    @JsonProperty("serviceName")
    private String serviceName;

    @JsonProperty("eventType")
    private String eventType;

    @JsonProperty("severity")
    private String severity;

    @JsonProperty("userId")
    private String userId;

    @JsonProperty("metadata")
    @Builder.Default
    private Map<String, String> metadata = new HashMap<>();

    @JsonProperty("metrics")
    @Builder.Default
    private Map<String, Object> metrics = new HashMap<>();

    /**
     * Get metric value as double, with default if not present.
     */
    public double getMetricValue(String metricName, double defaultValue) {
        Object value = metrics.get(metricName);
        if (value instanceof Number) {
            return ((Number) value).doubleValue();
        }
        return defaultValue;
    }

    /**
     * Extract event timestamp for watermark assignment.
     */
    public long getEventTime() {
        return timestamp != null ? timestamp.toEpochMilli() : System.currentTimeMillis();
    }
}
