package com.sentinelstream.flink.models;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Processed event after enrichment and normalization.
 * Contains additional context and metadata for detection.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ProcessedEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    // Original fields
    private Instant timestamp;
    private String serviceName;
    private String eventType;
    private String severity;
    private String userId;
    
    @Builder.Default
    private Map<String, String> metadata = new HashMap<>();
    
    @Builder.Default
    private Map<String, Object> metrics = new HashMap<>();

    // Enriched fields
    private String geoLocation;
    private String userAgent;
    private String sessionId;
    private Instant processingTime;
    
    // Service metadata from lookup
    private ServiceCriticality serviceCriticality;
    private String teamOwner;
    
    /**
     * Get metric value as double with default.
     */
    public double getMetricValue(String metricName, double defaultValue) {
        Object value = metrics.get(metricName);
        if (value instanceof Number) {
            return ((Number) value).doubleValue();
        }
        return defaultValue;
    }

    /**
     * Service criticality levels.
     */
    public enum ServiceCriticality {
        CRITICAL,  // Payment, auth
        HIGH,      // Core business functions
        MEDIUM,    // Supporting services
        LOW        // Analytics, logging
    }
}
