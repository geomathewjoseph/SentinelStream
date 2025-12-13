package com.sentinelstream.flink.models;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;

/**
 * Anomaly event detected by one of the detection algorithms.
 * Multiple anomalies may be detected for the same window.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AnomalyEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    private String anomalyId;
    private Instant detectedAt;
    
    // Detector information
    private DetectorType detectorType;
    private String anomalySubtype;
    
    // Service and metric info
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
    
    // Scoring (1-10 scale)
    private Double rawScore;
    
    private String description;

    /**
     * Detector type enum.
     */
    public enum DetectorType {
        THRESHOLD,      // Simple threshold crossing
        STATISTICAL,    // Z-score based
        SPIKE,          // Rate of change
        CEP             // Complex event pattern
    }
}
