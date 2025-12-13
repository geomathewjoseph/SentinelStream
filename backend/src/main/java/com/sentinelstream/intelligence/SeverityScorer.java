package com.sentinelstream.intelligence;

import com.sentinelstream.domain.Incident;
import org.springframework.stereotype.Component;

@Component
public class SeverityScorer {

    public double calculateScore(double rawScore, double frequency, String serviceCriticality) {
        // Simple scoring logic for now
        double criticalityWeight = switch (serviceCriticality) {
            case "CRITICAL" -> 1.5;
            case "HIGH" -> 1.2;
            case "MEDIUM" -> 1.0;
            default -> 0.8;
        };

        return rawScore * criticalityWeight + (frequency * 0.1);
    }

    public Incident.Severity determineSeverity(double score) {
        if (score >= 8.0)
            return Incident.Severity.CRITICAL;
        if (score >= 6.0)
            return Incident.Severity.HIGH;
        if (score >= 4.0)
            return Incident.Severity.MEDIUM;
        return Incident.Severity.LOW;
    }
}
