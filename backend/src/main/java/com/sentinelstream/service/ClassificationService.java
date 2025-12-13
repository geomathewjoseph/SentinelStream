package com.sentinelstream.service;

import com.sentinelstream.domain.Incident;
import com.sentinelstream.intelligence.RecommendationEngine;
import com.sentinelstream.intelligence.RuleEngine;
import com.sentinelstream.intelligence.SeverityScorer;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@RequiredArgsConstructor
public class ClassificationService {

    private final RuleEngine ruleEngine;
    private final SeverityScorer severityScorer;
    private final RecommendationEngine recommendationEngine;

    public void enrichIncident(Incident incident) {
        // Classify category
        String category = ruleEngine.classify(
                (String) incident.getMetadata().get("eventType"),
                incident.getAffectedService());
        incident.setCategory(category);

        // Calculate severity
        double score = incident.getSeverityScore() != null ? incident.getSeverityScore() : 0.0;
        Incident.Severity severity = severityScorer.determineSeverity(score);
        incident.setSeverity(severity);

        // Add recommendations to metadata
        List<String> recommendations = recommendationEngine.getRecommendations(incident);
        incident.getMetadata().put("recommendations", recommendations);
    }
}
