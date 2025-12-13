package com.sentinelstream.intelligence;

import com.sentinelstream.domain.Incident;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class RecommendationEngine {

    public List<String> getRecommendations(Incident incident) {
        String category = incident.getCategory();

        if ("AUTHENTICATION_FAILURE".equals(category)) {
            return List.of(
                    "Check authentication service logs for error patterns",
                    "Verify if IP blocking is active",
                    "Review recent deployment changes");
        } else if ("PERFORMANCE_DEGRADATION".equals(category)) {
            return List.of(
                    "Check database connection pool status",
                    "Review CPU and Memory usage",
                    "Check for recent high-traffic endpoints");
        }

        return List.of("Investigate application logs", "Check service health status");
    }
}
