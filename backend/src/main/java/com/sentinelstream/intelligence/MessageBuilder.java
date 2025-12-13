package com.sentinelstream.intelligence;

import com.sentinelstream.domain.Incident;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class MessageBuilder {

    public String buildHumanReadableMessage(Incident incident) {
        Map<String, Object> metadata = incident.getMetadata();
        String eventType = (String) metadata.getOrDefault("eventType", "Unknown Event");

        return String.format(
                "🚨 **%s Detected** on service `%s`\n" +
                        "Severity: %s (Score: %.2f)\n" +
                        "Description: %s\n",
                incident.getTitle(),
                incident.getAffectedService(),
                incident.getSeverity(),
                incident.getSeverityScore(),
                incident.getDescription());
    }
}
