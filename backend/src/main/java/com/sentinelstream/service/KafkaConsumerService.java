package com.sentinelstream.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinelstream.domain.Incident;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaConsumerService {

    private final IncidentService incidentService;
    private final ClassificationService classificationService;
    private final NotificationService notificationService;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "incidents", groupId = "sentinel-backend")
    public void consumeIncident(String message) {
        try {
            log.info("Received incident message: {}", message);

            com.fasterxml.jackson.databind.JsonNode json = objectMapper.readTree(message);
            Incident incident = new Incident();

            // Map ID
            if (json.has("incidentId")) {
                incident.setIncidentId(json.get("incidentId").asText());
            } else {
                incident.setIncidentId("INC-" + java.util.UUID.randomUUID().toString().substring(0, 8));
            }

            // Map Service
            String serviceName = json.has("serviceName") ? json.get("serviceName").asText() : "Unknown Service";
            incident.setAffectedService(serviceName);

            // Map Title (Required)
            String anomalyType = json.has("anomalyType") ? json.get("anomalyType").asText() : "Anomaly";
            incident.setTitle(String.format("%s detected on %s", anomalyType, serviceName));

            // Map Description
            if (json.has("contributingAnomalies") && json.get("contributingAnomalies").isArray()
                    && json.get("contributingAnomalies").size() > 0) {
                incident.setDescription(json.get("contributingAnomalies").get(0).get("description").asText());
            } else {
                incident.setDescription("Automated incident detected by Flink.");
            }

            // Map Timestamp
            if (json.has("detectedAt")) {
                incident.setDetectedAt(java.time.Instant.parse(json.get("detectedAt").asText()));
            } else {
                incident.setDetectedAt(java.time.Instant.now());
            }

            // Map Severity Score
            if (json.has("severityScore")) {
                incident.setSeverityScore(json.get("severityScore").asDouble());
            }

            // Map Metadata
            java.util.Map<String, Object> metadata = objectMapper.convertValue(json, java.util.Map.class);
            incident.setMetadata(metadata);

            // Enrich and Save
            classificationService.enrichIncident(incident);
            Incident savedIncident = incidentService.saveIncident(incident);
            notificationService.sendAlert(savedIncident);

        } catch (Exception e) {
            log.error("Error processing incident message", e);
        }
    }
}
