package com.sentinelstream.controller;

import com.sentinelstream.service.IncidentService;
import com.sentinelstream.domain.Incident;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/test")
public class TestController {

    private final IncidentService incidentService;

    public TestController(IncidentService incidentService) {
        this.incidentService = incidentService;
    }

    @PostMapping("/inject-event")
    public ResponseEntity<?> injectEvent(@RequestBody Map<String, Object> payload) {
        // Mocking an incident creation for testing purposes
        Incident incident = new Incident();
        incident.setIncidentId("INC-" + UUID.randomUUID().toString().substring(0, 8));
        incident.setTitle("Test Incident: " + payload.get("eventType"));
        incident.setDescription("Manually injected test event for " + payload.get("service"));
        incident.setSeverity(Incident.Severity.CRITICAL);
        incident.setStatus(Incident.Status.ACTIVE);
        incident.setAffectedService((String) payload.get("service"));
        incident.setDetectedAt(Instant.now());
        incident.setCategory("TEST_EVENT");

        incidentService.saveIncident(incident);

        return ResponseEntity.ok(Map.of("message", "Test incident injected", "incidentId", incident.getIncidentId()));
    }
}
