package com.sentinelstream.controller;

import com.sentinelstream.domain.Incident;
import com.sentinelstream.service.IncidentService;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/incidents")
@RequiredArgsConstructor
public class IncidentController {

    private final IncidentService incidentService;

    @GetMapping
    public ResponseEntity<Page<Incident>> getIncidents(
            @RequestParam(required = false) Incident.Status status,
            @RequestParam(required = false) Incident.Severity severity,
            Pageable pageable) {
        return ResponseEntity.ok(incidentService.getIncidents(status, severity, pageable));
    }

    @GetMapping("/{incidentId}")
    public ResponseEntity<Incident> getIncident(@PathVariable String incidentId) {
        return incidentService.getIncidentById(incidentId)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @PutMapping("/{incidentId}/status")
    public ResponseEntity<Incident> updateStatus(
            @PathVariable String incidentId,
            @RequestBody UpdateStatusRequest request) {
        return ResponseEntity.ok(incidentService.updateStatus(incidentId, request.status()));
    }

    public record UpdateStatusRequest(Incident.Status status) {
    }
}
