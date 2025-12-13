package com.sentinelstream.service;

import com.sentinelstream.domain.Incident;
import com.sentinelstream.repository.IncidentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Service
@RequiredArgsConstructor
@Slf4j
public class IncidentService {

    private final IncidentRepository incidentRepository;

    @Transactional
    public Incident saveIncident(Incident incident) {
        log.info("Saving incident: {}", incident.getIncidentId());
        return incidentRepository.save(incident);
    }

    @Transactional(readOnly = true)
    public Optional<Incident> getIncidentById(String incidentId) {
        return incidentRepository.findByIncidentId(incidentId);
    }

    @Transactional(readOnly = true)
    public Page<Incident> getIncidents(Incident.Status status, Incident.Severity severity, Pageable pageable) {
        if (status != null && severity != null) {
            return incidentRepository.findByStatusAndSeverity(status, severity, pageable);
        }
        return incidentRepository.findAll(pageable);
    }

    @Transactional
    public Incident updateStatus(String incidentId, Incident.Status status) {
        Incident incident = incidentRepository.findByIncidentId(incidentId)
                .orElseThrow(() -> new RuntimeException("Incident not found: " + incidentId));

        incident.setStatus(status);
        if (status == Incident.Status.RESOLVED) {
            incident.setResolvedAt(Instant.now());
        }

        return incidentRepository.save(incident);
    }
}
