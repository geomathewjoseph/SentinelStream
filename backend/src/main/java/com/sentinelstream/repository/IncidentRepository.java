package com.sentinelstream.repository;

import com.sentinelstream.domain.Incident;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Repository
public interface IncidentRepository extends JpaRepository<Incident, Long> {

    Optional<Incident> findByIncidentId(String incidentId);

    List<Incident> findByStatus(Incident.Status status);

    Page<Incident> findByStatusAndSeverity(
            Incident.Status status,
            Incident.Severity severity,
            Pageable pageable);

    List<Incident> findByAffectedService(String affectedService);

    @Query("SELECT i FROM Incident i WHERE i.detectedAt >= :startTime AND i.detectedAt <= :endTime")
    List<Incident> findIncidentsBetween(
            @Param("startTime") Instant startTime,
            @Param("endTime") Instant endTime);

    @Query("SELECT i FROM Incident i WHERE i.status = :status ORDER BY i.severityScore DESC")
    List<Incident> findTopBySeverityScore(@Param("status") Incident.Status status, Pageable pageable);

    long countByStatusAndSeverity(Incident.Status status, Incident.Severity severity);
}
