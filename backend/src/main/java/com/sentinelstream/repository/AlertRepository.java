package com.sentinelstream.repository;

import com.sentinelstream.domain.Alert;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface AlertRepository extends JpaRepository<Alert, Long> {
    List<Alert> findByIncidentId(String incidentId);

    List<Alert> findByStatus(Alert.Status status);
}
