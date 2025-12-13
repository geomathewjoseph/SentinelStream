package com.sentinelstream.service;

import com.sentinelstream.domain.Alert;
import com.sentinelstream.domain.Incident;
import com.sentinelstream.intelligence.MessageBuilder;
import com.sentinelstream.repository.AlertRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;

@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationService {

    private final AlertRepository alertRepository;
    private final MessageBuilder messageBuilder;

    public void sendAlert(Incident incident) {
        String message = messageBuilder.buildHumanReadableMessage(incident);

        // Simulate sending alert to Slack
        log.info("Sending alert for incident {}: {}", incident.getIncidentId(), message);

        Alert alert = Alert.builder()
                .incident(incident)
                .incidentId(incident.getIncidentId())
                .channel(Alert.Channel.SLACK)
                .recipient("#incidents")
                .message(message)
                .status(Alert.Status.SENT)
                .sentAt(Instant.now())
                .build();

        alertRepository.save(alert);
    }
}
