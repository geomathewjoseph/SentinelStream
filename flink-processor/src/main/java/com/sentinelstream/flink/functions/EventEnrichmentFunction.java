package com.sentinelstream.flink.functions;

import com.sentinelstream.flink.models.ProcessedEvent;
import com.sentinelstream.flink.models.RawEvent;
import org.apache.flink.api.common.functions.RichMapFunction;

import java.time.Instant;

/**
 * Enrich raw events with additional context and metadata.
 */
public class EventEnrichmentFunction extends RichMapFunction<RawEvent, ProcessedEvent> {

    @Override
    public ProcessedEvent map(RawEvent rawEvent) {
        return ProcessedEvent.builder()
                .timestamp(rawEvent.getTimestamp())
                .serviceName(rawEvent.getServiceName())
                .eventType(rawEvent.getEventType())
                .severity(rawEvent.getSeverity() != null ? rawEvent.getSeverity() : "INFO")
                .userId(rawEvent.getUserId())
                .metadata(rawEvent.getMetadata())
                .metrics(rawEvent.getMetrics())
                .processingTime(Instant.now())
                // Add enriched fields (could lookup from external service)
                .serviceCriticality(determineServiceCriticality(rawEvent.getServiceName()))
                .teamOwner(determineTeamOwner(rawEvent.getServiceName()))
                .build();
    }

    /**
     * Determine service criticality based on service name.
     */
    private ProcessedEvent.ServiceCriticality determineServiceCriticality(String serviceName) {
        if (serviceName == null)
            return ProcessedEvent.ServiceCriticality.LOW;

        if (serviceName.contains("payment") || serviceName.contains("auth")) {
            return ProcessedEvent.ServiceCriticality.CRITICAL;
        } else if (serviceName.contains("api") || serviceName.contains("core")) {
            return ProcessedEvent.ServiceCriticality.HIGH;
        } else if (serviceName.contains("analytics") || serviceName.contains("log")) {
            return ProcessedEvent.ServiceCriticality.LOW;
        }
        return ProcessedEvent.ServiceCriticality.MEDIUM;
    }

    /**
     * Determine team owner (could be looked up from database/config).
     */
    private String determineTeamOwner(String serviceName) {
        if (serviceName == null)
            return "platform-team";

        if (serviceName.contains("auth"))
            return "security-team";
        if (serviceName.contains("payment"))
            return "payments-team";
        if (serviceName.contains("api"))
            return "backend-team";

        return "platform-team";
    }
}
