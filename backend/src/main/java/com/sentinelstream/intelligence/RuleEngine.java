package com.sentinelstream.intelligence;

import com.sentinelstream.domain.Incident;
import org.springframework.stereotype.Component;

@Component
public class RuleEngine {

    public String classify(String eventType, String serviceName) {
        if ("LOGIN_FAILURE".equals(eventType)) {
            return "AUTHENTICATION_FAILURE";
        } else if ("API_LATENCY".equals(eventType)) {
            return "PERFORMANCE_DEGRADATION";
        } else if ("ERROR_RATE".equals(eventType)) {
            return "APPLICATION_ERROR";
        }
        return "UNKNOWN";
    }
}
