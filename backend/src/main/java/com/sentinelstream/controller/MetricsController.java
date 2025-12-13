package com.sentinelstream.controller;

import com.sentinelstream.domain.Incident;
import com.sentinelstream.repository.IncidentRepository;
import lombok.Builder;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.util.List;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api/metrics")
@RequiredArgsConstructor
public class MetricsController {

    private final IncidentRepository incidentRepository;

    @GetMapping("/health")
    public ResponseEntity<SystemHealth> getSystemHealth() {
        OperatingSystemMXBean osBean = ManagementFactory.getOperatingSystemMXBean();
        double cpuLoad = 0.0;
        double memoryUsage = 0.0;

        if (osBean instanceof com.sun.management.OperatingSystemMXBean) {
            com.sun.management.OperatingSystemMXBean sunOsBean = (com.sun.management.OperatingSystemMXBean) osBean;
            cpuLoad = sunOsBean.getCpuLoad() * 100;
            long totalMem = sunOsBean.getTotalMemorySize();
            long freeMem = sunOsBean.getFreeMemorySize();
            memoryUsage = ((double) (totalMem - freeMem) / totalMem) * 100;
        }

        File root = new File("/");
        long totalSpace = root.getTotalSpace();
        long freeSpace = root.getFreeSpace();
        double storageUsage = ((double) (totalSpace - freeSpace) / totalSpace) * 100;

        return ResponseEntity.ok(SystemHealth.builder()
                .cpuUsage(Math.max(0, Math.min(100, cpuLoad))) // Clamp between 0-100
                .memoryUsage(Math.max(0, Math.min(100, memoryUsage)))
                .storageUsage(Math.max(0, Math.min(100, storageUsage)))
                .build());
    }

    @GetMapping("/activity")
    public ResponseEntity<List<ActivityItem>> getRecentActivity() {
        // Fetch last 5 incidents as "activity"
        List<Incident> recentIncidents = incidentRepository.findAll(
                PageRequest.of(0, 5, Sort.by(Sort.Direction.DESC, "detectedAt"))).getContent();

        List<ActivityItem> activity = recentIncidents.stream()
                .map(incident -> ActivityItem.builder()
                        .description(
                                String.format("%s detected on %s", incident.getTitle(), incident.getAffectedService()))
                        .time(incident.getDetectedAt().toString())
                        .severity(incident.getSeverity().name())
                        .build())
                .collect(Collectors.toList());

        return ResponseEntity.ok(activity);
    }

    @Data
    @Builder
    public static class SystemHealth {
        private double cpuUsage;
        private double memoryUsage;
        private double storageUsage;
    }

    @Data
    @Builder
    public static class ActivityItem {
        private String description;
        private String time;
        private String severity;
    }
}
