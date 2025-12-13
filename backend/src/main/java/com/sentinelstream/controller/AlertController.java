package com.sentinelstream.controller;

import com.sentinelstream.domain.Alert;
import com.sentinelstream.repository.AlertRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/alerts")
@RequiredArgsConstructor
public class AlertController {

    private final AlertRepository alertRepository;

    @GetMapping
    public ResponseEntity<List<Alert>> getAlerts(
            @RequestParam(required = false) Alert.Status status) {
        if (status != null) {
            return ResponseEntity.ok(alertRepository.findByStatus(status));
        }
        return ResponseEntity.ok(alertRepository.findAll());
    }
}
