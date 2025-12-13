package com.sentinelstream.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
public class HomeController {

    @GetMapping("/")
    public ResponseEntity<Map<String, String>> home() {
        return ResponseEntity.ok(Map.of(
                "message", "Welcome to SentinelStream API",
                "status", "online",
                "endpoints", "/api/incidents",
                "monitoring", "/actuator/health"));
    }
}
