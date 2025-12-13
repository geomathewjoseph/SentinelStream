# SentinelStream API Specification

## Overview

The SentinelStream API provides access to incidents, alerts, and metrics. It is built using REST principles and returns JSON responses.

**Base URL**: `http://localhost:8090/api`

## Authentication

Currently, the API is open for internal use. Future versions will implement JWT authentication.

## Endpoints

### 1. Incidents

#### List Incidents
Retrieves a paginated list of incidents with optional filtering.

- **GET** `/incidents`

**Query Parameters:**
- `status` (optional): Filter by status (`ACTIVE`, `ACKNOWLEDGED`, `RESOLVED`)
- `severity` (optional): Filter by severity (`CRITICAL`, `HIGH`, `MEDIUM`, `LOW`)
- `service` (optional): Filter by affected service name
- `page` (optional): Page number (default: 0)
- `size` (optional): Page size (default: 20)

**Response:**
```json
{
  "content": [
    {
      "incidentId": "INC-2024-001",
      "severity": "HIGH",
      "title": "Login Failure Spike",
      "status": "ACTIVE",
      "detectedAt": "2024-12-03T10:00:00Z"
    }
  ],
  "totalPages": 5,
  "totalElements": 100
}
```

#### Get Incident Details
Retrieves full details for a specific incident.

- **GET** `/incidents/{incidentId}`

**Response:**
```json
{
  "incidentId": "INC-2024-001",
  "severity": "HIGH",
  "category": "AUTHENTICATION_FAILURE",
  "title": "Login Failure Spike",
  "description": "...",
  "metrics": { ... },
  "recommendedActions": [ ... ]
}
```

#### Update Incident Status
- **PUT** `/incidents/{incidentId}/status`

**Request Body:**
```json
{
  "status": "ACKNOWLEDGED",
  "comment": "Investigating issue"
}
```

### 2. Metrics

#### Get System Metrics
- **GET** `/metrics/summary`

**Response:**
```json
{
  "activeIncidents": 5,
  "eventsProcessedLastHour": 150000,
  "averageDetectionLatency": 1.2
}
```

### 3. Test/Debug

#### Inject Test Event
Manually inject an event into the processing pipeline (Dev only).

- **POST** `/test/inject-event`

**Request Body:**
```json
{
  "eventType": "LOGIN_FAILURE",
  "service": "auth-service",
  "count": 10
}
```
