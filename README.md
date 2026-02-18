# 🛡️ SentinelStream

**Real-time Incident Detection & Monitoring Platform**

[![GitHub](https://img.shields.io/badge/GitHub-geomathewjoseph-blue?logo=github)](https://github.com/geomathewjoseph)
[![Docker](https://img.shields.io/badge/Docker-Ready-blue?logo=docker)](https://www.docker.com/)
[![License](https://img.shields.io/badge/License-MIT-green)](LICENSE)

SentinelStream is an enterprise-grade, real-time incident detection and monitoring system built using the **Kappa Architecture**. It leverages Apache Kafka for event streaming, Apache Flink for stream processing, and a modern React dashboard for visualization.

---

## 📸 Screenshots

### Dashboard View
![Dashboard](docs/screenshots/dashboard.png)
*Main dashboard showing system health, live incidents, and recent activity*

### Services View
![Services](docs/screenshots/services.png)
*Service status monitoring with real-time incident correlation*

### Logs View
![Logs](docs/screenshots/logs.png)
*Searchable system logs with severity filtering*

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              SENTINELSTREAM                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│   ┌──────────────┐    ┌──────────────┐    ┌──────────────────────────────┐  │
│   │  Data Sources│    │  Apache NiFi │    │         Apache Kafka         │  │
│   │  (Logs, APIs)│───▶│  (Ingestion) │───▶│     (Event Streaming)        │  │
│   └──────────────┘    └──────────────┘    └──────────────┬───────────────┘  │
│                                                          │                   │
│                                           ┌──────────────▼───────────────┐  │
│                                           │        Apache Flink          │  │
│                                           │   (Stream Processing)        │  │
│                                           │  ┌─────────────────────────┐ │  │
│                                           │  │ Anomaly Detection       │ │  │
│                                           │  │ • Threshold Detection   │ │  │
│                                           │  │ • Statistical Analysis  │ │  │
│                                           │  │ • Spike Detection       │ │  │
│                                           │  └─────────────────────────┘ │  │
│                                           └──────────────┬───────────────┘  │
│                                                          │                   │
│   ┌──────────────────────────────────────────────────────▼───────────────┐  │
│   │                        Spring Boot Backend                            │  │
│   │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  │  │
│   │  │ Incident API│  │ Metrics API │  │ Health API  │  │ Activity API│  │  │
│   │  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────┘  │  │
│   └──────────────────────────────┬───────────────────────────────────────┘  │
│                                  │                                           │
│   ┌──────────────────────────────▼───────────────────────────────────────┐  │
│   │                        React Dashboard                                │  │
│   │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  │  │
│   │  │  Dashboard  │  │  Services   │  │    Logs     │  │  Metrics    │  │  │
│   │  │    View     │  │    View     │  │    View     │  │   Charts    │  │  │
│   │  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────┘  │  │
│   └──────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│   ┌────────────────┐  ┌────────────────┐  ┌────────────────┐                │
│   │   PostgreSQL   │  │     Redis      │  │   Prometheus   │                │
│   │   (Database)   │  │    (Cache)     │  │   (Metrics)    │                │
│   └────────────────┘  └────────────────┘  └────────────────┘                │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 🚀 Quick Start

### Prerequisites
- Docker Desktop installed and running
- Docker Compose v2+
- 8GB+ RAM recommended

### Start All Services

```bash
# Clone the repository
git clone https://github.com/geomathewjoseph/SentinelStream.git
cd SentinelStream

# Start all services
docker-compose up -d

# Wait for services to initialize (~2 minutes)
```

### Access Points

| Service | URL | Credentials |
|---------|-----|-------------|
| **Dashboard** | http://localhost | - |
| **Backend API** | http://localhost:8090/api | admin/password |
| **Apache NiFi** | http://localhost:8080/nifi | admin/sentinelstream123 |
| **Flink Dashboard** | http://localhost:8081 | - |
| **Grafana** | http://localhost:3000 | admin/sentinelstream |
| **Prometheus** | http://localhost:9090 | - |

---

## 📡 API Reference

### Incidents API

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/incidents` | GET | List all incidents |
| `/api/incidents/{id}` | GET | Get incident by ID |
| `/api/incidents/{id}/status` | PUT | Update incident status |

### Metrics API

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/metrics/health` | GET | System health metrics |
| `/api/metrics/activity` | GET | Recent activity feed |

### Test API

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/test/inject-event` | POST | Inject test incident |

**Example: Inject Test Incident**
```powershell
$headers = @{ Authorization = "Basic " + [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("admin:password")) }
Invoke-RestMethod -Uri "http://localhost:8090/api/test/inject-event" -Method Post -Headers $headers -ContentType "application/json" -Body '{}'
```

---

## 🎨 Features

### Real-Time Monitoring
- **2-second polling** for near real-time updates
- Live incident feed with severity-based filtering
- CPU/Memory trend charts using Recharts

### Theme Support
- 🌙 **Dark mode** (default)
- ☀️ **Light mode** with toggle button

### Browser Notifications
- 🔔 Click the bell icon to enable
- Alerts for CRITICAL incidents

### Dynamic Data
- Services list derived from real incident data
- No hardcoded or simulated data

---

## 🛠️ Technology Stack

| Layer | Technology |
|-------|------------|
| **Frontend** | React 19, TypeScript, Recharts, Lucide Icons |
| **Backend** | Spring Boot 3, Java 17 |
| **Stream Processing** | Apache Flink 1.18 |
| **Data Ingestion** | Apache NiFi 1.24 |
| **Messaging** | Apache Kafka 7.5 |
| **Database** | PostgreSQL 15 |
| **Cache** | Redis 7.2 |
| **Monitoring** | Prometheus, Grafana |
| **Container** | Docker, Docker Compose |

---

## 📁 Project Structure

```
SentinelStream/
├── backend/              # Spring Boot API
├── frontend/             # React Dashboard
├── flink-processor/      # Flink Streaming Jobs
├── nifi/                 # NiFi Templates
├── database/             # SQL Schemas
├── monitoring/           # Prometheus/Grafana configs
├── docs/                 # Documentation
│   └── screenshots/      # UI Screenshots
├── docker-compose.yml    # Container orchestration
└── README.md             # This file
```

---

## ❓ Troubleshooting

| Issue | Solution |
|-------|----------|
| Empty dashboard | Inject test incidents using `/api/test/inject-event` |
| Services not starting | Ensure Docker Desktop is running; check `docker-compose logs` |
| 401 Unauthorized | Use Basic Auth: `admin/password` |
| Old UI still showing | Hard refresh: `Ctrl+Shift+R` |

---

## 📝 License

MIT License - see [LICENSE](LICENSE) for details.

---

## 👤 Author

**Geo Mathew Joseph**

- GitHub: [@geomathewjoseph](https://github.com/geomathewjoseph)

---

*Built with ❤️ using modern streaming technologies*




