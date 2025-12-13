# NiFi Flow Configuration

## Overview
The NiFi flow is responsible for ingesting raw event data and publishing it to the Kafka `raw-events` topic.

## Flow Structure
1.  **Generate Events (GenerateFlowFile)**
    *   **Purpose**: Simulates incoming event traffic.
    *   **Configuration**:
        *   `Custom Text`: JSON payload with dynamic timestamp.
        *   `Scheduling`: 1 sec (default).
2.  **Publish to Kafka (PublishKafka_2_6)**
    *   **Purpose**: Sends events to the Kafka broker.
    *   **Configuration**:
        *   `Bootstrap Servers`: `kafka:29092`
        *   `Topic`: `raw-events`
        *   `Delivery Guarantee`: Best Effort

## Setup
To configure this flow automatically, run the provided Python script:

```bash
python setup_nifi.py
```

## Manual Configuration
If you prefer to configure manually via the UI (http://localhost:8080/nifi):
1.  Drag a **GenerateFlowFile** processor to the canvas.
2.  Set `Custom Text` to a valid JSON event.
3.  Drag a **PublishKafka_2_6** processor to the canvas.
4.  Set `Bootstrap Servers` to `kafka:29092` and `Topic` to `raw-events`.
5.  Connect the `success` relationship from Generate to Publish.
6.  Auto-terminate `success` and `failure` on the Publish processor.
7.  Start both processors.
