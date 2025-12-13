import requests
import json
import time
import sys

NIFI_API_URL = "http://localhost:8080/nifi-api"
KAFKA_BROKERS = "kafka:29092"
TOPIC_NAME = "raw-events"

def wait_for_nifi():
    print("Waiting for NiFi to be ready...")
    for i in range(30):
        try:
            response = requests.get(f"{NIFI_API_URL}/flow/process-groups/root")
            if response.status_code == 200:
                print("NiFi is ready.")
                return response.json()["processGroupFlow"]["id"]
        except requests.exceptions.ConnectionError:
            pass
        time.sleep(2)
    print("NiFi is not reachable.")
    sys.exit(1)

def create_processor(pg_id, name, type_class, position):
    payload = {
        "revision": {"version": 0},
        "component": {
            "name": name,
            "type": type_class,
            "position": position
        }
    }
    response = requests.post(f"{NIFI_API_URL}/process-groups/{pg_id}/processors", json=payload)
    if response.status_code == 201:
        print(f"Created processor: {name}")
        return response.json()
    else:
        print(f"Failed to create processor {name}: {response.text}")
        sys.exit(1)

def update_processor_properties(processor, properties):
    payload = {
        "revision": processor["revision"],
        "component": {
            "id": processor["component"]["id"],
            "config": {
                "properties": properties
            }
        }
    }
    response = requests.put(f"{NIFI_API_URL}/processors/{processor['component']['id']}", json=payload)
    if response.status_code == 200:
        print(f"Updated properties for: {processor['component']['name']}")
        return response.json()
    else:
        print(f"Failed to update properties: {response.text}")
        sys.exit(1)

def create_connection(pg_id, source, destination, relationships):
    payload = {
        "revision": {"version": 0},
        "component": {
            "source": {"id": source["component"]["id"], "groupId": pg_id, "type": "PROCESSOR"},
            "destination": {"id": destination["component"]["id"], "groupId": pg_id, "type": "PROCESSOR"},
            "selectedRelationships": relationships
        }
    }
    response = requests.post(f"{NIFI_API_URL}/process-groups/{pg_id}/connections", json=payload)
    if response.status_code == 201:
        print(f"Connected {source['component']['name']} -> {destination['component']['name']}")
        return response.json()
    else:
        print(f"Failed to connect: {response.text}")
        sys.exit(1)

def start_processor(processor):
    payload = {
        "revision": processor["revision"],
        "component": {
            "id": processor["component"]["id"],
            "state": "RUNNING"
        }
    }
    response = requests.put(f"{NIFI_API_URL}/processors/{processor['component']['id']}", json=payload)
    if response.status_code == 200:
        print(f"Started processor: {processor['component']['name']}")
    else:
        print(f"Failed to start processor: {response.text}")

def main():
    root_pg_id = wait_for_nifi()

    # 1. Create GenerateFlowFile
    generate_proc = create_processor(root_pg_id, "Generate Events", "org.apache.nifi.processors.standard.GenerateFlowFile", {"x": 300, "y": 100})
    
    # Configure GenerateFlowFile with a dynamic JSON payload
    # Note: We use a simple static JSON here for demonstration, but in production this would be more complex
    json_payload = json.dumps({
        "serviceName": "payment-service",
        "eventType": "PAYMENT_PROCESSED",
        "timestamp": "${now():format('yyyy-MM-dd\\'T\\'HH:mm:ss\\'Z\\'')}",
        "metrics": {
            "cpu_usage_percent": 45.0,
            "memory_usage_percent": 60.0
        },
        "metadata": {
            "region": "us-east-1"
        }
    }).replace('"', '\\"') # Escape quotes for NiFi property

    update_processor_properties(generate_proc, {
        "File Size": "1 KB",
        "Batch Size": "1",
        "Data Format": "Text",
        "Unique FlowFiles": "false",
        "Custom Text": json_payload,
        "generate-ff-custom-text": json_payload # Some versions use this
    })

    # Set Scheduling to 5 seconds
    payload = {
        "revision": generate_proc["revision"],
        "component": {
            "id": generate_proc["component"]["id"],
            "config": {
                "schedulingPeriod": "5 sec",
                "schedulingStrategy": "TIMER_DRIVEN"
            }
        }
    }
    requests.put(f"{NIFI_API_URL}/processors/{generate_proc['component']['id']}", json=payload)
    print("Set scheduling to 5 sec")

    # 2. Create PublishKafka_2_6
    kafka_proc = create_processor(root_pg_id, "Publish to Kafka", "org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6", {"x": 300, "y": 400})
    
    update_processor_properties(kafka_proc, {
        "bootstrap.servers": KAFKA_BROKERS,
        "topic": TOPIC_NAME,
        "use-transactions": "false",
        "delivery.guarantee": "1" # Best Effort
    })

    # 3. Connect Generate -> Kafka
    create_connection(root_pg_id, generate_proc, kafka_proc, ["success"])

    # 4. Auto-terminate Kafka relationships (success, failure)
    # We need to fetch the latest revision first
    kafka_proc = requests.get(f"{NIFI_API_URL}/processors/{kafka_proc['component']['id']}").json()
    
    payload = {
        "revision": kafka_proc["revision"],
        "component": {
            "id": kafka_proc["component"]["id"],
            "config": {
                "autoTerminatedRelationships": ["success", "failure"]
            }
        }
    }
    requests.put(f"{NIFI_API_URL}/processors/{kafka_proc['component']['id']}", json=payload)
    print("Auto-terminated Kafka relationships")

    # 5. Start Processors
    # Refresh revisions
    generate_proc = requests.get(f"{NIFI_API_URL}/processors/{generate_proc['component']['id']}").json()
    kafka_proc = requests.get(f"{NIFI_API_URL}/processors/{kafka_proc['component']['id']}").json()

    start_processor(kafka_proc)
    start_processor(generate_proc)

    print("NiFi Flow Setup Complete!")

if __name__ == "__main__":
    main()
