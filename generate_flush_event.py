import json
import time
import sys

def generate_event():
    event = {
        "serviceName": "payment-service",
        "eventType": "HEARTBEAT",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 3600)),
        "metrics": {
            "cpu_usage_percent": 10.0,
            "memory_usage_percent": 20.0
        },
        "metadata": {
            "version": "1.0",
            "region": "us-east-1"
        }
    }
    return json.dumps(event)

if __name__ == "__main__":
    print(generate_event())
