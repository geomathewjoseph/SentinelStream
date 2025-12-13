# SentinelStream Kubernetes Deployment

This directory contains the Kubernetes manifests to deploy the SentinelStream platform.

## Prerequisites

*   A running Kubernetes cluster (Minikube, EKS, GKE, etc.)
*   `kubectl` configured to communicate with your cluster.

## Deployment Order

Deploy the components in the following order to ensure dependencies are met:

1.  **Core Infrastructure** (Namespace, Configs, Secrets)
    ```bash
    kubectl apply -f 00-namespace.yaml
    kubectl apply -f 01-configmaps.yaml
    kubectl apply -f 02-secrets.yaml
    ```

2.  **Stateful Services** (Zookeeper, Kafka, DBs)
    ```bash
    kubectl apply -f 03-zookeeper.yaml
    kubectl apply -f 04-kafka.yaml
    kubectl apply -f 05-postgresql.yaml
    kubectl apply -f 06-redis.yaml
    ```
    *Wait for these pods to be ready before proceeding.*

3.  **Application Services** (NiFi, Flink, Backend)
    ```bash
    kubectl apply -f 07-nifi.yaml
    kubectl apply -f 08-flink-cluster.yaml
    kubectl apply -f 09-backend.yaml
    ```

4.  **Monitoring** (Prometheus, Grafana)
    ```bash
    kubectl apply -f 10-monitoring.yaml
    ```

## Accessing Services (NodePort)

If you are using Minikube or a cluster that supports NodePorts:

*   **NiFi**: `http://<node-ip>:30080`
*   **Backend API**: `http://<node-ip>:30090`
*   **Grafana**: `http://<node-ip>:30000`
*   **Prometheus**: `http://<node-ip>:30091`

## Credentials

*   **NiFi**: `admin` / `sentinelstream123`
*   **Grafana**: `admin` / `sentinelstream`
*   **PostgreSQL**: `postgres` / `postgres`
