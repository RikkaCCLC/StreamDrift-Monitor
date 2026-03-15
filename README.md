# StreamDrift-Monitor: Real-time Feature Drift Detection Engine

[![Build Status](https://img.shields.io/travis/RikkaCCLC/StreamDrift-Monitor.svg?style=flat-square)](https://travis-ci.org/RikkaCCLC/StreamDrift-Monitor)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg?style=flat-square)](LICENSE)
[![Flink](https://img.shields.io/badge/Apache%20Flink-1.17+-E6526F?style=flat-square&logo=apacheflink)](https://flink.apache.org/)
[![Java](https://img.shields.io/badge/Java-11%2B-007396?style=flat-square&logo=openjdk)](https://openjdk.org/)

**StreamDrift-Monitor** is a lightweight, low-latency Flink operator designed to detect **Concept Drift** and **Data Drift** in high-throughput financial data streams. Unlike traditional batch-based monitoring (T+1), StreamDrift provides **sub-second** drift detection using probabilistic data structures (Sketches).

> **Core Problem Solved**: Machine Learning models in production (e.g., Fraud Detection, Credit Scoring) degrade over time due to changing user behavior. StreamDrift monitors the statistical distribution of features in real-time, alerting when the live distribution (P) diverges from the training distribution (Q).

## 🚀 Key Features

- **Probabilistic Data Structures**: Utilizes **Count-Min Sketch** for frequency estimation and **T-Digest** for quantile estimation, achieving <1% error rate with constant memory footprint (<50MB).
- **Real-time Metrics**: Calculates **PSI (Population Stability Index)** and **KL Divergence** on the fly within Flink KeyedProcessFunctions.
- **Windowed Analysis**: Supports Tumbling and Sliding Windows to compare "Current Window" vs "Reference Window" (Baseline).
- **Zero-Copy Serialization**: Optimized for Flink's internal memory management to minimize GC pressure during high-throughput serialization.

## ARCHITECTURE

```mermaid
graph LR
    Source[Kafka Stream] -->|Features| Ingest[Flink Ingestion]
    Ingest -->|KeyBy(ModelID)| Detector[DriftDetector Operator]
    
    subgraph "DriftDetector (ProcessFunction)"
        Sketch[Online Sketch Update]
        History[Reference Distribution (State)]
        Math[PSI / KL Calculation]
    end
    
    Detector -->|Update| Sketch
    Sketch -.->|Window Trigger| Math
    Math -->|Alert > Threshold| Sink[Alerting / Grafana]
    Math -->|Metric| Prometheus
```

## 🛠 Tech Stack

- **Stream Engine**: Apache Flink 1.17
- **Language**: Java 11 / Scala 2.12
- **Algorithms**: 
  - **Count-Min Sketch**: For categorical feature distribution.
  - **T-Digest**: For numerical feature quantiles (P50, P99).
  - **PSI (Population Stability Index)**: Standard financial risk metric.

## 📊 Performance Benchmark

Environment: 3-Node Flink Cluster (16GB RAM each), Kafka Source (10 Partitions).
Workload: 100 Dimensions, Float32 Feature Vectors.

| Metric | Batch Monitoring (Spark) | StreamDrift (Flink) |
| :--- | :--- | :--- |
| **Detection Latency** | 24 Hours (T+1) | **< 5 Seconds** |
| **Throughput** | N/A | **500,000 Events/sec** |
| **Memory per Key** | Linear (O(N)) | **Constant (O(1))** |

## 📦 Quick Start

### Prerequisites
- Docker & Docker Compose
- Maven 3.8+

### Build
```bash
mvn clean package
```

### Run with Docker Compose
```bash
docker-compose up -d
# Flink Dashboard: http://localhost:8081
# Grafana: http://localhost:3000
```

## 📄 License

Apache License 2.0
