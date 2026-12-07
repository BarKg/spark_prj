# 🚗 Real-Time Car Telemetry & Alerting Pipeline

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.4.0-E25A1C?logo=apachespark&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Streaming-231F20?logo=apachekafka&logoColor=white)
![Parquet](https://img.shields.io/badge/Storage-Parquet-50ABF1)

An end-to-end **Apache Spark Structured Streaming** & **Kafka** pipeline that generates live vehicle sensor events, enriches them with static dimension tables, detects driving anomalies in real time, and aggregates alerts over **15-minute event-time windows**.

---

## 🏗️ Architecture

```mermaid
flowchart LR
    subgraph Dims["📦 Static Dimensions (Parquet)"]
        M[car_models]
        C[car_colors]
        Cars[cars]
    end

    Gen["DataGenerator.py"] -->|JSON events| T1(["Kafka: sensors-sample"])
    T1 --> Enrich["DataEnrichment.py"]
    Dims -.->|Left Join & Cache| Enrich
    Enrich -->|Enriched JSON| T2(["Kafka: samples-enriched"])
    T2 --> Detect["AlertDetection.py"]
    Detect -->|Anomalies| T3(["Kafka: alert-data"])
    T3 --> Counter["AlertCounter.py\n(15-min Window)"]
    Counter --> Console["🖥️ Live Console Metrics"]
```

---

## 🚨 Alert Detection Rules

An enriched telemetry event is flagged as an alert if **any** of the following holds:

| Condition | Rule |
| :--- | :--- |
| **Speeding** | `speed > 120` |
| **Gear Mismatch** | `gear != round(speed / 30)` |
| **High RPM** | `rpm > 6000` |

`AlertCounter.py` aggregates flagged events over **15-minute event-time windows** (with watermark) and outputs live metrics: total alerts, alerts by color (`black`, `white`, `silver`), and max `speed`, `gear`, and `rpm`.

---

## 📁 Project Structure

```text
.
├── config.py                  # Centralized Kafka, Spark & local path settings
├── schema.py                  # PySpark StructType schemas
├── requirements.txt           # Python dependencies
├── data/dims/
│   ├── car_models.py          # Generates car models dimension (Parquet)
│   ├── ModelCreation.py       # Generates car colors dimension (Parquet)
│   └── CarsGenerator.py       # Generates 20 fleet vehicles dimension (Parquet)
├── DataGenerator.py           # Kafka producer simulating live sensor events
├── DataEnrichment.py          # Stream-static join + expected_gear calculation
├── AlertDetection.py          # Filters anomalous driving events to Kafka
└── AlertCounter.py            # 15-minute windowed alert aggregations to console
```

---

## 🚀 Quick Start

### 1. Install Dependencies
```bash
pip install -r requirements.txt
```

> **Configuration:** By default, Kafka connects to `course-kafka:9092` (configurable in `config.py` or via `export KAFKA_BOOTSTRAP_SERVERS=localhost:9092`). All Parquet dimensions and Spark checkpoints are stored locally inside `output/` and `checkpoints/`.

### 2. Generate Static Dimension Tables (run once)
```bash
python3 data/dims/car_models.py
python3 data/dims/ModelCreation.py
python3 data/dims/CarsGenerator.py
```

### 3. Run the Streaming Pipeline
Open separate terminals and start each stage:

```bash
# Terminal 1 – Produce live sensor events
python3 DataGenerator.py

# Terminal 2 – Enrich events with car/model/color dimensions
python3 DataEnrichment.py

# Terminal 3 – Detect driving alerts
python3 AlertDetection.py

# Terminal 4 – Display 15-minute windowed alert metrics
python3 AlertCounter.py
```

Press `Ctrl+C` in any terminal for a clean shutdown.
