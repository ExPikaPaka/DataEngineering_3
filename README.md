# Divvy Trips Kafka Streaming Pipeline

A fully containerised data-streaming pipeline that ingests **Divvy Trips Q4 2019** bike-share records from a CSV file and publishes every trip as a structured JSON event into an Apache Kafka cluster — simultaneously to two independent topics.

The project demonstrates core data-engineering concepts: event-driven architecture, distributed message brokering, fault-tolerant topic replication, and infrastructure-as-code with Docker Compose.

---

## Overview

| Layer | Technology | Role |
|---|---|---|
| Data source | `Divvy_Trips_2019_Q4.csv` | ~700 k bike-trip records from Chicago Q4 2019 |
| Producer | Python 3.11 + `kafka-python` | Reads CSV rows, serialises to JSON, publishes to Kafka |
| Message broker | Apache Kafka 7.5 (x2 brokers) | Stores and distributes event streams |
| Cluster coordinator | Apache ZooKeeper | Manages broker metadata and leader election |
| Topic management | `kafka-init` helper container | Creates `Topic1` and `Topic2` before the producer starts |
| Observability | Kafka UI (Provectus) | Web dashboard for browsing topics, partitions, and messages |
| Orchestration | Docker Compose | Single-command spin-up of the entire stack |

---

## Repository Structure

```
.
├── Divvy_Trips_2019_Q4.csv   # Source dataset (raw CSV)
├── docker-compose.yml         # Full infrastructure definition
└── producer/
    ├── producer.py            # Producer application
    ├── requirements.txt       # Python dependencies (kafka-python)
    └── Dockerfile             # Container image for the producer
```

---

## Architecture

```
+-------------------------------------------------------------+
|                      Docker network: kafka-net              |
|                                                             |
|  +----------+     +-----------+     +-----------+          |
|  |ZooKeeper |<----|  Broker1  |     |  Broker2  |          |
|  |:2181     |<----|:29092     |     |:29093     |          |
|  +----------+     +-----+-----+     +-----+-----+          |
|                         |                 |                 |
|                    +----+-----------------+----+            |
|                    |   Topic1  /  Topic2       |            |
|                    |   3 partitions, RF=2      |            |
|                    +------------+--------------+            |
|                                 |                           |
|  +--------------+  +------------+------------+             |
|  |  Kafka UI    |  |  kafka-producer          |             |
|  |  :8080       |  |  (reads CSV -> publishes)|             |
|  +--------------+  +--------------------------+             |
+-------------------------------------------------------------+
```

- **Two brokers** — `Broker1` and `Broker2` — provide replication (`RF=2`) so no message is lost if one broker goes down.
- **`kafka-init`** runs once at startup: it waits for the brokers to be ready, then creates `Topic1` and `Topic2` with 3 partitions and replication factor 2. The producer container only starts *after* this container exits successfully (`service_completed_successfully` condition).
- **Kafka UI** exposes a browser dashboard at `http://localhost:8080` where you can inspect topics, browse individual messages, and observe partition/offset state in real time.

---

## Message Schema

Each CSV row is converted to a typed JSON object and published as a Kafka message. The `trip_id` is used as the message key so records for the same trip always land in the same partition.

```json
{
  "trip_id": 25223640,
  "start_time": "2019-10-01 00:01:46",
  "end_time":   "2019-10-01 00:17:16",
  "bikeid": 2167,
  "tripduration": 930.0,
  "from_station_id": 199,
  "from_station_name": "Wabash Ave & Grand Ave",
  "to_station_id": 84,
  "to_station_name": "Milwaukee Ave & Grand Ave",
  "usertype": "Subscriber",
  "gender": "Male",
  "birthyear": "1990"
}
```

`tripduration` values with comma-formatted numbers (e.g. `"2,350.0"`) are normalised to plain floats automatically.

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (includes Docker Compose v2)

No other local dependencies are needed — Python and all libraries run inside containers.

---

## Quick Start

```bash
# 1. Clone the repository and enter the project folder
git clone <repo-url>
cd Lab3

# 2. Start the full stack (Kafka cluster + producer)
docker compose up --build

# 3. Open Kafka UI in your browser
#    http://localhost:8080
#    Navigate to Topics -> Topic1 or Topic2 -> Messages
```

The producer logs progress every 1 000 messages and prints a final summary when the CSV has been fully processed.

To tear down all containers and free resources:

```bash
docker compose down
```

---

## Configuration

All producer behaviour is controlled through environment variables defined in `docker-compose.yml`:

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `broker1:29092,broker2:29093` | Comma-separated list of broker addresses |
| `CSV_FILE` | `/data/Divvy_Trips_2019_Q4.csv` | Path to the source CSV inside the container |
| `TOPIC1` | `Topic1` | First target topic |
| `TOPIC2` | `Topic2` | Second target topic |
| `MESSAGE_DELAY` | `0.1` | Sleep time (seconds) between sending each record |

Reduce `MESSAGE_DELAY` to `0` for maximum throughput, or increase it to observe messages arriving in Kafka UI in near real-time.

---

## Ports Exposed to the Host

| Service | Host port | Purpose |
|---|---|---|
| Broker1 | `9092` | External Kafka access |
| Broker2 | `9093` | External Kafka access |
| ZooKeeper | `2181` | Cluster coordination |
| Kafka UI | `8080` | Web monitoring dashboard |
