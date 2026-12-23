# Distributed Telemetry Pipeline (`dist-telemetry`)

A local distributed telemetry stack built with **Apache Kafka (KRaft)**, **Kafka UI**, **Redis**, and **PostgreSQL 17**, orchestrated using Docker Compose.

Designed for developing and testing streaming ingestion, real-time data processing (e.g., Apache Flink), caching, and relational storage locally on **WSL 2 / Linux / macOS**.

---

## Architecture & Services

| Service | Image | Host Port | Internal Address | Purpose |
|---|---|---|---|---|
| **Kafka** | `apache/kafka:latest` | `9092` | `kafka:29092` | Single-node KRaft broker + controller (no ZooKeeper) |
| **Kafka UI** | `provectuslabs/kafka-ui:latest` | `8080` | `kafka-ui:8080` | Web dashboard for inspecting topics, partitions, and messages |
| **Redis** | `redis:alpine` | `6379` | `redis:6379` | In-memory cache, counters, and state store |
| **PostgreSQL** | `postgres:17-alpine` | `5432` | `postgres:5432` | Persistent relational storage (`telemetry` database) |

---

## Project Structure

```text
dist-telemetry/
├── docker-compose.yml   # Local infrastructure stack
├── producer/            # Event/telemetry producer application
├── consumer/            # Downstream consumer service
├── flink/               # Stream processing jobs (Apache Flink)
└── sql/
    └── init.sql         # Initial PostgreSQL schema
```

---

## Prerequisites

- Docker
- Docker Compose (v2)

**Windows / WSL 2:**
- Docker Desktop installed.
- WSL integration enabled in Docker Desktop (`Settings → Resources → WSL Integration`).

---

## Quick Start

### 1. Create the Initial SQL File

Create the SQL initialization file before starting the containers. This prevents Docker from accidentally creating a directory when mounting a nonexistent file.

```bash
mkdir -p sql && touch sql/init.sql
```

### 2. Validate the Compose Configuration

```bash
docker compose config --quiet
```

### 3. Start All Services

```bash
docker compose up -d
```

### 4. Verify Running Containers

```bash
docker compose ps
```

### 5. Open Kafka UI

Visit:

**http://localhost:8080**

Confirm that the `local-kraft` Kafka cluster is connected.

---

## Connection Details

| Service | Connection Target (Host / WSL) | Credentials / Notes |
|---|---|---|
| Kafka | `localhost:9092` | PLAINTEXT (use `kafka:29092` from other containers) |
| Kafka UI | [http://localhost:8080](http://localhost:8080) | No authentication |
| Redis | `localhost:6379` | No password; ephemeral (no volume attached) |
| PostgreSQL | `localhost:5432` | Database: `telemetry` |
 
**PostgreSQL connection string:**

```text
postgresql://appuser:apppassword@localhost:5432/telemetry
```

**Credentials:**

- Database: `telemetry`
- Username: `appuser`
- Password: `apppassword`

---

## Sanity Checks

### Check Container Health / Status

```bash
docker compose ps
```

### Test PostgreSQL Connectivity

```bash
docker exec -it postgres psql -U appuser -d telemetry -c "\dt"
```

### Test Redis Connectivity

```bash
docker exec -it redis redis-cli ping
```

Expected output:

```text
PONG
```

---

## Common Commands

### View Logs

```bash
# Stream logs for all services
docker compose logs -f

# Stream logs for a specific service
docker compose logs -f kafka
```

Press `Ctrl + C` to exit the log stream.

### Restart Services

```bash
docker compose restart
```

### Stop Services

```bash
# Stop and remove containers
# Preserves the PostgreSQL data volume
docker compose down
```

### Reset Everything

```bash
# Stop containers and delete volumes
# PostgreSQL data will be permanently deleted
docker compose down -v
```

---

## Notes & Troubleshooting

### PostgreSQL Initialization

The `sql/init.sql` script is mounted into `/docker-entrypoint-initdb.d/`.

**Important:** PostgreSQL executes initialization scripts only when the data directory is initialized for the first time (i.e., when `postgres_data` is brand new).

If you modify the schema later, the updated script will not execute automatically.

To manually apply schema changes without deleting existing data:

```bash
docker compose exec -T postgres psql -U appuser -d telemetry < sql/init.sql
```

### Spaces in WSL Paths

Always quote directory paths containing spaces.

Example:

```bash
cd "Personal Projects/dist-telemetry"
```

### Docker File I/O Performance on WSL 2

Running Docker volumes and bind mounts under `/mnt/c/...` works for local development.

However, for better file I/O performance, especially with heavy bind-mount workloads, keep your repository inside the Linux filesystem:

```bash
~/dist-telemetry
```

---

## Tech Stack

- **Apache Kafka (KRaft):** Distributed event streaming and message ingestion.
- **Kafka UI:** Kafka cluster and topic monitoring.
- **Redis:** In-memory caching and state management.
- **PostgreSQL 17:** Persistent relational data storage.
- **Docker Compose:** Local infrastructure orchestration.
- **Apache Flink:** Planned stream processing integration.

---

## Purpose

This project serves as a local distributed systems playground for experimenting with:

- Event-driven architectures.
- Distributed message streaming.
- Producers and consumers.
- Real-time stream processing.
- Caching and state management.
- Relational persistence.
- Containerized infrastructure.
