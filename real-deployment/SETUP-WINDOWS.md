# KafkaChat — Real Deployment on Windows
## Docker Compose setup (Kafka + Redis + Node.js Gateway)

---

## What this runs

| Container | Image | Role |
|---|---|---|
| `kafkachat-kafka` | apache/kafka:3.7.0 | Apache Kafka in KRaft mode (no Zookeeper) |
| `kafkachat-redis` | redis:7.2-alpine | Redis 7 with password auth + AOF persistence |
| `kafkachat-kafka-init` | apache/kafka:3.7.0 | One-shot: creates the `chat.messages` topic with 16 partitions |
| `kafkachat-gateway` | node:20-alpine (built) | Node.js gateway using kafkajs + ioredis |

The gateway exposes the **identical WebSocket + HTTP API** as the demo server, so `frontend/index.html` works with zero changes.

---

## Prerequisites

1. **Docker Desktop for Windows** — version 4.x or later
   - Download: https://www.docker.com/products/docker-desktop/
   - During install: enable WSL 2 backend (recommended) or Hyper-V backend
   - After install: open Docker Desktop and wait for the engine to start (whale icon in system tray turns steady)

2. **Verify Docker is working** — open PowerShell or Command Prompt:
   ```
   docker --version
   docker compose version
   ```
   Both commands should print version numbers. If `docker compose` is not found, use `docker-compose` (older plugin style).

---

## Step-by-step: Start the stack

Open **PowerShell** (or Windows Terminal) and navigate to the `real-deployment` folder:

```powershell
cd D:\messaging-project-at-scale\real-deployment
```

### 1. First run — build and start everything

```powershell
docker compose up --build
```

What happens in order:
1. Docker pulls `apache/kafka:3.7.0` and `redis:7.2-alpine` (~600 MB total, only once)
2. Builds the Node.js gateway image from `Dockerfile`
3. Starts Kafka (KRaft mode — no Zookeeper needed)
4. Starts Redis with password auth and AOF persistence
5. `kafka-init` container waits for Kafka to be healthy, then creates `chat.messages` with 16 partitions
6. Gateway starts, connects to Kafka and Redis, then listens on port 3001

You'll see the gateway print this when ready:
```
=======================================================
  KafkaChat — Real Deployment Gateway
  Port            : 3001
  Kafka brokers   : kafka:9092
  Kafka topic     : chat.messages
  Partitions      : 16
  Consumer group  : chat-consumers
  Redis           : redis://:***@redis:6379
-------------------------------------------------------
  Frontend        : http://localhost:3001/
  Stats API       : http://localhost:3001/api/stats
=======================================================
```

### 2. Open the app

Navigate to **http://localhost:3001** in your browser.

The frontend is identical to the demo — register two users, open split-screen chat, watch live architecture traces showing real Kafka partition/offset numbers and real Redis lookup latencies.

### 3. Subsequent starts (no rebuild needed)

```powershell
docker compose up
```

### 4. Stop everything

```powershell
docker compose down
```

To also delete the persistent volumes (Kafka log + Redis data):
```powershell
docker compose down -v
```

---

## Run in detached mode (background)

```powershell
docker compose up --build -d
```

View logs:
```powershell
docker compose logs -f gateway        # gateway logs
docker compose logs -f kafka          # Kafka broker logs
docker compose logs -f redis          # Redis logs
docker compose logs kafka-init        # topic creation log
```

---

## Connecting directly from the host machine (Kafka GUI tools)

The Kafka broker is exposed on `localhost:9092`. You can connect any Kafka client:

- **Offset Explorer** (formerly Kafka Tool): https://www.kafkatool.com/
- **Conduktor**: https://www.conduktor.io/
- **kcat** (CLI): `kcat -b localhost:9092 -L`

Bootstrap server: `localhost:9092`  
Topic: `chat.messages`  
Partitions: 16

Redis is exposed on `localhost:6379` with password `kafkachat_redis_secret`.

---

## Configuration

Edit `real-deployment/.env` to change:

| Variable | Default | Description |
|---|---|---|
| `GATEWAY_PORT` | 3001 | Port the gateway listens on |
| `KAFKA_TOPIC` | chat.messages | Topic name |
| `KAFKA_NUM_PARTITIONS` | 16 | Partition count |
| `KAFKA_REPLICATION_FACTOR` | 1 | Set to 3 if you add more brokers |
| `REDIS_PASSWORD` | kafkachat_redis_secret | Redis auth password |
| `CONSUMER_GROUP_ID` | chat-consumers | Kafka consumer group |

---

## Scaling to multiple gateway instances

The architecture is designed for horizontal scaling. To run 3 gateway replicas behind a load balancer:

```powershell
docker compose up --scale gateway=3
```

> Note: sticky sessions or a shared connection registry (e.g. Redis pub/sub for cross-instance WebSocket delivery) would be needed for production multi-instance deployments — the current gateway keeps connections in-memory per instance.

---

## Troubleshooting

**Kafka takes a long time to start**
Kafka KRaft mode needs ~20–30 seconds on first boot. The `kafka-init` and `gateway` containers wait via health checks — they will retry automatically.

**Port 3001 already in use**
The demo server (`node start-server.js`) uses the same port. Stop it first, or change `GATEWAY_PORT` in `.env` and update the `ports` mapping in `docker-compose.yml`.

**`docker compose` command not found**
Use `docker-compose` (with a hyphen) if you have an older Docker Desktop.

**Gateway crashes with "Leader Not Available"**
The topic wasn't created yet. Check `kafka-init` logs:
```powershell
docker compose logs kafka-init
```
If it failed, run it manually:
```powershell
docker compose run --rm kafka-init
```

**Redis AUTH error**
The password in `.env` must match what's in `docker-compose.yml`. Both default to `kafkachat_redis_secret`.

---

## Architecture: what's real vs what was simulated

| Layer | Demo (`node start-server.js`) | Real deployment |
|---|---|---|
| Kafka cluster | In-process JS class | Apache Kafka 3.7 (KRaft) in Docker |
| Partition assignment | JS murmur2 implementation | KafkaJS DefaultPartitioner (same murmur2) |
| Message persistence | In-memory array | Kafka log on disk (7-day retention) |
| Consumer offsets | In-memory Map | Kafka `__consumer_offsets` topic |
| Redis | In-memory JS class | Redis 7 with AOF persistence |
| WebSocket server | Pure Node.js (no deps) | Same pure Node.js implementation |
| HTTP framing | 4-byte length-prefix simulation | Same simulation (HTTP/2 full TLS not needed locally) |
