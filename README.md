# kafka-msk-service

Production-ready Kafka / AWS MSK service with reusable producer, consumer, batch processing, WebSocket streaming, and REST API.

## Features

- Produce & consume Kafka messages via REST API
- AWS MSK IAM authentication support
- Batch processing with pause/resume/stop controls
- Real-time WebSocket streaming of consumer events
- Topic management (create, list, metadata)
- Rate limiting, request validation, structured logging
- Prometheus metrics endpoint

## Requirements

- Node.js >= 18
- npm >= 9
- Kafka broker (local or AWS MSK)
- Redis (for batch job queue)

## Installation

```bash
npm install
```

## Configuration

Copy and edit the environment file:

```bash
cp .env.example .env
```

| Variable | Default | Description |
|---|---|---|
| `PORT` | `8080` | HTTP server port |
| `KAFKA_ENV` | `local` | `local` or `aws` |
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated broker list |
| `KAFKA_CLIENT_ID` | `kafka-msk-service` | Kafka client ID |
| `KAFKA_GROUP_ID` | `kafka-msk-consumer-group` | Consumer group ID |
| `KAFKA_AUTH_MODE` | `local` | `local` or `iam` (for AWS MSK) |
| `KAFKA_SSL` | `false` | Enable SSL |
| `AWS_REGION` | `us-east-1` | AWS region (for IAM auth) |
| `REDIS_HOST` | `localhost` | Redis host |
| `REDIS_PORT` | `6379` | Redis port |
| `REDIS_PASSWORD` | - | Redis password (optional) |
| `EXTERNAL_API_BASE_URL` | `http://localhost:8081` | External validation API base URL |
| `BATCH_SIZE` | `50` | Messages per batch |
| `BATCH_TIMEOUT_MS` | `5000` | Batch timeout in ms |
| `MAX_CONCURRENT_BATCHES` | `5` | Max concurrent batch jobs |
| `WEBSOCKET_PORT` | `8081` | WebSocket server port |
| `WEBSOCKET_PATH` | `/ws` | WebSocket path |
| `LOG_LEVEL` | `info` | Logging level |
| `ENABLE_METRICS` | `false` | Enable Prometheus metrics |
| `METRICS_PORT` | `9090` | Metrics server port |

## Running

```bash
# Development
npm run dev

# Production
npm run build
npm start
```

## API Reference

All endpoints are prefixed with `/api/kafka`.

### Produce

```
POST /api/kafka/produce
```
```json
{
  "topic": "my-topic",
  "messages": [{ "key": "k1", "value": "hello" }]
}
```

### Consume

```
POST /api/kafka/consume
```
```json
{
  "topic": "my-topic",
  "requestId": "req-123",
  "batchSize": 50
}
```

Connect to WebSocket at `ws://localhost:8081/ws?requestId=req-123` to receive real-time events.

### Consumer Controls

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/api/kafka/status/:requestId` | Get consumer status |
| `POST` | `/api/kafka/stop/:requestId` | Stop consumer |
| `POST` | `/api/kafka/pause/:requestId` | Pause consumer |
| `POST` | `/api/kafka/resume/:requestId` | Resume consumer |
| `GET` | `/api/kafka/consumers` | List all active consumers |

### Topic Management

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/api/kafka/topics` | List all topics |
| `GET` | `/api/kafka/topics/:topic` | Get topic metadata |
| `POST` | `/api/kafka/topics` | Create a topic |

```json
// POST /api/kafka/topics
{
  "topic": "my-topic",
  "numPartitions": 3,
  "replicationFactor": 3
}
```

### Health Check

```
GET /api/kafka/health
```

## Scripts

```bash
npm run dev        # Start with hot reload
npm run build      # Compile TypeScript
npm start          # Run compiled output
npm test           # Run tests with coverage
npm run lint       # Lint source files
npm run format     # Format with Prettier
```
