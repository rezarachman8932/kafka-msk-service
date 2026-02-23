# Kafka MSK Service (Node.js/TypeScript)

A production-ready, reusable Kafka service built with Node.js/TypeScript and AWS MSK for managing producers and consumers with batch processing, validation, and WebSocket notifications.

## 🏗️ Architecture Overview

```
┌─────────────────┐
│ External Service│
│   (Producer)    │
└────────┬────────┘
         │ POST /api/kafka/produce
         ▼
┌─────────────────────────────────────────┐
│    Kafka MSK Service (REST API)         │
├─────────────────────────────────────────┤
│  • REST API (Producer Endpoint)         │
│  • WebSocket Server                     │
│  • Reusable Kafka Producer              │
│  • Reusable Kafka Consumer              │
│  • Batch Processing Orchestrator        │
└────────┬────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│           AWS MSK Cluster               │
│  • Topics: dynamic per request          │
│  • Partitions: configurable             │
└────────┬────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│     Consumer Processing Pipeline        │
├─────────────────────────────────────────┤
│  1. Consume messages from topic         │
│  2. Batch messages (50 per batch)       │
│  3. Call validation API per batch       │
│  4. Send results via WebSocket          │
│  5. Update final status when complete   │
└─────────────────────────────────────────┘
```

## ✨ Key Features

- **Reusable Producer/Consumer**: Generic components that work with any topic
- **AWS MSK Integration**: Full support for AWS MSK with IAM authentication
- **Dynamic Topic Management**: Auto-create topics on demand
- **Batch Processing**: Configurable batch sizes with external API validation
- **WebSocket Notifications**: Real-time updates for batch processing
- **Production-Ready**: Comprehensive error handling, retry logic, monitoring
- **TypeScript**: Full type safety and IntelliSense support
- **RESTful API**: Easy integration for external services

## 📋 Prerequisites

- Node.js 18+ and npm 9+
- AWS Account with MSK cluster
- AWS CLI configured
- Redis (optional, for Bull queue)
- Docker (for local testing)

## 🚀 Quick Start

### 1. Installation

```bash
# Clone repository
git clone <repository-url>
cd kafka-msk-service

# Install dependencies
npm install

# Copy environment file
cp .env.example .env

# Edit .env with your configuration
nano .env
```

### 2. AWS MSK Setup

```bash
# Create MSK cluster (if not exists)
aws kafka create-cluster \
  --cluster-name kafka-msk-service \
  --broker-node-group-info file://broker-info.json \
  --kafka-version 3.5.1 \
  --number-of-broker-nodes 3

# Get bootstrap servers
aws kafka get-bootstrap-brokers --cluster-arn <cluster-arn>

# Update KAFKA_BROKERS in .env with the bootstrap servers
```

### 3. Run the Service

```bash
# Development mode
npm run dev

# Production mode
npm run build
npm start
```

## 📡 API Endpoints

### 1. Produce Messages

**Endpoint**: `POST /api/kafka/produce`

**Description**: Produce messages to a Kafka topic. External services use this to send data.

**Request**:
```json
{
  "topic": "recipient-validation",
  "requestId": "e0a228fd-efad-479b-aeac-b851b7572bb0",
  "messages": [
    {
      "serial": "012626-042",
      "recipientName": "Recipient 012626042",
      "recipientEmail": "recipient.012626042@credential.id",
      "recipientPhone": "",
      "recipientNRIC": "",
      "recipientStudentId": ""
    }
  ],
  "metadata": {
    "certificateUuid": "a66d9675-9424-464d-ba6c-9c9c5ca3b754",
    "certificateId": 71,
    "issuerId": 30
  },
  "key": "optional-partition-key"
}
```

**Response**:
```json
{
  "success": true,
  "requestId": "e0a228fd-efad-479b-aeac-b851b7572bb0",
  "topic": "recipient-validation",
  "messageCount": 500,
  "timestamp": "2026-02-02T10:30:00.000Z"
}
```

**Example Usage**:
```bash
curl -X POST http://localhost:8080/api/kafka/produce \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "recipient-validation",
    "requestId": "e0a228fd-efad-479b-aeac-b851b7572bb0",
    "messages": [...],
    "metadata": {...}
  }'
```

### 2. Start Consumer

**Endpoint**: `POST /api/kafka/consume`

**Description**: Start consuming messages from a topic with batch processing and validation.

**Request**:
```json
{
  "topic": "recipient-validation",
  "requestId": "e0a228fd-efad-479b-aeac-b851b7572bb0",
  "batchSize": 50,
  "validationEndpoint": "https://api.example.com/api/recipient-batch/validate-batch",
  "statusUpdateEndpoint": "https://api.example.com/api/recipient-batch/update-status",
  "metadata": {
    "certificateUuid": "a66d9675-9424-464d-ba6c-9c9c5ca3b754",
    "certificateId": 71,
    "issuerId": 30
  }
}
```

**Response**:
```json
{
  "success": true,
  "requestId": "e0a228fd-efad-479b-aeac-b851b7572bb0",
  "consumerId": "consumer-e0a228fd",
  "status": "started",
  "timestamp": "2026-02-02T10:30:05.000Z"
}
```

**Example Usage**:
```bash
curl -X POST http://localhost:8080/api/kafka/consume \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "recipient-validation",
    "requestId": "e0a228fd-efad-479b-aeac-b851b7572bb0",
    "batchSize": 50,
    "validationEndpoint": "https://api.example.com/api/recipient-batch/validate-batch",
    "statusUpdateEndpoint": "https://api.example.com/api/recipient-batch/update-status"
  }'
```

### 3. Get Consumer Status

**Endpoint**: `GET /api/kafka/status/:requestId`

**Response**:
```json
{
  "success": true,
  "status": {
    "requestId": "e0a228fd-efad-479b-aeac-b851b7572bb0",
    "consumerId": "consumer-e0a228fd",
    "topic": "recipient-validation",
    "status": "running",
    "totalMessages": 500,
    "processedMessages": 250,
    "totalBatches": 10,
    "processedBatches": 5,
    "validCount": 225,
    "invalidCount": 25,
    "startTime": "2026-02-02T10:30:05.000Z"
  }
}
```

### 4. Stop Consumer

**Endpoint**: `POST /api/kafka/stop/:requestId`

### 5. Pause Consumer

**Endpoint**: `POST /api/kafka/pause/:requestId`

### 6. Resume Consumer

**Endpoint**: `POST /api/kafka/resume/:requestId`

### 7. List Active Consumers

**Endpoint**: `GET /api/kafka/consumers`

### 8. List Topics

**Endpoint**: `GET /api/kafka/topics`

### 9. Create Topic

**Endpoint**: `POST /api/kafka/topics`

**Request**:
```json
{
  "topic": "new-topic",
  "numPartitions": 3,
  "replicationFactor": 3
}
```

## 🔌 WebSocket Connection

### Connect to WebSocket

**Endpoint**: `ws://localhost:8080/ws?requestId=<requestId>`

**Example**:
```javascript
const ws = new WebSocket('ws://localhost:8080/ws?requestId=e0a228fd-efad-479b-aeac-b851b7572bb0');

ws.onopen = () => {
  console.log('WebSocket connected');
};

ws.onmessage = (event) => {
  const message = JSON.parse(event.data);
  console.log('Received:', message);
};

ws.onerror = (error) => {
  console.error('WebSocket error:', error);
};

ws.onclose = () => {
  console.log('WebSocket disconnected');
};
```

### WebSocket Message Types

1. **BATCH_VALIDATED**
```json
{
  "type": "BATCH_VALIDATED",
  "requestId": "e0a228fd-efad-479b-aeac-b851b7572bb0",
  "batchNumber": 1,
  "validCount": 45,
  "invalidCount": 5,
  "data": {
    "valid": [...],
    "invalid": [...]
  },
  "timestamp": "2026-02-02T10:30:10.000Z"
}
```

2. **BATCH_ERROR**
```json
{
  "type": "BATCH_ERROR",
  "requestId": "e0a228fd-efad-479b-aeac-b851b7572bb0",
  "batchNumber": 2,
  "error": "Validation API timeout",
  "timestamp": "2026-02-02T10:30:15.000Z"
}
```

3. **PROCESSING_COMPLETE**
```json
{
  "type": "PROCESSING_COMPLETE",
  "requestId": "e0a228fd-efad-479b-aeac-b851b7572bb0",
  "data": {
    "status": "completed",
    "summary": {
      "totalValid": 450,
      "totalInvalid": 50,
      "totalProcessed": 500,
      "totalBatches": 10,
      "successfulBatches": 10,
      "failedBatches": 0
    }
  },
  "timestamp": "2026-02-02T10:45:00.000Z"
}
```

## 🔧 Configuration

### Environment Variables

| Variable | Description | Default | Required |
|----------|-------------|---------|----------|
| `NODE_ENV` | Environment mode | development | No |
| `PORT` | Server port | 8080 | No |
| `KAFKA_BROKERS` | MSK bootstrap servers | localhost:9092 | Yes |
| `KAFKA_CLIENT_ID` | Kafka client ID | kafka-msk-service | No |
| `KAFKA_GROUP_ID` | Consumer group ID | kafka-msk-consumer-group | No |
| `KAFKA_SASL_MECHANISM` | SASL mechanism (aws/plain) | plain | No |
| `KAFKA_SSL` | Enable SSL | true | No |
| `AWS_REGION` | AWS region | us-east-1 | Yes* |
| `BATCH_SIZE` | Default batch size | 50 | No |
| `EXTERNAL_API_BASE_URL` | External API base URL | - | Yes |
| `REDIS_HOST` | Redis host | localhost | No |
| `REDIS_PORT` | Redis port | 6379 | No |

*Required for AWS MSK with IAM authentication

### Application Configuration

Edit `src/config/config.ts` for more advanced configurations.

## 🛡️ Security

### IAM Permissions for AWS MSK

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "kafka-cluster:Connect",
        "kafka-cluster:DescribeCluster",
        "kafka-cluster:AlterCluster"
      ],
      "Resource": "arn:aws:kafka:region:account-id:cluster/cluster-name/*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "kafka-cluster:*Topic*",
        "kafka-cluster:WriteData",
        "kafka-cluster:ReadData"
      ],
      "Resource": "arn:aws:kafka:region:account-id:topic/cluster-name/*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "kafka-cluster:AlterGroup",
        "kafka-cluster:DescribeGroup"
      ],
      "Resource": "arn:aws:kafka:region:account-id:group/cluster-name/*"
    }
  ]
}
```

### Security Features

- **Helmet.js**: Security headers
- **CORS**: Configurable CORS policy
- **Rate Limiting**: Prevent abuse
- **Input Validation**: Request validation with express-validator
- **Error Handling**: Secure error responses

## 📊 Monitoring

### Health Checks

```bash
# Application health
curl http://localhost:8080/health

# Kafka service health
curl http://localhost:8080/api/kafka/health
```

### Logs

Logs are stored in the `logs/` directory:
- `all.log`: All logs
- `error.log`: Error logs only

### Metrics

Future implementation: Prometheus metrics endpoint at `/metrics`

## 🧪 Testing

```bash
# Run tests
npm test

# Run tests in watch mode
npm run test:watch

# Run with coverage
npm test -- --coverage
```

## 📦 Docker Deployment

### Build Docker Image

```bash
docker build -t kafka-msk-service:latest .
```

### Run with Docker

```bash
docker run -p 8080:8080 \
  -e KAFKA_BROKERS="b-1.kafka.amazonaws.com:9098,b-2.kafka.amazonaws.com:9098" \
  -e AWS_REGION="us-east-1" \
  -e EXTERNAL_API_BASE_URL="https://api.example.com" \
  kafka-msk-service:latest
```

### Docker Compose

```yaml
version: '3.8'

services:
  kafka-msk-service:
    build: .
    ports:
      - "8080:8080"
    environment:
      - KAFKA_BROKERS=b-1.kafka.amazonaws.com:9098
      - AWS_REGION=us-east-1
      - EXTERNAL_API_BASE_URL=https://api.example.com
    restart: unless-stopped
```

## 🚀 Production Deployment

### PM2

```bash
# Install PM2
npm install -g pm2

# Start with PM2
pm2 start dist/index.js --name kafka-msk-service

# View logs
pm2 logs kafka-msk-service

# Monitor
pm2 monit
```

### Kubernetes

See `k8s/` directory for Kubernetes manifests.

## 🐛 Troubleshooting

### Common Issues

1. **Cannot connect to MSK**
   - Verify security groups allow traffic on port 9098
   - Check IAM permissions
   - Ensure VPC configuration is correct

2. **Consumer not processing**
   - Check topic exists and has messages
   - Verify consumer group status
   - Check logs for errors

3. **WebSocket connection failed**
   - Verify WebSocket endpoint is accessible
   - Check CORS configuration
   - Ensure requestId is provided

## 📝 AWS MSK Considerations

### 1. Networking
- MSK clusters are VPC-based
- Application must be in same VPC or have VPC peering
- Configure security groups for port 9098

### 2. Performance Tuning
- **Partitions**: 3-5 partitions per broker
- **Replication Factor**: 3 for production
- **Batch Size**: Tune based on message size
- **Compression**: Use snappy or lz4

### 3. Cost Optimization
- Right-size broker instances
- Use auto-scaling for storage
- Monitor CloudWatch metrics

### 4. High Availability
- Deploy across multiple AZs
- Use consumer groups for parallel processing
- Implement circuit breakers

## 🤝 How External Services Use This

### For Producing Messages:

```javascript
// External Service Code
const axios = require('axios');

async function sendDataToKafka(data) {
  const response = await axios.post('http://kafka-service:8080/api/kafka/produce', {
    topic: 'my-topic',
    requestId: 'unique-request-id',
    messages: data,
    metadata: {
      // Any metadata you need
    }
  });
  
  console.log('Messages produced:', response.data);
}
```

### For Consuming Messages:

```javascript
// External Service Code
const WebSocket = require('ws');
const axios = require('axios');

async function consumeFromKafka() {
  // Start consumer
  const response = await axios.post('http://kafka-service:8080/api/kafka/consume', {
    topic: 'my-topic',
    requestId: 'unique-request-id',
    batchSize: 50,
    validationEndpoint: 'https://my-service.com/validate',
    statusUpdateEndpoint: 'https://my-service.com/status'
  });

  // Connect to WebSocket for real-time updates
  const ws = new WebSocket(`ws://kafka-service:8080/ws?requestId=unique-request-id`);
  
  ws.on('message', (data) => {
    const message = JSON.parse(data);
    console.log('Received update:', message);
  });
}
```

## 📄 License

MIT License

## 🤝 Contributing

Contributions welcome! Please read CONTRIBUTING.md first.

## 📧 Support

For issues and questions, please open a GitHub issue.
