# API Documentation

Complete API reference for the Kafka MSK Service.

## Base URL

```
http://localhost:8080/api/kafka
```

## Authentication

Currently, the API doesn't require authentication. In production, you should implement:
- JWT tokens
- API keys
- OAuth 2.0

## Error Responses

All endpoints return errors in the following format:

```json
{
  "success": false,
  "error": "Error message here",
  "errors": [  // For validation errors
    {
      "field": "topic",
      "message": "Topic is required"
    }
  ]
}
```

## HTTP Status Codes

- `200 OK`: Request successful
- `201 Created`: Resource created successfully
- `400 Bad Request`: Invalid request data
- `404 Not Found`: Resource not found
- `429 Too Many Requests`: Rate limit exceeded
- `500 Internal Server Error`: Server error

---

## Producer Endpoints

### 1. Produce Messages

Send messages to a Kafka topic.

**Endpoint**: `POST /api/kafka/produce`

**Request Body**:
```json
{
  "topic": "string (required)",
  "requestId": "string (optional, auto-generated if not provided)",
  "messages": "array (required, min: 1 item)",
  "metadata": "object (optional)",
  "key": "string (optional, used for partitioning)"
}
```

**Example Request**:
```bash
curl -X POST http://localhost:8080/api/kafka/produce \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "recipient-validation",
    "requestId": "req-123",
    "messages": [
      {
        "serial": "012626-042",
        "recipientName": "John Doe",
        "recipientEmail": "john@example.com"
      },
      {
        "serial": "012626-043",
        "recipientName": "Jane Smith",
        "recipientEmail": "jane@example.com"
      }
    ],
    "metadata": {
      "certificateId": 71,
      "issuerId": 30
    }
  }'
```

**Success Response** (200 OK):
```json
{
  "success": true,
  "requestId": "req-123",
  "topic": "recipient-validation",
  "messageCount": 2,
  "timestamp": "2026-02-02T10:30:00.000Z"
}
```

**Error Response** (400 Bad Request):
```json
{
  "success": false,
  "errors": [
    {
      "msg": "Topic is required",
      "param": "topic",
      "location": "body"
    }
  ]
}
```

---

## Consumer Endpoints

### 1. Start Consumer

Start consuming messages from a topic with batch processing.

**Endpoint**: `POST /api/kafka/consume`

**Request Body**:
```json
{
  "topic": "string (required)",
  "requestId": "string (required)",
  "batchSize": "number (optional, default: 50, range: 1-1000)",
  "validationEndpoint": "string (optional, default from config)",
  "statusUpdateEndpoint": "string (optional, default from config)",
  "metadata": "object (optional)"
}
```

**Example Request**:
```bash
curl -X POST http://localhost:8080/api/kafka/consume \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "recipient-validation",
    "requestId": "req-123",
    "batchSize": 50,
    "validationEndpoint": "https://api.example.com/api/recipient-batch/validate-batch",
    "statusUpdateEndpoint": "https://api.example.com/api/recipient-batch/update-status",
    "metadata": {
      "certificateUuid": "a66d9675-9424-464d-ba6c-9c9c5ca3b754",
      "certificateId": 71,
      "issuerId": 30
    }
  }'
```

**Success Response** (200 OK):
```json
{
  "success": true,
  "requestId": "req-123",
  "consumerId": "consumer-req-123",
  "status": "started",
  "timestamp": "2026-02-02T10:30:05.000Z"
}
```

### 2. Get Consumer Status

Get current status of a consumer.

**Endpoint**: `GET /api/kafka/status/:requestId`

**Example Request**:
```bash
curl http://localhost:8080/api/kafka/status/req-123
```

**Success Response** (200 OK):
```json
{
  "success": true,
  "status": {
    "requestId": "req-123",
    "consumerId": "consumer-req-123",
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

**Error Response** (404 Not Found):
```json
{
  "success": false,
  "error": "No consumer found for requestId: req-123"
}
```

### 3. Stop Consumer

Stop a running consumer.

**Endpoint**: `POST /api/kafka/stop/:requestId`

**Example Request**:
```bash
curl -X POST http://localhost:8080/api/kafka/stop/req-123
```

**Success Response** (200 OK):
```json
{
  "success": true,
  "message": "Consumer stopped for requestId: req-123"
}
```

### 4. Pause Consumer

Temporarily pause a consumer (can be resumed).

**Endpoint**: `POST /api/kafka/pause/:requestId`

**Example Request**:
```bash
curl -X POST http://localhost:8080/api/kafka/pause/req-123
```

**Success Response** (200 OK):
```json
{
  "success": true,
  "message": "Consumer paused for requestId: req-123"
}
```

### 5. Resume Consumer

Resume a paused consumer.

**Endpoint**: `POST /api/kafka/resume/:requestId`

**Example Request**:
```bash
curl -X POST http://localhost:8080/api/kafka/resume/req-123
```

**Success Response** (200 OK):
```json
{
  "success": true,
  "message": "Consumer resumed for requestId: req-123"
}
```

### 6. List Active Consumers

Get all currently active consumers.

**Endpoint**: `GET /api/kafka/consumers`

**Example Request**:
```bash
curl http://localhost:8080/api/kafka/consumers
```

**Success Response** (200 OK):
```json
{
  "success": true,
  "count": 2,
  "jobs": [
    {
      "requestId": "req-123",
      "consumerId": "consumer-req-123",
      "topic": "recipient-validation",
      "status": "running",
      "totalMessages": 500,
      "processedMessages": 250,
      "startTime": "2026-02-02T10:30:05.000Z"
    },
    {
      "requestId": "req-456",
      "consumerId": "consumer-req-456",
      "topic": "another-topic",
      "status": "completed",
      "totalMessages": 1000,
      "processedMessages": 1000,
      "startTime": "2026-02-02T09:00:00.000Z",
      "endTime": "2026-02-02T09:15:00.000Z"
    }
  ]
}
```

---

## Topic Management Endpoints

### 1. List Topics

Get all topics in the cluster.

**Endpoint**: `GET /api/kafka/topics`

**Example Request**:
```bash
curl http://localhost:8080/api/kafka/topics
```

**Success Response** (200 OK):
```json
{
  "success": true,
  "count": 3,
  "topics": [
    "recipient-validation",
    "another-topic",
    "__consumer_offsets"
  ]
}
```

### 2. Get Topic Metadata

Get detailed metadata for a specific topic.

**Endpoint**: `GET /api/kafka/topics/:topic`

**Example Request**:
```bash
curl http://localhost:8080/api/kafka/topics/recipient-validation
```

**Success Response** (200 OK):
```json
{
  "success": true,
  "metadata": {
    "topics": [
      {
        "name": "recipient-validation",
        "partitions": [
          {
            "partitionId": 0,
            "leader": 1,
            "replicas": [1, 2, 3],
            "isr": [1, 2, 3]
          },
          {
            "partitionId": 1,
            "leader": 2,
            "replicas": [2, 3, 1],
            "isr": [2, 3, 1]
          }
        ]
      }
    ]
  }
}
```

### 3. Create Topic

Create a new topic.

**Endpoint**: `POST /api/kafka/topics`

**Request Body**:
```json
{
  "topic": "string (required)",
  "numPartitions": "number (optional, default: 3)",
  "replicationFactor": "number (optional, default: 3)"
}
```

**Example Request**:
```bash
curl -X POST http://localhost:8080/api/kafka/topics \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "new-topic",
    "numPartitions": 5,
    "replicationFactor": 3
  }'
```

**Success Response** (201 Created):
```json
{
  "success": true,
  "message": "Topic created: new-topic"
}
```

---

## Health Check Endpoints

### 1. Application Health

**Endpoint**: `GET /health`

**Example Request**:
```bash
curl http://localhost:8080/health
```

**Success Response** (200 OK):
```json
{
  "status": "healthy",
  "timestamp": "2026-02-02T10:30:00.000Z",
  "uptime": 3600.5
}
```

### 2. Kafka Service Health

**Endpoint**: `GET /api/kafka/health`

**Example Request**:
```bash
curl http://localhost:8080/api/kafka/health
```

**Success Response** (200 OK):
```json
{
  "status": "healthy",
  "timestamp": "2026-02-02T10:30:00.000Z",
  "producer": {
    "connected": true
  },
  "consumers": {
    "active": 2
  }
}
```

---

## WebSocket API

### Connection

**Endpoint**: `ws://localhost:8080/ws?requestId=<requestId>`

**Example**:
```javascript
const ws = new WebSocket('ws://localhost:8080/ws?requestId=req-123');

ws.onopen = () => console.log('Connected');
ws.onmessage = (event) => {
  const message = JSON.parse(event.data);
  console.log('Message:', message);
};
```

### Message Types

#### 1. Connection Confirmation
```json
{
  "type": "ERROR",
  "requestId": "req-123",
  "data": {
    "message": "Connected successfully",
    "clientId": "abc-123"
  },
  "timestamp": "2026-02-02T10:30:00.000Z"
}
```

#### 2. Batch Validated
```json
{
  "type": "BATCH_VALIDATED",
  "requestId": "req-123",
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

#### 3. Batch Error
```json
{
  "type": "BATCH_ERROR",
  "requestId": "req-123",
  "batchNumber": 2,
  "error": "Validation API timeout",
  "timestamp": "2026-02-02T10:30:15.000Z"
}
```

#### 4. Processing Complete
```json
{
  "type": "PROCESSING_COMPLETE",
  "requestId": "req-123",
  "data": {
    "status": "completed",
    "summary": {
      "totalValid": 450,
      "totalInvalid": 50,
      "totalProcessed": 500,
      "totalBatches": 10,
      "successfulBatches": 10,
      "failedBatches": 0
    },
    "message": "Status updated successfully"
  },
  "timestamp": "2026-02-02T10:45:00.000Z"
}
```

#### 5. Error
```json
{
  "type": "ERROR",
  "requestId": "req-123",
  "error": "Error message",
  "timestamp": "2026-02-02T10:30:20.000Z"
}
```

---

## Rate Limiting

- **Window**: 15 minutes (900,000 ms)
- **Max Requests**: 100 per window per IP
- **Response** (429 Too Many Requests):
```json
{
  "success": false,
  "error": "Too many requests from this IP, please try again later"
}
```

---

## Example Workflows

### Complete Producer-Consumer Flow

```javascript
const axios = require('axios');
const WebSocket = require('ws');

async function completeWorkflow() {
  // Step 1: Produce messages
  const produceResponse = await axios.post('http://localhost:8080/api/kafka/produce', {
    topic: 'my-topic',
    requestId: 'workflow-001',
    messages: [/* your data */]
  });
  
  console.log('Messages produced:', produceResponse.data);
  
  // Step 2: Connect to WebSocket for real-time updates
  const ws = new WebSocket('ws://localhost:8080/ws?requestId=workflow-001');
  
  ws.on('message', (data) => {
    const message = JSON.parse(data);
    console.log('WebSocket update:', message);
    
    if (message.type === 'PROCESSING_COMPLETE') {
      console.log('Processing complete!', message.data);
      ws.close();
    }
  });
  
  // Step 3: Start consumer
  const consumeResponse = await axios.post('http://localhost:8080/api/kafka/consume', {
    topic: 'my-topic',
    requestId: 'workflow-001',
    batchSize: 50,
    validationEndpoint: 'https://api.example.com/validate',
    statusUpdateEndpoint: 'https://api.example.com/status'
  });
  
  console.log('Consumer started:', consumeResponse.data);
}

completeWorkflow();
```
