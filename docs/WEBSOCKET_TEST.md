# WebSocket Testing Guide

## Prerequisites

```bash
npm install ws
```

## Local Testing

```bash
# Default (localhost:8080)
node test-websocket.js <requestId>

# Example
node test-websocket.js e0a228fd-efad-479b-aeac-b851b7572bb0
```

## EC2/Production Testing

```bash
# Set the WebSocket URL
WS_URL=ws://your-ec2-public-ip:8080/ws node test-websocket.js <requestId>

# Or with domain
WS_URL=ws://your-domain.com/ws node test-websocket.js <requestId>

# For WSS (secure WebSocket)
WS_URL=wss://your-domain.com/ws node test-websocket.js <requestId>
```

## Complete Flow Test

1. **Produce messages:**
```bash
curl -X POST http://localhost:8080/api/kafka/produce \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "recipient-validation",
    "requestId": "test-123",
    "messages": [{"serial": "001", "recipientName": "Test User"}],
    "metadata": {"certificateId": 1}
  }'
```

2. **Start WebSocket listener (in separate terminal):**
```bash
node test-websocket.js test-123
```

3. **Start consumer:**
```bash
curl -X POST http://localhost:8080/api/kafka/consume \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "recipient-validation",
    "requestId": "test-123",
    "batchSize": 50,
    "validationEndpoint": "https://your-api.com/validate-batch",
    "statusUpdateEndpoint": "https://your-api.com/update-status"
  }'
```

4. **Watch real-time updates in the WebSocket terminal**

## Browser Testing

Open browser console and run:

```javascript
const ws = new WebSocket('ws://localhost:8080/ws?requestId=test-123');
ws.onmessage = (e) => console.log(JSON.parse(e.data));
ws.onopen = () => console.log('Connected');
```

## Expected Output

```
Connecting to: ws://localhost:8080/ws?requestId=test-123
✅ WebSocket connected
Waiting for messages...

[2026-02-23T08:16:11.820Z] BATCH_VALIDATED
  Batch #1: 45 valid, 5 invalid

[2026-02-23T08:16:12.120Z] BATCH_VALIDATED
  Batch #2: 48 valid, 2 invalid

[2026-02-23T08:16:15.450Z] PROCESSING_COMPLETE
  Summary: 450 valid, 50 invalid
  Total: 500 messages in 10 batches

🔌 WebSocket disconnected
```
