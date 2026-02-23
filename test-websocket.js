const WebSocket = require('ws');

// Configuration
const WS_URL = process.env.WS_URL || 'ws://localhost:8080/ws';
const REQUEST_ID = process.argv[2] || 'e0a228fd-efad-479b-aeac-b851b7572bb0';

console.log(`Connecting to: ${WS_URL}?requestId=${REQUEST_ID}`);

const ws = new WebSocket(`${WS_URL}?requestId=${REQUEST_ID}`);

ws.on('open', () => {
  console.log('✅ WebSocket connected');
  console.log('Waiting for messages...\n');
});

ws.on('message', (data) => {
  const message = JSON.parse(data.toString());
  
  console.log(`[${new Date().toISOString()}] ${message.type}`);
  
  switch (message.type) {
    case 'BATCH_VALIDATED':
      console.log(`  Batch #${message.batchNumber}: ${message.validCount} valid, ${message.invalidCount} invalid`);
      break;
    case 'BATCH_ERROR':
      console.log(`  Batch #${message.batchNumber}: ERROR - ${message.error}`);
      break;
    case 'PROCESSING_COMPLETE':
      console.log(`  Summary: ${message.data.summary.totalValid} valid, ${message.data.summary.totalInvalid} invalid`);
      console.log(`  Total: ${message.data.summary.totalProcessed} messages in ${message.data.summary.totalBatches} batches`);
      break;
  }
  console.log('');
});

ws.on('error', (error) => {
  console.error('❌ WebSocket error:', error.message);
});

ws.on('close', () => {
  console.log('🔌 WebSocket disconnected');
  process.exit(0);
});

// Handle Ctrl+C
process.on('SIGINT', () => {
  console.log('\nClosing connection...');
  ws.close();
});
