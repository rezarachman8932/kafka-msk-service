export interface ProduceRequest {
  topic: string;
  requestId: string;
  messages: any[];
  metadata?: Record<string, any>;
  key?: string;
}

export interface ProduceResponse {
  success: boolean;
  requestId: string;
  topic: string;
  messageCount: number;
  timestamp: string;
  error?: string;
}

export interface ConsumeRequest {
  topic: string;
  requestId: string;
  batchSize?: number;
  validationEndpoint?: string;
  statusUpdateEndpoint?: string;
  metadata?: Record<string, any>;
}

export interface ConsumeResponse {
  success: boolean;
  requestId: string;
  consumerId: string;
  status: string;
  timestamp: string;
  error?: string;
}

export interface RecipientData {
  serial: string;
  recipientName: string;
  recipientEmail: string;
  recipientPhone?: string;
  recipientNRIC?: string;
  recipientStudentId?: string;
  recipientCumulativeScore?: string;
  institutionName?: string;
  level?: string;
  recipientEmailCC?: string;
  admissionDate?: string;
  graduationDate?: string;
  expiresOn?: string;
  rePrintDate?: string;
  coHortNo?: string;
}

export interface ValidationBatchRequest {
  requestId: string;
  batch: RecipientData[];
  batchNumber: number;
  certificateUuid?: string;
  certificateId?: number;
  issuerId?: number;
  existingSerials?: string[];
  existingEmailLevelPairs?: string[];
  transcripts?: any;
}

export interface ValidationError {
  recipient: RecipientData;
  errors: string[];
  warnings: string[];
}

export interface ValidationBatchResponse {
  status: boolean;
  requestId: string;
  batchNumber: number;
  totalInBatch: number;
  validCount: number;
  invalidCount: number;
  valid: RecipientData[];
  invalid: ValidationError[];
  timestamp: string;
}

export interface StatusUpdateRequest {
  requestId: string;
  status: 'completed' | 'failed' | 'processing';
  summary: {
    totalValid: number;
    totalInvalid: number;
    totalProcessed: number;
    totalBatches: number;
    successfulBatches: number;
    failedBatches: number;
  };
}

export interface StatusUpdateResponse {
  status: boolean;
  data: {
    requestId: string;
    message: string;
    status: string;
  };
  timestamp: string;
}

export interface WebSocketMessage {
  type: 'BATCH_VALIDATED' | 'BATCH_ERROR' | 'PROCESSING_COMPLETE' | 'ERROR';
  requestId: string;
  batchNumber?: number;
  validCount?: number;
  invalidCount?: number;
  data?: any;
  error?: string;
  timestamp: string;
}

export interface BatchProcessingJob {
  requestId: string;
  topic: string;
  messages: any[];
  batchSize: number;
  metadata: Record<string, any>;
  validationEndpoint: string;
  statusUpdateEndpoint: string;
}

export interface ConsumerState {
  requestId: string;
  consumerId: string;
  topic: string;
  status: 'initializing' | 'running' | 'completed' | 'failed' | 'stopped';
  totalMessages: number;
  processedMessages: number;
  totalBatches: number;
  processedBatches: number;
  validCount: number;
  invalidCount: number;
  startTime: Date;
  endTime?: Date;
}

export interface KafkaMessage {
  key: string | null;
  value: any;
  timestamp: string;
  partition: number;
  offset: string;
  headers?: Record<string, string>;
}

export interface TopicConfig {
  topic: string;
  numPartitions?: number;
  replicationFactor?: number;
  configEntries?: Array<{ name: string; value: string }>;
}
