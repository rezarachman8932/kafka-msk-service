import dotenv from 'dotenv';

dotenv.config();

interface Config {
  server: {
    nodeEnv: string;
    port: number;
    host: string;
  };
  kafka: {
    env: string;
    brokers: string[];
    clientId: string;
    groupId: string;
    authMode: string;
    ssl: boolean;
    connectionTimeout: number;
    requestTimeout: number;
    retry: {
      maxRetryTime: number;
      initialRetryTime: number;
      retries: number;
    };
  };
  aws: {
    region: string;
  };
  batch: {
    size: number;
    timeoutMs: number;
    maxConcurrent: number;
  };
  externalApi: {
    baseUrl: string;
    validationEndpoint: string;
    statusUpdateEndpoint: string;
    timeout: number;
    maxRetries: number;
  };
  websocket: {
    port: number;
    path: string;
  };
  redis: {
    host: string;
    port: number;
    password?: string;
  };
  logging: {
    level: string;
  };
  rateLimit: {
    windowMs: number;
    maxRequests: number;
  };
  topic: {
    numPartitions: number;
    replicationFactor: number;
    autoCreate: boolean;
  };
  monitoring: {
    enableMetrics: boolean;
    metricsPort: number;
  };
}

const config: Config = {
  server: {
    nodeEnv: process.env.NODE_ENV || 'development',
    port: parseInt(process.env.PORT || '8080', 10),
    host: process.env.HOST || '0.0.0.0',
  },
  kafka: {
    env: process.env.KAFKA_ENV || 'local', // 'aws' || 'local'
    brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
    clientId: process.env.KAFKA_CLIENT_ID || 'kafka-msk-service',
    groupId: process.env.KAFKA_GROUP_ID || 'kafka-msk-consumer-group',
    authMode: process.env.KAFKA_AUTH_MODE || 'local', // 'iam' || 'local'
    ssl: process.env.KAFKA_SSL === 'true',
    connectionTimeout: 30000,
    requestTimeout: 30000,
    retry: {
      maxRetryTime: 30000,
      initialRetryTime: 300,
      retries: 8,
    },
  },
  aws: {
    region: process.env.AWS_REGION || 'us-east-1',
  },
  batch: {
    size: parseInt(process.env.BATCH_SIZE || '50', 10),
    timeoutMs: parseInt(process.env.BATCH_TIMEOUT_MS || '5000', 10),
    maxConcurrent: parseInt(process.env.MAX_CONCURRENT_BATCHES || '5', 10),
  },
  externalApi: {
    baseUrl: process.env.EXTERNAL_API_BASE_URL || 'http://localhost:8081',
    validationEndpoint: process.env.VALIDATION_ENDPOINT || '/api/recipient-batch/validate-batch',
    statusUpdateEndpoint: process.env.STATUS_UPDATE_ENDPOINT || '/api/recipient-batch/update-status',
    timeout: parseInt(process.env.EXTERNAL_API_TIMEOUT || '30000', 10),
    maxRetries: parseInt(process.env.EXTERNAL_API_MAX_RETRIES || '3', 10),
  },
  websocket: {
    port: parseInt(process.env.WEBSOCKET_PORT || '8081', 10),
    path: process.env.WEBSOCKET_PATH || '/ws',
  },
  redis: {
    host: process.env.REDIS_HOST || 'localhost',
    port: parseInt(process.env.REDIS_PORT || '6379', 10),
    password: process.env.REDIS_PASSWORD,
  },
  logging: {
    level: process.env.LOG_LEVEL || 'info',
  },
  rateLimit: {
    windowMs: parseInt(process.env.RATE_LIMIT_WINDOW_MS || '900000', 10),
    maxRequests: parseInt(process.env.RATE_LIMIT_MAX_REQUESTS || '100', 10),
  },
  topic: {
    numPartitions: parseInt(process.env.TOPIC_NUM_PARTITIONS || '3', 10),
    replicationFactor: parseInt(process.env.TOPIC_REPLICATION_FACTOR || '3', 10),
    autoCreate: process.env.TOPIC_AUTO_CREATE === 'true',
  },
  monitoring: {
    enableMetrics: process.env.ENABLE_METRICS === 'true',
    metricsPort: parseInt(process.env.METRICS_PORT || '9090', 10),
  },
};

export default config;
