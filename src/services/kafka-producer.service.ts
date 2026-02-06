import { Kafka, Producer, ProducerRecord, RecordMetadata } from 'kafkajs';
import { v4 as uuidv4 } from 'uuid';
import logger from '../utils/logger';
import config from '../config/config';
import { getKafkaClient } from './kafka-client';

/**
 * Reusable Kafka Producer Service
 * Supports producing messages to any topic with flexible configuration
 */
class KafkaProducerService {
  private producer: Producer | null = null;
  private kafka: Kafka;
  private isConnected: boolean = false;
  private reconnecting: boolean = false;

  constructor() {
    this.kafka = getKafkaClient();
    this.producer = this.kafka.producer({
      idempotent: true,
      maxInFlightRequests: 5,
      transactionalId: `${config.kafka.clientId}-txn-${uuidv4()}`,
      retry: {
        maxRetryTime: config.kafka.retry.maxRetryTime,
        initialRetryTime: config.kafka.retry.initialRetryTime,
        retries: config.kafka.retry.retries,
        multiplier: 2,
        factor: 0.2,
      },
    });
  }

  /**
   * Connect to Kafka cluster
   */
  async connect(): Promise<void> {
    if (this.isConnected) {
      logger.debug('Producer already connected');
      return;
    }

    try {
      logger.info('Connecting Kafka producer...');
      await this.producer!.connect();
      this.isConnected = true;
      logger.info('Kafka producer connected successfully');

      // Setup event handlers
      this.setupEventHandlers();
    } catch (error) {
      logger.error('Failed to connect Kafka producer:', error);
      throw error;
    }
  }

  /**
   * Setup event handlers for producer
   */
  private setupEventHandlers(): void {
    this.producer!.on('producer.connect', () => {
      logger.info('Producer connected event');
      this.isConnected = true;
      this.reconnecting = false;
    });

    this.producer!.on('producer.disconnect', () => {
      logger.warn('Producer disconnected event');
      this.isConnected = false;
      this.handleDisconnect();
    });

    this.producer!.on('producer.network.request_timeout', (payload) => {
      logger.warn('Producer request timeout:', payload);
    });
  }

  /**
   * Handle producer disconnect and attempt reconnection
   */
  private async handleDisconnect(): Promise<void> {
    if (this.reconnecting) {
      return;
    }

    this.reconnecting = true;
    logger.info('Attempting to reconnect producer...');

    let retries = 0;
    const maxRetries = 5;
    const retryDelay = 5000;

    while (retries < maxRetries && !this.isConnected) {
      try {
        await new Promise(resolve => setTimeout(resolve, retryDelay));
        await this.connect();
        logger.info('Producer reconnected successfully');
        break;
      } catch (error) {
        retries++;
        logger.error(`Producer reconnection attempt ${retries} failed:`, error);
        
        if (retries >= maxRetries) {
          logger.error('Max reconnection attempts reached. Producer will remain disconnected.');
          this.reconnecting = false;
          throw new Error('Failed to reconnect producer after maximum retries');
        }
      }
    }
  }

  /**
   * Produce a single message to a topic
   */
  async produceMessage(
    topic: string,
    message: any,
    key?: string,
    headers?: Record<string, string>
  ): Promise<RecordMetadata[]> {
    if (!this.isConnected) {
      await this.connect();
    }

    try {
      const correlationId = uuidv4();
      
      const kafkaHeaders: Record<string, Buffer> = {
        'correlation-id': Buffer.from(correlationId),
        'timestamp': Buffer.from(new Date().toISOString()),
        ...(headers && Object.fromEntries(
          Object.entries(headers).map(([k, v]) => [k, Buffer.from(v)])
        )),
      };

      const producerRecord: ProducerRecord = {
        topic,
        messages: [
          {
            key: key || null,
            value: JSON.stringify(message),
            headers: kafkaHeaders,
          },
        ],
      };

      logger.debug(`Producing message to topic: ${topic}, correlation-id: ${correlationId}`);

      const metadata = await this.producer!.send(producerRecord);

      logger.info(
        `Message sent successfully - topic: ${topic}, ` +
        `partition: ${metadata[0].partition}, ` +
        `offset: ${metadata[0].offset}, ` +
        `correlation-id: ${correlationId}`
      );

      return metadata;
    } catch (error) {
      logger.error(`Failed to produce message to topic ${topic}:`, error);
      throw error;
    }
  }

  /**
   * Produce multiple messages to a topic in batch
   */
  async produceMessagesBatch(
    topic: string,
    messages: any[],
    keyExtractor?: (message: any) => string,
    headers?: Record<string, string>
  ): Promise<RecordMetadata[]> {
    if (!this.isConnected) {
      await this.connect();
    }

    if (!messages || messages.length === 0) {
      throw new Error('Messages array cannot be empty');
    }

    try {
      const batchId = uuidv4();
      logger.info(`Producing batch of ${messages.length} messages to topic: ${topic}, batch-id: ${batchId}`);

      const kafkaMessages = messages.map((message, index) => {
        const messageKey = keyExtractor ? keyExtractor(message) : `${batchId}-${index}`;
        
        const messageHeaders: Record<string, Buffer> = {
          'correlation-id': Buffer.from(batchId),
          'message-index': Buffer.from(String(index)),
          'timestamp': Buffer.from(new Date().toISOString()),
          ...(headers && Object.fromEntries(
            Object.entries(headers).map(([k, v]) => [k, Buffer.from(v)])
          )),
        };

        return {
          key: messageKey,
          value: JSON.stringify(message),
          headers: messageHeaders,
        };
      });

      const producerRecord: ProducerRecord = {
        topic,
        messages: kafkaMessages,
      };

      const metadata = await this.producer!.send(producerRecord);

      logger.info(
        `Batch sent successfully - topic: ${topic}, ` +
        `messages: ${messages.length}, ` +
        `batch-id: ${batchId}`
      );

      return metadata;
    } catch (error) {
      logger.error(`Failed to produce batch to topic ${topic}:`, error);
      throw error;
    }
  }

  /**
   * Produce messages using transactions (exactly-once semantics)
   */
  async produceMessagesTransactional(
    topic: string,
    messages: any[],
    keyExtractor?: (message: any) => string
  ): Promise<RecordMetadata[]> {
    if (!this.isConnected) {
      await this.connect();
    }

    const transaction = await this.producer!.transaction();

    try {
      logger.debug(`Starting transaction for topic: ${topic}`);

      const kafkaMessages = messages.map((message, index) => ({
        key: keyExtractor ? keyExtractor(message) : String(index),
        value: JSON.stringify(message),
      }));

      const metadata = await transaction.send({
        topic,
        messages: kafkaMessages,
      });

      await transaction.commit();
      logger.info(`Transaction committed successfully for topic: ${topic}, messages: ${messages.length}`);

      return metadata;
    } catch (error) {
      logger.error(`Transaction failed for topic ${topic}:`, error);
      await transaction.abort();
      throw error;
    }
  }

  /**
   * Send messages to multiple topics atomically
   */
  async produceToMultipleTopics(
    topicMessages: Array<{ topic: string; messages: any[]; keyExtractor?: (message: any) => string }>
  ): Promise<void> {
    if (!this.isConnected) {
      await this.connect();
    }

    const transaction = await this.producer!.transaction();

    try {
      logger.debug(`Starting multi-topic transaction for ${topicMessages.length} topics`);

      for (const { topic, messages, keyExtractor } of topicMessages) {
        const kafkaMessages = messages.map((message, index) => ({
          key: keyExtractor ? keyExtractor(message) : String(index),
          value: JSON.stringify(message),
        }));

        await transaction.send({
          topic,
          messages: kafkaMessages,
        });
      }

      await transaction.commit();
      logger.info('Multi-topic transaction committed successfully');
    } catch (error) {
      logger.error('Multi-topic transaction failed:', error);
      await transaction.abort();
      throw error;
    }
  }

  /**
   * Disconnect producer
   */
  async disconnect(): Promise<void> {
    if (!this.isConnected) {
      return;
    }

    try {
      logger.info('Disconnecting Kafka producer...');
      await this.producer!.disconnect();
      this.isConnected = false;
      logger.info('Kafka producer disconnected successfully');
    } catch (error) {
      logger.error('Error disconnecting producer:', error);
      throw error;
    }
  }

  /**
   * Check if producer is connected
   */
  isProducerConnected(): boolean {
    return this.isConnected;
  }
}

// Singleton instance
let producerInstance: KafkaProducerService | null = null;

export const getKafkaProducerService = (): KafkaProducerService => {
  if (!producerInstance) {
    producerInstance = new KafkaProducerService();
  }
  return producerInstance;
};

export default KafkaProducerService;
