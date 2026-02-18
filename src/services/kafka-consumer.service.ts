import {
  Consumer,
  EachMessagePayload,
  Kafka,
  KafkaMessage as KafkaJSMessage,
} from 'kafkajs';
import { v4 as uuidv4 } from 'uuid';
import logger from '../utils/logger';
import config from '../config/config';
import { getKafkaClient } from './kafka-client';
import { ConsumerState, KafkaMessage } from '../types';
import { EventEmitter } from 'events';

/**
 * Reusable Kafka Consumer Service with batch processing support
 */
class KafkaConsumerService extends EventEmitter {
  private consumer: Consumer | null = null;
  private kafka: Kafka;
  private isConnected: boolean = false;
  private isConsuming: boolean = false;
  private reconnecting: boolean = false;
  private messageBuffer: KafkaMessage[] = [];
  private batchTimer: NodeJS.Timeout | null = null;
  private consumerState: Map<string, ConsumerState> = new Map();
  private subscribedTopics: Set<string> = new Set();

  constructor(groupId?: string) {
    super();
    this.kafka = getKafkaClient();
    this.consumer = this.kafka.consumer({
      groupId: groupId || config.kafka.groupId,
      sessionTimeout: 30000,
      heartbeatInterval: 3000,
      maxWaitTimeInMs: 5000,
      maxBytesPerPartition: 1048576,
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
      logger.debug('Consumer already connected');
      return;
    }

    try {
      logger.info('Connecting Kafka consumer...');
      await this.consumer!.connect();
      this.isConnected = true;
      logger.info('Kafka consumer connected successfully');

      this.setupEventHandlers();
    } catch (error) {
      logger.error('Failed to connect Kafka consumer:', error);
      throw error;
    }
  }

  /**
   * Setup event handlers for consumer
   */
  private setupEventHandlers(): void {
    this.consumer!.on('consumer.connect', () => {
      logger.info('Consumer connected event');
      this.isConnected = true;
      this.reconnecting = false;
    });

    this.consumer!.on('consumer.disconnect', () => {
      logger.warn('Consumer disconnected event');
      this.isConnected = false;
      this.handleDisconnect();
    });

    this.consumer!.on('consumer.crash', (error) => {
      logger.error('Consumer crashed:', error);
      this.handleDisconnect();
    });

    this.consumer!.on('consumer.group_join', (payload) => {
      logger.info('Consumer joined group:', payload);
    });

    this.consumer!.on('consumer.rebalancing', () => {
      logger.info('Consumer rebalancing');
    });
  }

  /**
   * Handle consumer disconnect and attempt reconnection
   */
  private async handleDisconnect(): Promise<void> {
    if (this.reconnecting) {
      return;
    }

    this.reconnecting = true;
    logger.info('Attempting to reconnect consumer...');

    let retries = 0;
    const maxRetries = 5;
    const retryDelay = 5000;

    while (retries < maxRetries && !this.isConnected) {
      try {
        await new Promise(resolve => setTimeout(resolve, retryDelay));
        await this.connect();
        logger.info('Consumer reconnected successfully');
        break;
      } catch (error) {
        retries++;
        logger.error(`Consumer reconnection attempt ${retries} failed:`, error);
        
        if (retries >= maxRetries) {
          logger.error('Max reconnection attempts reached. Consumer will remain disconnected.');
          this.reconnecting = false;
          throw new Error('Failed to reconnect consumer after maximum retries');
        }
      }
    }
  }

  /**
   * Subscribe to a topic
   */
  async subscribe(topic: string, fromBeginning: boolean = true): Promise<void> {
    if (!this.isConnected) {
      await this.connect();
    }

    try {
      await this.consumer!.subscribe({ topic, fromBeginning });
      this.subscribedTopics.add(topic);
      logger.info(`Subscribed to topic: ${topic}, fromBeginning: ${fromBeginning}`);
    } catch (error) {
      logger.error(`Failed to subscribe to topic ${topic}:`, error);
      throw error;
    }
  }

  /**
   * Subscribe to multiple topics
   */
  async subscribeToTopics(topics: string[], fromBeginning: boolean = false): Promise<void> {
    if (!this.isConnected) {
      await this.connect();
    }

    try {
      for (const topic of topics) {
        await this.consumer!.subscribe({ topic, fromBeginning });
        this.subscribedTopics.add(topic);
      }
      logger.info(`Subscribed to topics: ${topics.join(', ')}`);
    } catch (error) {
      logger.error('Failed to subscribe to topics:', error);
      throw error;
    }
  }

  /**
   * Start consuming messages with simple callback
   */
  async consume(
    messageHandler: (message: KafkaMessage) => Promise<void>
  ): Promise<void> {
    if (!this.isConnected) {
      await this.connect();
    }

    try {
      this.isConsuming = true;
      logger.info('Starting message consumption...');

      await this.consumer!.run({
        autoCommit: false,
        eachMessage: async (payload: EachMessagePayload) => {
          const { topic, partition, message } = payload;

          try {
            const kafkaMessage: KafkaMessage = this.parseMessage(
              topic,
              partition,
              message
            );

            logger.debug(
              `Received message - topic: ${topic}, partition: ${partition}, offset: ${message.offset}`
            );

            await messageHandler(kafkaMessage);

            // Manual commit after successful processing
            await payload.heartbeat();
            await this.consumer!.commitOffsets([
              {
                topic,
                partition,
                offset: (Number(message.offset) + 1).toString(),
              },
            ]);

            logger.debug(`Committed offset: ${message.offset} for topic: ${topic}`);
          } catch (error) {
            logger.error(
              `Error processing message - topic: ${topic}, offset: ${message.offset}:`,
              error
            );
            // Don't commit on error - message will be reprocessed
            throw error;
          }
        },
      });
    } catch (error) {
      this.isConsuming = false;
      logger.error('Error in message consumption:', error);
      throw error;
    }
  }

  /**
   * Start consuming messages with batch processing
   */
  async consumeWithBatching(
    requestId: string,
    topic: string,
    batchSize: number,
    batchHandler: (batch: KafkaMessage[], batchNumber: number) => Promise<void>,
    options?: {
      batchTimeoutMs?: number;
      maxConcurrent?: number;
    }
  ): Promise<void> {
    if (!this.isConnected) {
      await this.connect();
    }

    const batchTimeoutMs = options?.batchTimeoutMs || config.batch.timeoutMs;
    let batchNumber = 0;
    let processingBatches = 0;
    const maxConcurrent = options?.maxConcurrent || config.batch.maxConcurrent;

    // Initialize consumer state
    const state: ConsumerState = {
      requestId,
      consumerId: uuidv4(),
      topic,
      status: 'initializing',
      totalMessages: 0,
      processedMessages: 0,
      totalBatches: 0,
      processedBatches: 0,
      validCount: 0,
      invalidCount: 0,
      startTime: new Date(),
    };
    this.consumerState.set(requestId, state);

    try {
      this.isConsuming = true;
      state.status = 'running';
      logger.info(
        `Starting batch consumption - requestId: ${requestId}, topic: ${topic}, batchSize: ${batchSize}`
      );

      const processBatch = async () => {
        if (this.messageBuffer.length >= batchSize) {
          const batch = this.messageBuffer.splice(0, batchSize);
          batchNumber++;
          state.totalBatches = batchNumber;
          const currentBatchNumber = batchNumber;

          // Wait if we have too many concurrent batches
          while (processingBatches >= maxConcurrent) {
            await new Promise(resolve => setTimeout(resolve, 100));
          }

          processingBatches++;
          
          // Process batch asynchronously
          this.processBatchAsync(
            batch,
            currentBatchNumber,
            batchHandler,
            state
          ).finally(() => {
            processingBatches--;
          });
        }
      };

      await this.consumer!.run({
        autoCommit: false,
        eachMessage: async (payload: EachMessagePayload) => {
          const { topic, partition, message } = payload;

          try {
            const kafkaMessage = this.parseMessage(topic, partition, message);
            this.messageBuffer.push(kafkaMessage);
            state.totalMessages++;

            // Process batch when size is reached
            await processBatch();

            // Reset batch timer
            if (this.batchTimer) {
              clearTimeout(this.batchTimer);
            }

            // Set timeout to process remaining messages
            this.batchTimer = setTimeout(async () => {
              if (this.messageBuffer.length > 0) {
                const batch = this.messageBuffer.splice(0, this.messageBuffer.length);
                batchNumber++;
                state.totalBatches = batchNumber;
                const currentBatchNumber = batchNumber;

                processingBatches++;
                await this.processBatchAsync(
                  batch,
                  currentBatchNumber,
                  batchHandler,
                  state
                ).finally(() => {
                  processingBatches--;
                });
              }
            }, batchTimeoutMs);

            // Commit offset
            await payload.heartbeat();
            await this.consumer!.commitOffsets([
              {
                topic,
                partition,
                offset: (Number(message.offset) + 1).toString(),
              },
            ]);
          } catch (error) {
            logger.error(`Error processing message in batch:`, error);
            this.emit('batch-error', { requestId, error });
          }
        },
      });
    } catch (error) {
      this.isConsuming = false;
      state.status = 'failed';
      state.endTime = new Date();
      logger.error('Error in batch consumption:', error);
      throw error;
    }
  }

  /**
   * Process a batch asynchronously
   */
  private async processBatchAsync(
    batch: KafkaMessage[],
    batchNumber: number,
    batchHandler: (batch: KafkaMessage[], batchNumber: number) => Promise<void>,
    state: ConsumerState
  ): Promise<void> {
    try {
      logger.info(
        `Processing batch ${batchNumber} with ${batch.length} messages - requestId: ${state.requestId}`
      );

      await batchHandler(batch, batchNumber);

      state.processedBatches++;
      state.processedMessages += batch.length;

      this.emit('batch-processed', {
        requestId: state.requestId,
        batchNumber,
        messageCount: batch.length,
      });

      logger.info(
        `Batch ${batchNumber} processed successfully - requestId: ${state.requestId}`
      );
    } catch (error) {
      logger.error(`Error processing batch ${batchNumber}:`, error);

      state.processedBatches++;
      state.processedMessages += batch.length;

      this.emit('batch-error', {
        requestId: state.requestId,
        batchNumber,
        error,
      });
    }
  }

  /**
   * Parse Kafka message
   */
  private parseMessage(
    _topic: string,
    partition: number,
    message: KafkaJSMessage
  ): KafkaMessage {
    const headers: Record<string, string> = {};
    if (message.headers) {
      Object.entries(message.headers).forEach(([key, value]) => {
        if (value) {
          headers[key] = value.toString();
        }
      });
    }

    let parsedValue: any;
    try {
      parsedValue = message.value
        ? JSON.parse(message.value.toString())
        : null;
    } catch (error) {
      parsedValue = message.value ? message.value.toString() : null;
    }

    return {
      key: message.key ? message.key.toString() : null,
      value: parsedValue,
      timestamp: message.timestamp,
      partition,
      offset: message.offset,
      headers,
    };
  }

  /**
   * Stop consuming messages
   */
  async stop(): Promise<void> {
    try {
      if (this.batchTimer) {
        clearTimeout(this.batchTimer);
        this.batchTimer = null;
      }

      this.isConsuming = false;
      logger.info('Stopped consuming messages');
    } catch (error) {
      logger.error('Error stopping consumer:', error);
      throw error;
    }
  }

  /**
   * Pause consumption
   */
  async pause(topics?: string[]): Promise<void> {
    try {
      if (topics) {
        await this.consumer!.pause(topics.map(topic => ({ topic })));
        logger.info(`Paused consumption for topics: ${topics.join(', ')}`);
      } else {
        const allTopics = Array.from(this.subscribedTopics).map(topic => ({ topic }));
        await this.consumer!.pause(allTopics);
        logger.info('Paused all consumption');
      }
    } catch (error) {
      logger.error('Error pausing consumer:', error);
      throw error;
    }
  }

  /**
   * Resume consumption
   */
  async resume(topics?: string[]): Promise<void> {
    try {
      if (topics) {
        await this.consumer!.resume(topics.map(topic => ({ topic })));
        logger.info(`Resumed consumption for topics: ${topics.join(', ')}`);
      } else {
        const allTopics = Array.from(this.subscribedTopics).map(topic => ({ topic }));
        await this.consumer!.resume(allTopics);
        logger.info('Resumed all consumption');
      }
    } catch (error) {
      logger.error('Error resuming consumer:', error);
      throw error;
    }
  }

  /**
   * Seek to a specific offset
   */
  async seek(topic: string, partition: number, offset: string): Promise<void> {
    try {
      await this.consumer!.seek({ topic, partition, offset });
      logger.info(`Seeked to offset ${offset} on topic ${topic}, partition ${partition}`);
    } catch (error) {
      logger.error('Error seeking offset:', error);
      throw error;
    }
  }

  /**
   * Get consumer state
   */
  getConsumerState(requestId: string): ConsumerState | undefined {
    return this.consumerState.get(requestId);
  }

  /**
   * Disconnect consumer
   */
  async disconnect(): Promise<void> {
    if (!this.isConnected) {
      return;
    }

    try {
      await this.stop();
      logger.info('Disconnecting Kafka consumer...');
      await this.consumer!.disconnect();
      this.isConnected = false;
      this.messageBuffer = [];
      this.subscribedTopics.clear();
      logger.info('Kafka consumer disconnected successfully');
    } catch (error) {
      logger.error('Error disconnecting consumer:', error);
      throw error;
    }
  }

  /**
   * Check if consumer is connected
   */
  isConsumerConnected(): boolean {
    return this.isConnected;
  }

  /**
   * Check if consumer is actively consuming
   */
  isActivelyConsuming(): boolean {
    return this.isConsuming;
  }
}

export default KafkaConsumerService;