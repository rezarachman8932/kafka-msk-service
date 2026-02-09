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
  private isConnected = false;
  private reconnecting = false;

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

  /* -------------------------------------------------------------------------- */
  /*                               Helper methods                               */
  /* -------------------------------------------------------------------------- */

  private toBuffer(value: unknown): Buffer {
    return Buffer.from(
      typeof value === 'string' ? value : JSON.stringify(value)
    );
  }

  private normalizeKey(value?: unknown): string | null {
    if (value === undefined || value === null) return null;
    return String(value);
  }

  private normalizeHeaders(
    headers?: Record<string, unknown>
  ): Record<string, Buffer> {
    if (!headers) return {};
    return Object.fromEntries(
      Object.entries(headers).map(([k, v]) => [k, this.toBuffer(v)])
    );
  }

  /* -------------------------------------------------------------------------- */
  /*                                Connection                                  */
  /* -------------------------------------------------------------------------- */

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
      this.setupEventHandlers();
    } catch (error) {
      logger.error('Failed to connect Kafka producer:', error);
      throw error;
    }
  }

  private setupEventHandlers(): void {
    this.producer!.on('producer.connect', () => {
      this.isConnected = true;
      this.reconnecting = false;
      logger.info('Producer connected event');
    });

    this.producer!.on('producer.disconnect', () => {
      this.isConnected = false;
      logger.warn('Producer disconnected event');
      this.handleDisconnect().catch(() => undefined);
    });

    this.producer!.on('producer.network.request_timeout', payload => {
      logger.warn('Producer request timeout:', payload);
    });
  }

  private async handleDisconnect(): Promise<void> {
    if (this.reconnecting) return;

    this.reconnecting = true;
    let retries = 0;

    while (retries < 5 && !this.isConnected) {
      try {
        await new Promise(r => setTimeout(r, 5000));
        await this.connect();
        logger.info('Producer reconnected successfully');
        return;
      } catch (err) {
        retries++;
        logger.error(`Reconnect attempt ${retries} failed`, err);
      }
    }

    this.reconnecting = false;
    throw new Error('Failed to reconnect Kafka producer');
  }

  /* -------------------------------------------------------------------------- */
  /*                            Single message send                              */
  /* -------------------------------------------------------------------------- */

  async produceMessage(
    topic: string,
    message: unknown,
    key?: unknown,
    headers?: Record<string, unknown>
  ): Promise<RecordMetadata[]> {
    if (!this.isConnected) await this.connect();

    const correlationId = uuidv4();

    const producerRecord: ProducerRecord = {
      topic,
      messages: [
        {
          key: this.normalizeKey(key),
          value: JSON.stringify(message),
          headers: {
            'correlation-id': this.toBuffer(correlationId),
            'timestamp': this.toBuffer(new Date().toISOString()),
            ...this.normalizeHeaders(headers),
          },
        },
      ],
    };

    const metadata = await this.producer!.send(producerRecord);

    logger.info(
      `Message sent - topic=${topic}, partition=${metadata[0].partition}, offset=${metadata[0].offset}, correlation-id=${correlationId}`
    );

    return metadata;
  }

  /* -------------------------------------------------------------------------- */
  /*                               Batch messages                                */
  /* -------------------------------------------------------------------------- */

  async produceMessagesBatch(
    topic: string,
    messages: unknown[],
    keyExtractor?: (message: any) => unknown,
    headers?: Record<string, unknown>
  ): Promise<RecordMetadata[]> {
    if (!this.isConnected) await this.connect();
    if (!messages.length) throw new Error('Messages array cannot be empty');

    const batchId = uuidv4();

    const kafkaMessages = messages.map((message, index) => ({
      key: this.normalizeKey(
        keyExtractor ? keyExtractor(message) : `${batchId}-${index}`
      ),
      value: JSON.stringify(message),
      headers: {
        'correlation-id': this.toBuffer(batchId),
        'message-index': this.toBuffer(index),
        'timestamp': this.toBuffer(new Date().toISOString()),
        ...this.normalizeHeaders(headers),
      },
    }));

    const metadata = await this.producer!.send({
      topic,
      messages: kafkaMessages,
    });

    logger.info(
      `Batch sent - topic=${topic}, messages=${messages.length}, batch-id=${batchId}`
    );

    return metadata;
  }

  /* -------------------------------------------------------------------------- */
  /*                             Transactional send                              */
  /* -------------------------------------------------------------------------- */

  async produceMessagesTransactional(
    topic: string,
    messages: unknown[],
    keyExtractor?: (message: any) => unknown
  ): Promise<RecordMetadata[]> {
    if (!this.isConnected) await this.connect();

    const transaction = await this.producer!.transaction();

    try {
      const metadata = await transaction.send({
        topic,
        messages: messages.map((message, index) => ({
          key: this.normalizeKey(
            keyExtractor ? keyExtractor(message) : index
          ),
          value: JSON.stringify(message),
        })),
      });

      await transaction.commit();
      logger.info(`Transaction committed - topic=${topic}`);
      return metadata;
    } catch (error) {
      await transaction.abort();
      logger.error('Transaction aborted', error);
      throw error;
    }
  }

  /* -------------------------------------------------------------------------- */
  /*                         Multi-topic transactional send                      */
  /* -------------------------------------------------------------------------- */

  async produceToMultipleTopics(
    topicMessages: Array<{
      topic: string;
      messages: unknown[];
      keyExtractor?: (message: any) => unknown;
    }>
  ): Promise<void> {
    if (!this.isConnected) await this.connect();

    const transaction = await this.producer!.transaction();

    try {
      for (const { topic, messages, keyExtractor } of topicMessages) {
        await transaction.send({
          topic,
          messages: messages.map((message, index) => ({
            key: this.normalizeKey(
              keyExtractor ? keyExtractor(message) : index
            ),
            value: JSON.stringify(message),
          })),
        });
      }

      await transaction.commit();
      logger.info('Multi-topic transaction committed');
    } catch (error) {
      await transaction.abort();
      logger.error('Multi-topic transaction aborted', error);
      throw error;
    }
  }

  /* -------------------------------------------------------------------------- */
  /*                                  Lifecycle                                  */
  /* -------------------------------------------------------------------------- */

  async disconnect(): Promise<void> {
    if (!this.isConnected) return;
    await this.producer!.disconnect();
    this.isConnected = false;
    logger.info('Kafka producer disconnected');
  }

  isProducerConnected(): boolean {
    return this.isConnected;
  }
}

/* -------------------------------------------------------------------------- */
/*                                 Singleton                                  */
/* -------------------------------------------------------------------------- */

let producerInstance: KafkaProducerService | null = null;

export const getKafkaProducerService = (): KafkaProducerService => {
  if (!producerInstance) {
    producerInstance = new KafkaProducerService();
  }
  return producerInstance;
};

export default KafkaProducerService;