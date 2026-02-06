import { Admin, ITopicConfig } from 'kafkajs';
import logger from '../utils/logger';
import config from '../config/config';
import { getKafkaClient } from './kafka-client';
import { TopicConfig } from '../types';

/**
 * Topic Management Service
 * Handles topic creation, deletion, and configuration
 */
class TopicManagementService {
  private admin: Admin;
  private topicCache: Set<string> = new Set();
  private isConnected: boolean = false;

  constructor() {
    const kafka = getKafkaClient();
    this.admin = kafka.admin();
  }

  /**
   * Connect admin client
   */
  async connect(): Promise<void> {
    if (this.isConnected) {
      return;
    }

    try {
      await this.admin.connect();
      this.isConnected = true;
      logger.info('Kafka admin client connected');
    } catch (error) {
      logger.error('Failed to connect admin client:', error);
      throw error;
    }
  }

  /**
   * Ensure topic exists, create if it doesn't
   */
  async ensureTopicExists(
    topic: string,
    topicConfig?: Partial<TopicConfig>
  ): Promise<void> {
    if (this.topicCache.has(topic)) {
      return;
    }

    if (!this.isConnected) {
      await this.connect();
    }

    try {
      const existingTopics = await this.listTopics();
      
      if (existingTopics.includes(topic)) {
        logger.debug(`Topic already exists: ${topic}`);
        this.topicCache.add(topic);
        return;
      }

      if (!config.topic.autoCreate) {
        throw new Error(
          `Topic ${topic} does not exist and auto-create is disabled`
        );
      }

      await this.createTopic(topic, topicConfig);
      this.topicCache.add(topic);
    } catch (error) {
      logger.error(`Error ensuring topic exists: ${topic}`, error);
      throw error;
    }
  }

  /**
   * Create a new topic
   */
  async createTopic(
    topic: string,
    topicConfig?: Partial<TopicConfig>
  ): Promise<void> {
    if (!this.isConnected) {
      await this.connect();
    }

    try {
      const kafkaTopicConfig: ITopicConfig = {
        topic,
        numPartitions: topicConfig?.numPartitions || config.topic.numPartitions,
        replicationFactor: topicConfig?.replicationFactor || config.topic.replicationFactor,
        configEntries: topicConfig?.configEntries || [
          { name: 'retention.ms', value: '604800000' }, // 7 days
          { name: 'cleanup.policy', value: 'delete' },
          { name: 'compression.type', value: 'snappy' },
        ],
      };

      await this.admin.createTopics({
        topics: [kafkaTopicConfig],
        waitForLeaders: true,
        timeout: 30000,
      });

      logger.info(
        `Topic created: ${topic}, partitions: ${kafkaTopicConfig.numPartitions}, ` +
        `replication: ${kafkaTopicConfig.replicationFactor}`
      );

      this.topicCache.add(topic);
    } catch (error: any) {
      if (error.type === 'TOPIC_ALREADY_EXISTS') {
        logger.warn(`Topic already exists: ${topic}`);
        this.topicCache.add(topic);
      } else {
        logger.error(`Failed to create topic: ${topic}`, error);
        throw error;
      }
    }
  }

  /**
   * Create multiple topics
   */
  async createTopics(topicConfigs: TopicConfig[]): Promise<void> {
    if (!this.isConnected) {
      await this.connect();
    }

    try {
      const kafkaTopics: ITopicConfig[] = topicConfigs.map(tc => ({
        topic: tc.topic,
        numPartitions: tc.numPartitions || config.topic.numPartitions,
        replicationFactor: tc.replicationFactor || config.topic.replicationFactor,
        configEntries: tc.configEntries || [],
      }));

      await this.admin.createTopics({
        topics: kafkaTopics,
        waitForLeaders: true,
        timeout: 30000,
      });

      kafkaTopics.forEach(t => this.topicCache.add(t.topic));
      logger.info(`Created ${kafkaTopics.length} topics`);
    } catch (error) {
      logger.error('Failed to create topics:', error);
      throw error;
    }
  }

  /**
   * Delete a topic
   */
  async deleteTopic(topic: string): Promise<void> {
    if (!this.isConnected) {
      await this.connect();
    }

    try {
      await this.admin.deleteTopics({
        topics: [topic],
        timeout: 30000,
      });

      this.topicCache.delete(topic);
      logger.info(`Topic deleted: ${topic}`);
    } catch (error) {
      logger.error(`Failed to delete topic: ${topic}`, error);
      throw error;
    }
  }

  /**
   * List all topics
   */
  async listTopics(): Promise<string[]> {
    if (!this.isConnected) {
      await this.connect();
    }

    try {
      const topics = await this.admin.listTopics();
      return topics;
    } catch (error) {
      logger.error('Failed to list topics:', error);
      throw error;
    }
  }

  /**
   * Get topic metadata
   */
  async getTopicMetadata(topics: string[]): Promise<any> {
    if (!this.isConnected) {
      await this.connect();
    }

    try {
      const metadata = await this.admin.fetchTopicMetadata({ topics });
      return metadata;
    } catch (error) {
      logger.error('Failed to fetch topic metadata:', error);
      throw error;
    }
  }

  /**
   * Get topic offsets
   */
  async getTopicOffsets(topic: string): Promise<any> {
    if (!this.isConnected) {
      await this.connect();
    }

    try {
      const offsets = await this.admin.fetchTopicOffsets(topic);
      return offsets;
    } catch (error) {
      logger.error(`Failed to fetch offsets for topic: ${topic}`, error);
      throw error;
    }
  }

  /**
   * Clear topic cache
   */
  clearCache(): void {
    this.topicCache.clear();
    logger.debug('Topic cache cleared');
  }

  /**
   * Disconnect admin client
   */
  async disconnect(): Promise<void> {
    if (!this.isConnected) {
      return;
    }

    try {
      await this.admin.disconnect();
      this.isConnected = false;
      logger.info('Kafka admin client disconnected');
    } catch (error) {
      logger.error('Error disconnecting admin client:', error);
      throw error;
    }
  }
}

// Singleton instance
let topicManagementInstance: TopicManagementService | null = null;

export const getTopicManagementService = (): TopicManagementService => {
  if (!topicManagementInstance) {
    topicManagementInstance = new TopicManagementService();
  }
  return topicManagementInstance;
};

export default TopicManagementService;
