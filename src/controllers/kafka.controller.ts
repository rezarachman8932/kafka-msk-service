import { Request, Response, NextFunction } from 'express';
import { v4 as uuidv4 } from 'uuid';
import logger from '../utils/logger';
import { getKafkaProducerService } from '../services/kafka-producer.service';
import { getBatchProcessingOrchestrator } from '../services/batch-processing.orchestrator';
import { getTopicManagementService } from '../services/topic-management.service';
import {
  ProduceRequest,
  ProduceResponse,
  ConsumeRequest,
  ConsumeResponse,
} from '../types';

/**
 * Kafka Controller
 * Handles REST API requests for producing and consuming messages
 */
class KafkaController {
  private producerService = getKafkaProducerService();
  private batchOrchestrator = getBatchProcessingOrchestrator();
  private topicManagement = getTopicManagementService();

  /**
   * Produce messages to Kafka topic
   */
  async produce(req: Request, res: Response, next: NextFunction): Promise<void> {
    try {
      const produceRequest: ProduceRequest = req.body;

      // Validate request
      if (!produceRequest.topic) {
        res.status(400).json({
          success: false,
          error: 'Topic is required',
        });
        return;
      }

      if (!produceRequest.messages || produceRequest.messages.length === 0) {
        res.status(400).json({
          success: false,
          error: 'Messages array cannot be empty',
        });
        return;
      }

      const requestId = produceRequest.requestId || uuidv4();

      logger.info(
        `Producing ${produceRequest.messages.length} messages to topic: ${produceRequest.topic}, requestId: ${requestId}`
      );

      // Ensure producer is connected
      if (!this.producerService.isProducerConnected()) {
        await this.producerService.connect();
      }

      // Produce messages in batch
      const keyExtractor = produceRequest.key
        ? () => produceRequest.key!
        : (msg: any) => String(msg.serial ?? msg.id ?? uuidv4());

      await this.producerService.produceMessagesBatch(
        produceRequest.topic,
        produceRequest.messages,
        keyExtractor,
        {
          'request-id': requestId,
          ...produceRequest.metadata,
        }
      );

      const response: ProduceResponse = {
        success: true,
        requestId,
        topic: produceRequest.topic,
        messageCount: produceRequest.messages.length,
        timestamp: new Date().toISOString(),
      };

      logger.info(
        `Successfully produced ${produceRequest.messages.length} messages - requestId: ${requestId}`
      );

      res.status(200).json(response);
    } catch (error: any) {
      logger.error('Error in produce endpoint:', error);
      next(error);
    }
  }

  /**
   * Start consuming messages from Kafka topic
   */
  async consume(req: Request, res: Response, next: NextFunction): Promise<void> {
    try {
      const consumeRequest: ConsumeRequest = req.body;

      // Validate request
      if (!consumeRequest.topic) {
        res.status(400).json({
          success: false,
          error: 'Topic is required',
        });
        return;
      }

      if (!consumeRequest.requestId) {
        res.status(400).json({
          success: false,
          error: 'RequestId is required',
        });
        return;
      }

      logger.info(
        `Starting consumption for topic: ${consumeRequest.topic}, requestId: ${consumeRequest.requestId}`
      );

      // Start batch processing
      const consumerId = await this.batchOrchestrator.startBatchProcessing({
        requestId: consumeRequest.requestId,
        topic: consumeRequest.topic,
        messages: [], // Messages will be consumed from Kafka
        batchSize: consumeRequest.batchSize || 50,
        metadata: consumeRequest.metadata || {},
        validationEndpoint: consumeRequest.validationEndpoint || '',
        statusUpdateEndpoint: consumeRequest.statusUpdateEndpoint || '',
      });

      const response: ConsumeResponse = {
        success: true,
        requestId: consumeRequest.requestId,
        consumerId,
        status: 'started',
        timestamp: new Date().toISOString(),
      };

      logger.info(
        `Consumer started successfully - requestId: ${consumeRequest.requestId}, consumerId: ${consumerId}`
      );

      res.status(200).json(response);
    } catch (error: any) {
      logger.error('Error in consume endpoint:', error);
      next(error);
    }
  }

  /**
   * Get consumer status
   */
  async getStatus(req: Request, res: Response, next: NextFunction): Promise<void> {
    try {
      const { requestId } = req.params;

      if (!requestId) {
        res.status(400).json({
          success: false,
          error: 'RequestId is required',
        });
        return;
      }

      const status = this.batchOrchestrator.getJobStatus(requestId);

      if (!status) {
        res.status(404).json({
          success: false,
          error: `No consumer found for requestId: ${requestId}`,
        });
        return;
      }

      res.status(200).json({
        success: true,
        status,
      });
    } catch (error: any) {
      logger.error('Error in getStatus endpoint:', error);
      next(error);
    }
  }

  /**
   * Stop consumer
   */
  async stopConsumer(req: Request, res: Response, next: NextFunction): Promise<void> {
    try {
      const { requestId } = req.params;

      if (!requestId) {
        res.status(400).json({
          success: false,
          error: 'RequestId is required',
        });
        return;
      }

      await this.batchOrchestrator.stopProcessing(requestId);

      res.status(200).json({
        success: true,
        message: `Consumer stopped for requestId: ${requestId}`,
      });
    } catch (error: any) {
      logger.error('Error in stopConsumer endpoint:', error);
      next(error);
    }
  }

  /**
   * Pause consumer
   */
  async pauseConsumer(req: Request, res: Response, next: NextFunction): Promise<void> {
    try {
      const { requestId } = req.params;

      if (!requestId) {
        res.status(400).json({
          success: false,
          error: 'RequestId is required',
        });
        return;
      }

      await this.batchOrchestrator.pauseProcessing(requestId);

      res.status(200).json({
        success: true,
        message: `Consumer paused for requestId: ${requestId}`,
      });
    } catch (error: any) {
      logger.error('Error in pauseConsumer endpoint:', error);
      next(error);
    }
  }

  /**
   * Resume consumer
   */
  async resumeConsumer(req: Request, res: Response, next: NextFunction): Promise<void> {
    try {
      const { requestId } = req.params;

      if (!requestId) {
        res.status(400).json({
          success: false,
          error: 'RequestId is required',
        });
        return;
      }

      await this.batchOrchestrator.resumeProcessing(requestId);

      res.status(200).json({
        success: true,
        message: `Consumer resumed for requestId: ${requestId}`,
      });
    } catch (error: any) {
      logger.error('Error in resumeConsumer endpoint:', error);
      next(error);
    }
  }

  /**
   * List all active consumers
   */
  async listConsumers(_req: Request, res: Response, next: NextFunction): Promise<void> {
    try {
      const activeJobs = this.batchOrchestrator.getActiveJobs();
      const jobs = Array.from(activeJobs.values());

      res.status(200).json({
        success: true,
        count: jobs.length,
        jobs,
      });
    } catch (error: any) {
      logger.error('Error in listConsumers endpoint:', error);
      next(error);
    }
  }

  /**
   * List all topics
   */
  async listTopics(_req: Request, res: Response, next: NextFunction): Promise<void> {
    try {
      const topics = await this.topicManagement.listTopics();

      res.status(200).json({
        success: true,
        count: topics.length,
        topics,
      });
    } catch (error: any) {
      logger.error('Error in listTopics endpoint:', error);
      next(error);
    }
  }

  /**
   * Get topic metadata
   */
  async getTopicMetadata(req: Request, res: Response, next: NextFunction): Promise<void> {
    try {
      const { topic } = req.params;

      if (!topic) {
        res.status(400).json({
          success: false,
          error: 'Topic is required',
        });
        return;
      }

      const metadata = await this.topicManagement.getTopicMetadata([topic]);

      res.status(200).json({
        success: true,
        metadata,
      });
    } catch (error: any) {
      logger.error('Error in getTopicMetadata endpoint:', error);
      next(error);
    }
  }

  /**
   * Create topic
   */
  async createTopic(req: Request, res: Response, next: NextFunction): Promise<void> {
    try {
      const { topic, numPartitions, replicationFactor } = req.body;

      if (!topic) {
        res.status(400).json({
          success: false,
          error: 'Topic is required',
        });
        return;
      }

      await this.topicManagement.createTopic(topic, {
        topic,
        numPartitions,
        replicationFactor,
      });

      res.status(201).json({
        success: true,
        message: `Topic created: ${topic}`,
      });
    } catch (error: any) {
      logger.error('Error in createTopic endpoint:', error);
      next(error);
    }
  }

  /**
   * Health check
   */
  async health(_req: Request, res: Response): Promise<void> {
    const isProducerConnected = this.producerService.isProducerConnected();
    const activeJobs = this.batchOrchestrator.getActiveJobs().size;

    res.status(200).json({
      status: 'healthy',
      timestamp: new Date().toISOString(),
      producer: {
        connected: isProducerConnected,
      },
      consumers: {
        active: activeJobs,
      },
    });
  }
}

export default new KafkaController();
