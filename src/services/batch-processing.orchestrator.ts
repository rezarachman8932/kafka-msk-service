// import { v4 as uuidv4 } from 'uuid';
import logger from '../utils/logger';
import config from '../config/config';
import KafkaConsumerService from './kafka-consumer.service';
import { getExternalApiClient } from './external-api.client';
import { getWebSocketServer } from './websocket.server';
import { getTopicManagementService } from './topic-management.service';
import {
  BatchProcessingJob,
  KafkaMessage,
  ValidationBatchRequest,
  StatusUpdateRequest,
  ConsumerState,
} from '../types';

/**
 * Batch Processing Orchestrator
 * Coordinates batch processing workflow: consume -> batch -> validate -> websocket -> status update
 */
class BatchProcessingOrchestrator {
  private activeJobs: Map<string, ConsumerState> = new Map();
  private consumers: Map<string, KafkaConsumerService> = new Map();
  private externalApiClient = getExternalApiClient();
  private websocketServer = getWebSocketServer();
  private topicManagement = getTopicManagementService();

  /**
   * Start batch processing for a topic
   */
  async startBatchProcessing(job: BatchProcessingJob): Promise<string> {
    const { requestId, topic, batchSize, metadata } = job;

    logger.info(
      `Starting batch processing - requestId: ${requestId}, topic: ${topic}, batchSize: ${batchSize}`
    );

    // Ensure topic exists
    await this.topicManagement.ensureTopicExists(topic);

    // Create consumer for this job
    const consumerId = `consumer-${requestId}`;
    const consumer = new KafkaConsumerService(consumerId);
    this.consumers.set(requestId, consumer);

    // Initialize job state
    const jobState: ConsumerState = {
      requestId,
      consumerId,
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
    this.activeJobs.set(requestId, jobState);

    // Setup event listeners
    consumer.on('batch-processed', (event) => {
      this.handleBatchProcessed(requestId, event);
    });

    consumer.on('batch-error', (event) => {
      this.handleBatchError(requestId, event);
    });

    try {
      // Connect and subscribe
      await consumer.connect();
      await consumer.subscribe(topic, true);

      jobState.status = 'running';

      // Start consuming with batching
      consumer.consumeWithBatching(
        requestId,
        topic,
        batchSize,
        async (batch, batchNumber) => {
          await this.processBatch(
            requestId,
            batch,
            batchNumber,
            metadata,
            job.validationEndpoint,
            job.statusUpdateEndpoint
          );
        },
        {
          batchTimeoutMs: config.batch.timeoutMs,
          maxConcurrent: config.batch.maxConcurrent,
        }
      );

      logger.info(
        `Batch processing started - requestId: ${requestId}, consumerId: ${consumerId}`
      );

      return consumerId;
    } catch (error) {
      jobState.status = 'failed';
      jobState.endTime = new Date();
      logger.error(`Failed to start batch processing for requestId ${requestId}:`, error);
      throw error;
    }
  }

  /**
   * Process a single batch
   */
  private async processBatch(
    requestId: string,
    batch: KafkaMessage[],
    batchNumber: number,
    metadata: Record<string, any>,
    _validationEndpoint: string,
    statusUpdateEndpoint: string
  ): Promise<void> {
    const jobState = this.activeJobs.get(requestId);
    if (!jobState) {
      throw new Error(`Job state not found for requestId: ${requestId}`);
    }

    try {
      logger.info(
        `Processing batch ${batchNumber} with ${batch.length} messages - requestId: ${requestId}`
      );

      // Prepare validation request
      const validationRequest: ValidationBatchRequest = {
        requestId,
        batch: batch.map((msg) => msg.value),
        batchNumber,
        certificateUuid: metadata.certificateUuid,
        certificateId: metadata.certificateId,
        issuerId: metadata.issuerId,
        existingSerials: metadata.existingSerials || [],
        existingEmailLevelPairs: metadata.existingEmailLevelPairs || [],
        transcripts: metadata.transcripts || null,
      };

      // Call validation API
      const validationResponse = await this.externalApiClient.validateBatch(
        validationRequest
      );

      // Update job state
      jobState.validCount += validationResponse.validCount;
      jobState.invalidCount += validationResponse.invalidCount;
      jobState.processedBatches++;
      jobState.processedMessages += batch.length;

      // Send result via WebSocket
      this.websocketServer.sendBatchValidated(
        requestId,
        batchNumber,
        validationResponse.validCount,
        validationResponse.invalidCount,
        {
          valid: validationResponse.valid,
          invalid: validationResponse.invalid,
        }
      );

      logger.info(
        `Batch ${batchNumber} processed successfully - ` +
        `requestId: ${requestId}, ` +
        `valid: ${validationResponse.validCount}, ` +
        `invalid: ${validationResponse.invalidCount}`
      );

      // Check if all batches are complete
      await this.checkAndFinalize(
        requestId,
        jobState,
        statusUpdateEndpoint
      );
    } catch (error: any) {
      logger.error(`Error processing batch ${batchNumber}:`, error);

      // Increment counters even on failure
      jobState.processedBatches++;
      jobState.processedMessages += batch.length;
      
      // Send error via WebSocket
      this.websocketServer.sendBatchError(
        requestId,
        batchNumber,
        error.message || 'Unknown error'
      );

      // Check if all batches are done
      await this.checkAndFinalize(requestId, jobState, statusUpdateEndpoint);
    }
  }

  /**
   * Check if all batches are complete and finalize
   */
  private async checkAndFinalize(
    requestId: string,
    _jobState: ConsumerState,
    statusUpdateEndpoint: string
  ): Promise<void> {
    // This is a simplified check. In production, you might want to track
    // expected total batches and compare with processed batches
    const consumer = this.consumers.get(requestId);
    if (!consumer) return;

    const consumerState = consumer.getConsumerState(requestId);
    if (!consumerState) return;

    logger.debug(
      `checkAndFinalize - requestId: ${requestId}, ` +
      `processedBatches: ${consumerState.processedBatches}, ` +
      `totalBatches: ${consumerState.totalBatches}`
    );

    // If consumer has stopped and all batches are processed
    if (consumerState.processedBatches >= consumerState.totalBatches && consumerState.totalBatches > 0) {
      logger.info(
        `All batches completed - requestId: ${requestId}, ` +
        `processedBatches: ${consumerState.processedBatches}, ` +
        `totalBatches: ${consumerState.totalBatches}`
      );
      await this.finalizeProcessing(requestId, statusUpdateEndpoint);
    }
  }

  /**
   * Finalize processing and update status
   */
  private async finalizeProcessing(
    requestId: string,
    _statusUpdateEndpoint: string
  ): Promise<void> {
    const jobState = this.activeJobs.get(requestId);
    if (!jobState) return;

    // Guard against double finalization
    if (jobState.status === 'completed' || jobState.status === 'failed') {
      logger.debug(`Job already finalized with status: ${jobState.status}, skipping`);
      return;
    }

    try {
      logger.info(`Finalizing processing for requestId: ${requestId}`);

      // Prepare status update request
      const statusRequest: StatusUpdateRequest = {
        requestId,
        status: 'completed',
        summary: {
          totalValid: jobState.validCount,
          totalInvalid: jobState.invalidCount,
          totalProcessed: jobState.processedMessages,
          totalBatches: jobState.totalBatches,
          successfulBatches: jobState.processedBatches,
          failedBatches: jobState.totalBatches - jobState.processedBatches,
        },
      };

      // Call status update API
      const statusResponse = await this.externalApiClient.updateStatus(
        statusRequest
      );

      // Send completion via WebSocket
      this.websocketServer.sendProcessingComplete(requestId, {
        status: 'completed',
        summary: statusRequest.summary,
        message: statusResponse.data.message,
      });

      // Update job state
      jobState.status = 'completed';
      jobState.endTime = new Date();

      logger.info(
        `Processing completed successfully - requestId: ${requestId}, ` +
        `total: ${jobState.processedMessages}, ` +
        `valid: ${jobState.validCount}, ` +
        `invalid: ${jobState.invalidCount}`
      );

      // Cleanup
      await this.stopProcessing(requestId);
    } catch (error: any) {
      logger.error(`Error finalizing processing for requestId ${requestId}:`, error);
      
      jobState.status = 'failed';
      jobState.endTime = new Date();
      
      this.websocketServer.sendError(
        requestId,
        `Failed to finalize processing: ${error.message}`
      );
    }
  }

  /**
   * Handle batch processed event
   */
  private handleBatchProcessed(requestId: string, event: any): void {
    logger.debug(`Batch processed event - requestId: ${requestId}`, event);
  }

  /**
   * Handle batch error event
   */
  private handleBatchError(requestId: string, event: any): void {
    logger.error(`Batch error event - requestId: ${requestId}`, event);
    
    const jobState = this.activeJobs.get(requestId);
    if (jobState) {
      jobState.status = 'failed';
    }
  }

  /**
   * Stop processing for a requestId
   */
  async stopProcessing(requestId: string): Promise<void> {
    const consumer = this.consumers.get(requestId);
    if (consumer) {
      try {
        await consumer.stop();
        await consumer.disconnect();
        this.consumers.delete(requestId);
        logger.info(`Stopped consumer for requestId: ${requestId}`);
      } catch (error) {
        logger.error(`Error stopping consumer for requestId ${requestId}:`, error);
      }
    }

    // Close WebSocket connections
    this.websocketServer.closeConnectionsForRequest(requestId);

    // Remove from active jobs
    const jobState = this.activeJobs.get(requestId);
    if (jobState && jobState.status === 'running') {
      jobState.status = 'stopped';
      jobState.endTime = new Date();
    }

    logger.info(`Processing stopped for requestId: ${requestId}`);
  }

  /**
   * Get job status
   */
  getJobStatus(requestId: string): ConsumerState | undefined {
    return this.activeJobs.get(requestId);
  }

  /**
   * Get all active jobs
   */
  getActiveJobs(): Map<string, ConsumerState> {
    return this.activeJobs;
  }

  /**
   * Pause processing for a requestId
   */
  async pauseProcessing(requestId: string): Promise<void> {
    const consumer = this.consumers.get(requestId);
    if (consumer) {
      const jobState = this.activeJobs.get(requestId);
      if (jobState) {
        await consumer.pause([jobState.topic]);
        logger.info(`Paused processing for requestId: ${requestId}`);
      }
    }
  }

  /**
   * Resume processing for a requestId
   */
  async resumeProcessing(requestId: string): Promise<void> {
    const consumer = this.consumers.get(requestId);
    if (consumer) {
      const jobState = this.activeJobs.get(requestId);
      if (jobState) {
        await consumer.resume([jobState.topic]);
        logger.info(`Resumed processing for requestId: ${requestId}`);
      }
    }
  }

  /**
   * Cleanup all resources
   */
  async cleanup(): Promise<void> {
    logger.info('Cleaning up batch processing orchestrator...');

    const stopPromises = Array.from(this.consumers.keys()).map((requestId) =>
      this.stopProcessing(requestId)
    );

    await Promise.all(stopPromises);
    
    this.activeJobs.clear();
    this.consumers.clear();

    logger.info('Batch processing orchestrator cleaned up');
  }
}

// Singleton instance
let batchProcessingOrchestratorInstance: BatchProcessingOrchestrator | null = null;

export const getBatchProcessingOrchestrator = (): BatchProcessingOrchestrator => {
  if (!batchProcessingOrchestratorInstance) {
    batchProcessingOrchestratorInstance = new BatchProcessingOrchestrator();
  }
  return batchProcessingOrchestratorInstance;
};

export default BatchProcessingOrchestrator;
