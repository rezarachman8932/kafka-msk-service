import { Router } from 'express';
import { body, param } from 'express-validator';
import kafkaController from '../controllers/kafka.controller';
import { validateRequest } from '../middleware/validator.middleware';

const router = Router();

/**
 * @route   POST /api/kafka/produce
 * @desc    Produce messages to a Kafka topic
 * @access  Public (should be protected in production)
 */
router.post(
  '/produce',
  [
    body('topic').notEmpty().withMessage('Topic is required'),
    body('messages').isArray({ min: 1 }).withMessage('Messages must be a non-empty array'),
    validateRequest,
  ],
  kafkaController.produce.bind(kafkaController)
);

/**
 * @route   POST /api/kafka/consume
 * @desc    Start consuming messages from a Kafka topic
 * @access  Public (should be protected in production)
 */
router.post(
  '/consume',
  [
    body('topic').notEmpty().withMessage('Topic is required'),
    body('requestId').notEmpty().withMessage('RequestId is required'),
    body('batchSize').optional().isInt({ min: 1, max: 1000 }).withMessage('Batch size must be between 1 and 1000'),
    validateRequest,
  ],
  kafkaController.consume.bind(kafkaController)
);

/**
 * @route   GET /api/kafka/status/:requestId
 * @desc    Get consumer status for a requestId
 * @access  Public
 */
router.get(
  '/status/:requestId',
  [
    param('requestId').notEmpty().withMessage('RequestId is required'),
    validateRequest,
  ],
  kafkaController.getStatus.bind(kafkaController)
);

/**
 * @route   POST /api/kafka/stop/:requestId
 * @desc    Stop consumer for a requestId
 * @access  Public
 */
router.post(
  '/stop/:requestId',
  [
    param('requestId').notEmpty().withMessage('RequestId is required'),
    validateRequest,
  ],
  kafkaController.stopConsumer.bind(kafkaController)
);

/**
 * @route   POST /api/kafka/pause/:requestId
 * @desc    Pause consumer for a requestId
 * @access  Public
 */
router.post(
  '/pause/:requestId',
  [
    param('requestId').notEmpty().withMessage('RequestId is required'),
    validateRequest,
  ],
  kafkaController.pauseConsumer.bind(kafkaController)
);

/**
 * @route   POST /api/kafka/resume/:requestId
 * @desc    Resume consumer for a requestId
 * @access  Public
 */
router.post(
  '/resume/:requestId',
  [
    param('requestId').notEmpty().withMessage('RequestId is required'),
    validateRequest,
  ],
  kafkaController.resumeConsumer.bind(kafkaController)
);

/**
 * @route   GET /api/kafka/consumers
 * @desc    List all active consumers
 * @access  Public
 */
router.get('/consumers', kafkaController.listConsumers.bind(kafkaController));

/**
 * @route   GET /api/kafka/topics
 * @desc    List all topics
 * @access  Public
 */
router.get('/topics', kafkaController.listTopics.bind(kafkaController));

/**
 * @route   GET /api/kafka/topics/:topic
 * @desc    Get topic metadata
 * @access  Public
 */
router.get(
  '/topics/:topic',
  [
    param('topic').notEmpty().withMessage('Topic is required'),
    validateRequest,
  ],
  kafkaController.getTopicMetadata.bind(kafkaController)
);

/**
 * @route   POST /api/kafka/topics
 * @desc    Create a new topic
 * @access  Public
 */
router.post(
  '/topics',
  [
    body('topic').notEmpty().withMessage('Topic is required'),
    body('numPartitions').optional().isInt({ min: 1 }).withMessage('Number of partitions must be at least 1'),
    body('replicationFactor').optional().isInt({ min: 1 }).withMessage('Replication factor must be at least 1'),
    validateRequest,
  ],
  kafkaController.createTopic.bind(kafkaController)
);

/**
 * @route   GET /api/kafka/health
 * @desc    Health check
 * @access  Public
 */
router.get('/health', kafkaController.health.bind(kafkaController));

export default router;
