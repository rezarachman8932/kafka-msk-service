import express, { Application } from 'express';
import cors from 'cors';
import helmet from 'helmet';
import compression from 'compression';
import { createServer, Server as HTTPServer } from 'http';
import rateLimit from 'express-rate-limit';
import logger from './utils/logger';
import config from './config/config';
import kafkaRoutes from './routes/kafka.routes';
import { errorHandler, notFoundHandler } from './middleware/error.middleware';
import { getWebSocketServer } from './services/websocket.server';
import { getKafkaProducerService } from './services/kafka-producer.service';
import { getTopicManagementService } from './services/topic-management.service';
import { getBatchProcessingOrchestrator } from './services/batch-processing.orchestrator';

class App {
  public app: Application;
  public server: HTTPServer;
  private websocketServer = getWebSocketServer();
  private producerService = getKafkaProducerService();
  private topicManagement = getTopicManagementService();
  private batchOrchestrator = getBatchProcessingOrchestrator();

  constructor() {
    this.app = express();
    this.server = createServer(this.app);
    
    this.initializeMiddleware();
    this.initializeRoutes();
    this.initializeErrorHandling();
    this.initializeWebSocket();
  }

  /**
   * Initialize middleware
   */
  private initializeMiddleware(): void {
    // Security
    this.app.use(helmet());
    
    // CORS
    this.app.use(cors({
      origin: config.server.nodeEnv === 'production' 
        ? process.env.ALLOWED_ORIGINS?.split(',') 
        : '*',
      credentials: true,
    }));

    // Body parser
    this.app.use(express.json({ limit: '10mb' }));
    this.app.use(express.urlencoded({ extended: true, limit: '10mb' }));

    // Compression
    this.app.use(compression());

    // Rate limiting
    const limiter = rateLimit({
      windowMs: config.rateLimit.windowMs,
      max: config.rateLimit.maxRequests,
      message: 'Too many requests from this IP, please try again later',
      standardHeaders: true,
      legacyHeaders: false,
    });
    this.app.use('/api/', limiter);

    // Request logging
    this.app.use((req, _res, next) => {
      logger.http(`${req.method} ${req.url}`);
      next();
    });

    logger.info('Middleware initialized');
  }

  /**
   * Initialize routes
   */
  private initializeRoutes(): void {
    // Health check
    this.app.get('/health', (_req, res) => {
      res.status(200).json({
        status: 'healthy',
        timestamp: new Date().toISOString(),
        uptime: process.uptime(),
      });
    });

    // API routes
    this.app.use('/api/kafka', kafkaRoutes);

    logger.info('Routes initialized');
  }

  /**
   * Initialize error handling
   */
  private initializeErrorHandling(): void {
    this.app.use(notFoundHandler);
    this.app.use(errorHandler);
    
    logger.info('Error handling initialized');
  }

  /**
   * Initialize WebSocket server
   */
  private initializeWebSocket(): void {
    this.websocketServer.initialize(this.server);
    logger.info('WebSocket server initialized');
  }

  /**
   * Initialize Kafka services
   */
  private async initializeKafka(): Promise<void> {
    try {
      logger.info('Initializing Kafka services...');

      // Connect producer
      await this.producerService.connect();
      logger.info('Kafka producer initialized');

      // Connect topic management
      await this.topicManagement.connect();
      logger.info('Topic management initialized');

      logger.info('All Kafka services initialized successfully');
    } catch (error) {
      logger.error('Failed to initialize Kafka services:', error);
      throw error;
    }
  }

  /**
   * Start server
   */
  async start(): Promise<void> {
    try {
      // Initialize Kafka services
      await this.initializeKafka();

      // Start HTTP server
      this.server.listen(config.server.port, config.server.host, () => {
        logger.info(
          `Server running on ${config.server.host}:${config.server.port} in ${config.server.nodeEnv} mode`
        );
        logger.info(`WebSocket available at ws://${config.server.host}:${config.server.port}${config.websocket.path}`);
      });

      // Graceful shutdown
      this.setupGracefulShutdown();
    } catch (error) {
      logger.error('Failed to start server:', error);
      process.exit(1);
    }
  }

  /**
   * Setup graceful shutdown
   */
  private setupGracefulShutdown(): void {
    const shutdown = async (signal: string) => {
      logger.info(`${signal} received, starting graceful shutdown...`);

      // Stop accepting new connections
      this.server.close(async () => {
        logger.info('HTTP server closed');

        try {
          // Cleanup batch orchestrator
          await this.batchOrchestrator.cleanup();
          logger.info('Batch orchestrator cleaned up');

          // Disconnect producer
          await this.producerService.disconnect();
          logger.info('Producer disconnected');

          // Disconnect topic management
          await this.topicManagement.disconnect();
          logger.info('Topic management disconnected');

          // Shutdown WebSocket server
          await this.websocketServer.shutdown();
          logger.info('WebSocket server shut down');

          logger.info('Graceful shutdown completed');
          process.exit(0);
        } catch (error) {
          logger.error('Error during shutdown:', error);
          process.exit(1);
        }
      });

      // Force shutdown after timeout
      setTimeout(() => {
        logger.error('Forced shutdown due to timeout');
        process.exit(1);
      }, 30000);
    };

    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT', () => shutdown('SIGINT'));

    process.on('unhandledRejection', (reason, promise) => {
      logger.error('Unhandled Rejection at:', promise, 'reason:', reason);
    });

    process.on('uncaughtException', (error) => {
      logger.error('Uncaught Exception:', error);
      shutdown('UNCAUGHT_EXCEPTION');
    });
  }
}

export default App;
