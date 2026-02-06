import { Kafka, logLevel, KafkaConfig } from 'kafkajs';
import { generateAuthToken } from 'aws-msk-iam-sasl-signer-js';
import config from '../config/config';
import logger from '../utils/logger';

/**
 * Create and configure Kafka client
 * Supports:
 *  - AWS MSK with IAM authentication
 *  - Local Kafka (PLAINTEXT)
 */
export const getKafkaClient = (): Kafka => {
  if (!config.kafka.brokers?.length) {
    throw new Error('Kafka brokers are not configured');
  }

  const kafkaConfig: KafkaConfig = {
    clientId: config.kafka.clientId,
    brokers: config.kafka.brokers,
    connectionTimeout: config.kafka.connectionTimeout,
    requestTimeout: config.kafka.requestTimeout,
    retry: config.kafka.retry,
    logLevel: logLevel.ERROR,
    logCreator: () => ({ level, log }) => {
      const { message, ...extra } = log;

      switch (level) {
        case logLevel.ERROR:
          logger.error(`[KafkaJS] ${message}`, extra);
          break;
        case logLevel.WARN:
          logger.warn(`[KafkaJS] ${message}`, extra);
          break;
        case logLevel.INFO:
          logger.info(`[KafkaJS] ${message}`, extra);
          break;
        case logLevel.DEBUG:
          logger.debug(`[KafkaJS] ${message}`, extra);
          break;
        default:
          logger.info(`[KafkaJS] ${message}`, extra);
      }
    },
  };

  /**
   * AWS MSK – IAM authentication
   */
  if (config.kafka.env === 'aws' && config.kafka.authMode === 'iam') {
    if (!config.aws.region) {
      throw new Error('AWS region is required for MSK IAM authentication');
    }

    kafkaConfig.ssl = true;
    kafkaConfig.sasl = {
      mechanism: 'oauthbearer',
      oauthBearerProvider: async () => {
        const { token, expiryTime } = await generateAuthToken({
          region: config.aws.region,
        });

        return {
          value: token,
          expiresAt: expiryTime
        };
      },
    };

    logger.info('Kafka client initialized with AWS MSK IAM authentication');
  }

  /**
   * Local / non-auth Kafka
   */
  else if (config.kafka.env === 'local') {
    kafkaConfig.ssl = false;
    logger.warn('Kafka client initialized in LOCAL mode (no auth, no SSL)');
  }

  /**
   * Unsupported configuration
   */
  else {
    throw new Error(
      `Unsupported Kafka configuration: env=${config.kafka.env}, authMode=${config.kafka.authMode}`
    );
  }

  return new Kafka(kafkaConfig);
};

export default getKafkaClient;
