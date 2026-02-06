import { Kafka, logLevel } from 'kafkajs';
import { generateAuthToken } from 'aws-msk-iam-sasl-signer-js';
import config from '../config/config';
import logger from '../utils/logger';

/**
 * Create and configure Kafka client with AWS MSK IAM authentication
 */
export const getKafkaClient = (): Kafka => {
  const kafkaConfig: any = {
    clientId: config.kafka.clientId,
    // brokers: config.kafka.brokers,

    // public
    // brokers: [
    //   'boot-public-dya.kcclustermskjakar.7e89c0.c2.kafka.ap-southeast-3.amazonaws.com:9198', 
    //   'boot-public-p1h.kcclustermskjakar.7e89c0.c2.kafka.ap-southeast-3.amazonaws.com:9198', 
    //   'boot-public-qs2.kcclustermskjakar.7e89c0.c2.kafka.ap-southeast-3.amazonaws.com:9198'
    // ],

    // private
    brokers: [
      'boot-3v9.kcclustermskjakar.7e89c0.c2.kafka.ap-southeast-3.amazonaws.com:9098', 
      'boot-tv4.kcclustermskjakar.7e89c0.c2.kafka.ap-southeast-3.amazonaws.com:9098', 
      'boot-i7o.kcclustermskjakar.7e89c0.c2.kafka.ap-southeast-3.amazonaws.com:9098'
    ],
    connectionTimeout: config.kafka.connectionTimeout,
    requestTimeout: config.kafka.requestTimeout,
    retry: config.kafka.retry,
    logLevel: logLevel.ERROR,
    logCreator: () => {
      return ({ level, log }: any) => {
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
      };
    },
  };

  // Configure AWS MSK IAM authentication
  if (config.kafka.saslMechanism === 'aws') {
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
    
    logger.info('Kafka client configured with AWS MSK IAM authentication');
  } else if (config.kafka.ssl) {
    // SSL without authentication
    kafkaConfig.ssl = true;
    logger.info('Kafka client configured with SSL');
  }

  return new Kafka(kafkaConfig);
};

export default getKafkaClient;
