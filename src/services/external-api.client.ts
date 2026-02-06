import axios, { AxiosInstance, AxiosRequestConfig } from 'axios';
import logger from '../utils/logger';
import config from '../config/config';
import {
  ValidationBatchRequest,
  ValidationBatchResponse,
  StatusUpdateRequest,
  StatusUpdateResponse,
} from '../types';

/**
 * External API Client
 * Handles communication with external validation and status update APIs
 */
class ExternalApiClient {
  private client: AxiosInstance;
  private retryConfig: {
    maxRetries: number;
    retryDelay: number;
    backoffMultiplier: number;
  };

  constructor() {
    this.client = axios.create({
      baseURL: config.externalApi.baseUrl,
      timeout: config.externalApi.timeout,
      headers: {
        'Content-Type': 'application/json',
        'User-Agent': 'kafka-msk-service/1.0.0',
      },
    });

    this.retryConfig = {
      maxRetries: config.externalApi.maxRetries,
      retryDelay: 1000,
      backoffMultiplier: 2,
    };

    this.setupInterceptors();
  }

  /**
   * Setup axios interceptors for logging and error handling
   */
  private setupInterceptors(): void {
    // Request interceptor
    this.client.interceptors.request.use(
      (config) => {
        logger.debug(`API Request: ${config.method?.toUpperCase()} ${config.url}`);
        return config;
      },
      (error) => {
        logger.error('API Request error:', error);
        return Promise.reject(error);
      }
    );

    // Response interceptor
    this.client.interceptors.response.use(
      (response) => {
        logger.debug(
          `API Response: ${response.status} ${response.config.url}`
        );
        return response;
      },
      (error) => {
        if (error.response) {
          logger.error(
            `API Error: ${error.response.status} ${error.config?.url}`,
            error.response.data
          );
        } else if (error.request) {
          logger.error('API Error: No response received', error.message);
        } else {
          logger.error('API Error:', error.message);
        }
        return Promise.reject(error);
      }
    );
  }

  /**
   * Execute request with retry logic
   */
  private async executeWithRetry<T>(
    requestFn: () => Promise<T>,
    context: string
  ): Promise<T> {
    let lastError: Error | null = null;
    let delay = this.retryConfig.retryDelay;

    for (let attempt = 0; attempt <= this.retryConfig.maxRetries; attempt++) {
      try {
        if (attempt > 0) {
          logger.info(
            `Retry attempt ${attempt}/${this.retryConfig.maxRetries} for ${context}`
          );
          await this.sleep(delay);
          delay *= this.retryConfig.backoffMultiplier;
        }

        return await requestFn();
      } catch (error: any) {
        lastError = error;

        // Don't retry on 4xx errors (except 429 Too Many Requests)
        if (error.response?.status >= 400 && error.response?.status < 500) {
          if (error.response.status !== 429) {
            throw error;
          }
        }

        if (attempt === this.retryConfig.maxRetries) {
          logger.error(
            `Max retries (${this.retryConfig.maxRetries}) reached for ${context}`
          );
          throw error;
        }

        logger.warn(
          `Request failed for ${context}, will retry. Error: ${error.message}`
        );
      }
    }

    throw lastError || new Error(`Failed to execute ${context}`);
  }

  /**
   * Validate a batch of recipients
   */
  async validateBatch(
    request: ValidationBatchRequest
  ): Promise<ValidationBatchResponse> {
    return this.executeWithRetry(async () => {
      logger.info(
        `Validating batch ${request.batchNumber} for requestId: ${request.requestId}`
      );

      const response = await this.client.post<ValidationBatchResponse>(
        config.externalApi.validationEndpoint,
        request
      );

      logger.info(
        `Batch validation completed - requestId: ${request.requestId}, ` +
        `batchNumber: ${request.batchNumber}, ` +
        `valid: ${response.data.validCount}, ` +
        `invalid: ${response.data.invalidCount}`
      );

      return response.data;
    }, `validateBatch-${request.requestId}-${request.batchNumber}`);
  }

  /**
   * Update final processing status
   */
  async updateStatus(
    request: StatusUpdateRequest
  ): Promise<StatusUpdateResponse> {
    return this.executeWithRetry(async () => {
      logger.info(
        `Updating status for requestId: ${request.requestId}, status: ${request.status}`
      );

      const response = await this.client.post<StatusUpdateResponse>(
        config.externalApi.statusUpdateEndpoint,
        request
      );

      logger.info(
        `Status updated successfully - requestId: ${request.requestId}, ` +
        `status: ${request.status}`
      );

      return response.data;
    }, `updateStatus-${request.requestId}`);
  }

  /**
   * Custom API call with retry
   */
  async customRequest<T>(
    method: 'GET' | 'POST' | 'PUT' | 'DELETE' | 'PATCH',
    endpoint: string,
    data?: any,
    options?: AxiosRequestConfig
  ): Promise<T> {
    return this.executeWithRetry(async () => {
      const response = await this.client.request<T>({
        method,
        url: endpoint,
        data,
        ...options,
      });

      return response.data;
    }, `customRequest-${method}-${endpoint}`);
  }

  /**
   * Health check for external API
   */
  async healthCheck(): Promise<boolean> {
    try {
      const response = await this.client.get('/health', { timeout: 5000 });
      return response.status === 200;
    } catch (error) {
      logger.error('External API health check failed:', error);
      return false;
    }
  }

  /**
   * Sleep utility
   */
  private sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  /**
   * Update base URL dynamically
   */
  setBaseURL(baseURL: string): void {
    this.client.defaults.baseURL = baseURL;
    logger.info(`External API base URL updated to: ${baseURL}`);
  }

  /**
   * Set custom headers
   */
  setHeaders(headers: Record<string, string>): void {
    Object.assign(this.client.defaults.headers.common, headers);
    logger.debug('Custom headers set for external API client');
  }

  /**
   * Set authentication token
   */
  setAuthToken(token: string): void {
    this.client.defaults.headers.common['Authorization'] = `Bearer ${token}`;
    logger.debug('Authentication token set');
  }
}

// Singleton instance
let externalApiClientInstance: ExternalApiClient | null = null;

export const getExternalApiClient = (): ExternalApiClient => {
  if (!externalApiClientInstance) {
    externalApiClientInstance = new ExternalApiClient();
  }
  return externalApiClientInstance;
};

export default ExternalApiClient;
