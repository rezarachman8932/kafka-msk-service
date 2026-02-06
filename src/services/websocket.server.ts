import WebSocket from 'ws';
import { Server as HTTPServer } from 'http';
import { v4 as uuidv4 } from 'uuid';
import logger from '../utils/logger';
import config from '../config/config';
import { WebSocketMessage } from '../types';

/**
 * WebSocket Server
 * Manages WebSocket connections for real-time notifications
 */
class WebSocketServer {
  private wss: WebSocket.Server | null = null;
  private clients: Map<string, Set<WebSocket>> = new Map();
  private clientMetadata: Map<WebSocket, { requestId: string; clientId: string }> = new Map();

  /**
   * Initialize WebSocket server
   */
  initialize(server: HTTPServer): void {
    this.wss = new WebSocket.Server({
      server,
      path: config.websocket.path,
      perMessageDeflate: {
        zlibDeflateOptions: {
          chunkSize: 1024,
          memLevel: 7,
          level: 3,
        },
        zlibInflateOptions: {
          chunkSize: 10 * 1024,
        },
        clientNoContextTakeover: true,
        serverNoContextTakeover: true,
        serverMaxWindowBits: 10,
        concurrencyLimit: 10,
        threshold: 1024,
      },
    });

    this.setupConnectionHandler();
    logger.info(`WebSocket server initialized on path: ${config.websocket.path}`);
  }

  /**
   * Setup WebSocket connection handler
   */
  private setupConnectionHandler(): void {
    this.wss!.on('connection', (ws: WebSocket, req) => {
      const clientId = uuidv4();
      const url = new URL(req.url!, `http://${req.headers.host}`);
      const requestId = url.searchParams.get('requestId');

      if (!requestId) {
        logger.warn('WebSocket connection without requestId, closing');
        ws.close(1008, 'requestId is required');
        return;
      }

      // Store client connection
      if (!this.clients.has(requestId)) {
        this.clients.set(requestId, new Set());
      }
      this.clients.get(requestId)!.add(ws);
      this.clientMetadata.set(ws, { requestId, clientId });

      logger.info(
        `WebSocket client connected - clientId: ${clientId}, requestId: ${requestId}`
      );

      // Send welcome message
      this.sendToClient(ws, {
        type: 'ERROR',
        requestId,
        data: {
          message: 'Connected successfully',
          clientId,
        },
        timestamp: new Date().toISOString(),
      });

      // Setup event handlers
      ws.on('message', (data: WebSocket.Data) => {
        this.handleClientMessage(ws, data);
      });

      ws.on('error', (error) => {
        logger.error(`WebSocket error for client ${clientId}:`, error);
      });

      ws.on('close', (code, reason) => {
        this.handleClientDisconnect(ws, code, reason.toString());
      });

      ws.on('pong', () => {
        logger.debug(`Pong received from client ${clientId}`);
      });
    });

    // Heartbeat to detect dead connections
    this.startHeartbeat();

    this.wss!.on('error', (error) => {
      logger.error('WebSocket server error:', error);
    });
  }

  /**
   * Handle incoming client messages
   */
  private handleClientMessage(ws: WebSocket, data: WebSocket.Data): void {
    const metadata = this.clientMetadata.get(ws);
    if (!metadata) return;

    try {
      const message = JSON.parse(data.toString());
      logger.debug(
        `Received message from client ${metadata.clientId}:`,
        message
      );

      // Handle ping/pong
      if (message.type === 'ping') {
        this.sendToClient(ws, {
          type: 'ERROR',
          requestId: metadata.requestId,
          data: { message: 'pong' },
          timestamp: new Date().toISOString(),
        });
      }
    } catch (error) {
      logger.error('Error parsing client message:', error);
    }
  }

  /**
   * Handle client disconnect
   */
  private handleClientDisconnect(
    ws: WebSocket,
    code: number,
    reason: string
  ): void {
    const metadata = this.clientMetadata.get(ws);
    if (!metadata) return;

    const { requestId, clientId } = metadata;

    // Remove from clients map
    const clientSet = this.clients.get(requestId);
    if (clientSet) {
      clientSet.delete(ws);
      if (clientSet.size === 0) {
        this.clients.delete(requestId);
      }
    }

    this.clientMetadata.delete(ws);

    logger.info(
      `WebSocket client disconnected - clientId: ${clientId}, ` +
      `requestId: ${requestId}, code: ${code}, reason: ${reason}`
    );
  }

  /**
   * Broadcast message to all clients for a requestId
   */
  broadcast(requestId: string, message: WebSocketMessage): void {
    const clients = this.clients.get(requestId);
    if (!clients || clients.size === 0) {
      logger.debug(`No clients connected for requestId: ${requestId}`);
      return;
    }

    const messageStr = JSON.stringify(message);
    let successCount = 0;
    let failCount = 0;

    clients.forEach((ws) => {
      if (ws.readyState === WebSocket.OPEN) {
        try {
          ws.send(messageStr);
          successCount++;
        } catch (error) {
          failCount++;
          logger.error('Error sending message to client:', error);
        }
      } else {
        failCount++;
      }
    });

    logger.info(
      `Broadcast to requestId ${requestId}: sent to ${successCount} clients, ` +
      `failed for ${failCount} clients`
    );
  }

  /**
   * Send message to a specific client
   */
  private sendToClient(ws: WebSocket, message: WebSocketMessage): void {
    if (ws.readyState === WebSocket.OPEN) {
      try {
        ws.send(JSON.stringify(message));
      } catch (error) {
        logger.error('Error sending message to client:', error);
      }
    }
  }

  /**
   * Send batch validation result
   */
  sendBatchValidated(
    requestId: string,
    batchNumber: number,
    validCount: number,
    invalidCount: number,
    data?: any
  ): void {
    const message: WebSocketMessage = {
      type: 'BATCH_VALIDATED',
      requestId,
      batchNumber,
      validCount,
      invalidCount,
      data,
      timestamp: new Date().toISOString(),
    };

    this.broadcast(requestId, message);
  }

  /**
   * Send batch error
   */
  sendBatchError(
    requestId: string,
    batchNumber: number,
    error: string
  ): void {
    const message: WebSocketMessage = {
      type: 'BATCH_ERROR',
      requestId,
      batchNumber,
      error,
      timestamp: new Date().toISOString(),
    };

    this.broadcast(requestId, message);
  }

  /**
   * Send processing complete
   */
  sendProcessingComplete(requestId: string, data: any): void {
    const message: WebSocketMessage = {
      type: 'PROCESSING_COMPLETE',
      requestId,
      data,
      timestamp: new Date().toISOString(),
    };

    this.broadcast(requestId, message);
  }

  /**
   * Send error message
   */
  sendError(requestId: string, error: string): void {
    const message: WebSocketMessage = {
      type: 'ERROR',
      requestId,
      error,
      timestamp: new Date().toISOString(),
    };

    this.broadcast(requestId, message);
  }

  /**
   * Start heartbeat to detect dead connections
   */
  private startHeartbeat(): void {
    const interval = 30000; // 30 seconds

    setInterval(() => {
      this.wss!.clients.forEach((ws) => {
        if ((ws as any).isAlive === false) {
          const metadata = this.clientMetadata.get(ws);
          logger.warn(
            `Terminating dead connection - clientId: ${metadata?.clientId}`
          );
          return ws.terminate();
        }

        (ws as any).isAlive = false;
        ws.ping();
      });
    }, interval);

    logger.debug('WebSocket heartbeat started');
  }

  /**
   * Get connected clients count for a requestId
   */
  getClientCount(requestId: string): number {
    return this.clients.get(requestId)?.size || 0;
  }

  /**
   * Get total connected clients
   */
  getTotalClientCount(): number {
    return this.wss?.clients.size || 0;
  }

  /**
   * Close all connections for a requestId
   */
  closeConnectionsForRequest(requestId: string): void {
    const clients = this.clients.get(requestId);
    if (clients) {
      clients.forEach((ws) => {
        ws.close(1000, 'Processing completed');
      });
      this.clients.delete(requestId);
      logger.info(`Closed all connections for requestId: ${requestId}`);
    }
  }

  /**
   * Shutdown WebSocket server
   */
  shutdown(): Promise<void> {
    return new Promise((resolve) => {
      if (!this.wss) {
        resolve();
        return;
      }

      logger.info('Shutting down WebSocket server...');

      this.wss.clients.forEach((ws) => {
        ws.close(1001, 'Server shutting down');
      });

      this.wss.close(() => {
        logger.info('WebSocket server shut down successfully');
        resolve();
      });
    });
  }
}

// Singleton instance
let websocketServerInstance: WebSocketServer | null = null;

export const getWebSocketServer = (): WebSocketServer => {
  if (!websocketServerInstance) {
    websocketServerInstance = new WebSocketServer();
  }
  return websocketServerInstance;
};

export default WebSocketServer;
