import { WebSocket, WebSocketServer } from 'ws';
import crypto from 'crypto';
import { Keypair } from '@stellar/stellar-sdk';
import { signMessage, verifyMessage, serializeMessage, deserializeMessage } from './core/signing';
import { DeadLetterQueue } from './core/dlq';

/** Optional delivery/retry behaviour for a MessagingNode. */
export interface MessagingNodeOptions {
  /** Number of additional delivery retries after the first attempt (default: 0). */
  maxRetries?: number;
  /** Delay in ms between delivery attempts (default: 0). */
  retryDelayMs?: number;
  /**
   * Dead-letter queue that receives messages whose delivery is permanently
   * failed after exhausting all retries. When omitted, failed messages are
   * simply reported via the broadcast return value.
   */
  dlq?: DeadLetterQueue;
}

export class MessagingNode {
  private server: WebSocketServer;
  private peers: Set<WebSocket> = new Set();
  private seenHashes = new Set<string>();

  private maxRetries: number;
  private retryDelayMs: number;
  private dlq?: DeadLetterQueue;

  /**
   * @param port       Port to listen on for incoming peer connections.
   * @param peerAddresses  WebSocket addresses of peers to connect to on startup.
   * @param keypair    Stellar Keypair used to sign outgoing messages and authenticate
   *                   the node. When provided, all received messages must carry a valid
   *                   Stellar signature or they are silently dropped.
   * @param options    Delivery retry settings and optional dead-letter queue.
   */
  constructor(
    private port: number,
    peerAddresses: string[] = [],
    private keypair?: Keypair,
    options: MessagingNodeOptions = {},
  ) {
    this.maxRetries = options.maxRetries ?? 0;
    this.retryDelayMs = options.retryDelayMs ?? 0;
    this.dlq = options.dlq;
    this.server = new WebSocketServer({ port });
    this.server.on('connection', (ws) => {
      this.setupPeer(ws);
    });

    for (const address of peerAddresses) {
      this.connectToPeer(address);
    }
  }

  private connectToPeer(address: string) {
    const ws = new WebSocket(address);
    ws.on('open', () => {
      this.setupPeer(ws);
    });
    ws.on('error', (err) => {
      console.error(`Failed to connect to ${address}: ${err.message}`);
    });
  }

  private setupPeer(ws: WebSocket) {
    ws.on('message', (data) => {
      this.processMessage(data.toString());
    });
    ws.on('close', () => {
      this.peers.delete(ws);
    });
    ws.on('error', () => {
      this.peers.delete(ws);
    });
    this.peers.add(ws);
  }

  private processMessage(raw: string) {
    // When a keypair is configured, every incoming message must be a valid SignedMessage.
    if (this.keypair) {
      const envelope = deserializeMessage(raw);
      if (!envelope || !verifyMessage(envelope)) {
        // Invalid or unsigned message — drop silently
        return;
      }
    }

    const hash = crypto.createHash('sha256').update(raw).digest('hex');
    if (this.seenHashes.has(hash)) return;

    this.seenHashes.add(hash);
    this.broadcastInternal(raw);
  }

  /**
   * Broadcast a plain string payload. When this node has a keypair the
   * payload is wrapped in a SignedMessage envelope before sending.
   *
   * Delivery is retried up to `maxRetries` times (with `retryDelayMs` between
   * attempts). If no peer ever receives the message, it is routed to the
   * dead-letter queue (when configured) and `false` is returned.
   */
  async broadcast(msg: string): Promise<boolean> {
    const wire = this.keypair
      ? serializeMessage(signMessage(msg, this.keypair))
      : msg;

    const hash = crypto.createHash('sha256').update(wire).digest('hex');
    this.seenHashes.add(hash);

    const maxAttempts = this.maxRetries + 1;
    let attempts = 0;
    while (attempts < maxAttempts) {
      attempts++;
      if (this.broadcastInternal(wire) > 0) {
        return true;
      }
      if (attempts < maxAttempts && this.retryDelayMs > 0) {
        await this.delay(this.retryDelayMs);
      }
    }

    // Delivery permanently failed — route to the dead-letter queue.
    if (this.dlq) {
      this.dlq.add({
        payload: wire,
        reason: 'Delivery failed: no peer received the message after exhausting retries',
        attempts,
      });
    }
    return false;
  }

  /** Send a message to all open peers, returning the number that received it. */
  private broadcastInternal(msg: string): number {
    let delivered = 0;
    for (const peer of this.peers) {
      if (peer.readyState === WebSocket.OPEN) {
        try {
          peer.send(msg);
          delivered++;
        } catch {
          // Peer send failed — treat as undelivered for this peer.
        }
      }
    }
    return delivered;
  }

  private delay(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  close() {
    this.server.close();
    for (const peer of this.peers) {
      peer.close();
    }
  }
}
