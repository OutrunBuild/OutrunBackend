import { timingSafeEqual } from 'node:crypto';
import { createConnection, createServer, type Server, type Socket } from 'node:net';

import type { CandleDto, CandleHead, CandleTf } from './types.ts';

export type CandleTopicSnapshotMessage = {
  chainId: number;
  verseId: string;
  tf: CandleTf;
  revision: string;
  head: CandleHead;
  finalizedThroughTs: number | null;
  tailFromTs: number | null;
  truncated: boolean;
  candles: CandleDto[];
};

export type CandleTopicBarMessage = {
  chainId: number;
  verseId: string;
  tf: CandleTf;
  revision: string;
  candle: CandleDto;
};

export type IpcClientMessage =
  | { type: 'hello'; token: string }
  | { type: 'subscribe'; id: string; chainId: number; verseId: string; tf: CandleTf }
  | { type: 'unsubscribe'; id: string }
  | { type: 'ping'; at: number }
  | { type: 'stream-stats'; connections: number; activeTopics: number };

export type IpcServerMessage =
  | { type: 'hello-ok' }
  | { type: 'pong'; at: number }
  | { type: 'snapshot'; id: string; snapshot: CandleTopicSnapshotMessage }
  | { type: 'reset'; id: string; snapshot: CandleTopicSnapshotMessage }
  | { type: 'bar'; id: string; bar: CandleTopicBarMessage }
  | { type: 'unavailable'; id: string; status: number; code: string; message: string };

export type IpcPeer = {
  id: number;
  send(message: IpcServerMessage): boolean;
  close(): void;
  isOpen(): boolean;
  bufferedBytes(): number;
};

const MAX_FRAME_BYTES = 1024 * 1024;
const DEFAULT_MAX_BUFFERED_BYTES = 512 * 1024;

function tokensEqual(provided: string, expected: string): boolean {
  if (expected.length === 0) return false;
  const a = Buffer.from(provided, 'utf8');
  const b = Buffer.from(expected, 'utf8');
  return a.length === b.length && timingSafeEqual(a, b);
}

type FrameReader = {
  push(chunk: Buffer): unknown[] | null;
};

function createFrameReader(maxFrameBytes: number): FrameReader {
  let buffer: Buffer = Buffer.alloc(0);
  return {
    push(chunk: Buffer) {
      buffer = (buffer.length === 0 ? chunk : Buffer.concat([buffer, chunk])) as Buffer;
      if (buffer.length > maxFrameBytes && !buffer.includes(0x0a)) return null;
      const messages: unknown[] = [];
      for (;;) {
        const index = buffer.indexOf(0x0a);
        if (index < 0) break;
        if (index > maxFrameBytes) return null;
        const line = buffer.subarray(0, index).toString('utf8');
        buffer = buffer.subarray(index + 1) as Buffer;
        if (line.trim().length === 0) continue;
        try {
          messages.push(JSON.parse(line) as unknown);
        } catch {
          return null;
        }
      }
      return messages;
    },
  };
}

function sendFrame(socket: Socket, message: unknown, maxBufferedBytes: number): boolean {
  if (socket.destroyed || !socket.writable) return false;
  const data = `${JSON.stringify(message)}\n`;
  const bytes = Buffer.byteLength(data);
  if (socket.writableLength + bytes > maxBufferedBytes) {
    socket.destroy();
    return false;
  }
  socket.write(data);
  return true;
}

export type CandleIpcServerOptions = {
  socketPath: string;
  token: string;
  maxBufferedBytes?: number;
  maxFrameBytes?: number;
  onMessage: (peer: IpcPeer, message: IpcClientMessage) => void | Promise<void>;
  onConnect?: (peer: IpcPeer) => void;
  onDisconnect?: (peer: IpcPeer) => void;
};

export type CandleIpcServer = {
  start(): Promise<void>;
  close(): Promise<void>;
  peerCount(): number;
  broadcast(message: IpcServerMessage): void;
};

export function createCandleIpcServer(options: CandleIpcServerOptions): CandleIpcServer {
  if (options.token.length === 0) throw new Error('CANDLE_IPC_TOKEN is required');
  const maxBufferedBytes = options.maxBufferedBytes ?? DEFAULT_MAX_BUFFERED_BYTES;
  const maxFrameBytes = options.maxFrameBytes ?? MAX_FRAME_BYTES;
  const peers = new Map<number, IpcPeer>();
  let server: Server | null = null;
  let nextPeerId = 1;

  return {
    start() {
      if (server !== null) return Promise.resolve();
      const instance = createServer((socket) => {
        const peerId = nextPeerId++;
        let authenticated = false;
        let closed = false;
        const reader = createFrameReader(maxFrameBytes);
        const peer: IpcPeer = {
          id: peerId,
          send(message) {
            if (closed) return false;
            return sendFrame(socket, message, maxBufferedBytes);
          },
          close() {
            if (closed) return;
            closed = true;
            peers.delete(peerId);
            socket.destroy();
          },
          isOpen: () => !closed && !socket.destroyed,
          bufferedBytes: () => socket.writableLength,
        };
        const cleanup = (): void => {
          if (closed) return;
          closed = true;
          peers.delete(peerId);
          if (authenticated) options.onDisconnect?.(peer);
        };
        socket.on('close', cleanup);
        socket.on('error', () => {
          cleanup();
        });
        socket.on('data', (chunk: Buffer) => {
          if (closed) return;
          const messages = reader.push(chunk);
          if (messages === null) {
            peer.close();
            return;
          }
          for (const raw of messages) {
            if (raw === null || typeof raw !== 'object') {
              peer.close();
              return;
            }
            const message = raw as IpcClientMessage;
            if (!authenticated) {
              if (
                message.type !== 'hello' ||
                typeof message.token !== 'string' ||
                !tokensEqual(message.token, options.token)
              ) {
                peer.close();
                return;
              }
              authenticated = true;
              peers.set(peerId, peer);
              peer.send({ type: 'hello-ok' });
              options.onConnect?.(peer);
              continue;
            }
            void Promise.resolve(options.onMessage(peer, message)).catch(() => {
              peer.close();
            });
          }
        });
      });
      return new Promise<void>((resolve, reject) => {
        const onError = (error: Error): void => {
          instance.removeListener('listening', onListening);
          reject(error);
        };
        const onListening = (): void => {
          instance.removeListener('error', onError);
          server = instance;
          resolve();
        };
        instance.once('error', onError);
        instance.once('listening', onListening);
        instance.listen(options.socketPath);
      });
    },
    close() {
      const instance = server;
      server = null;
      for (const peer of peers.values()) peer.close();
      peers.clear();
      if (instance === null) return Promise.resolve();
      return new Promise<void>((resolve) => {
        instance.close(() => resolve());
      });
    },
    peerCount: () => peers.size,
    broadcast(message) {
      for (const peer of peers.values()) peer.send(message);
    },
  };
}

export type CandleIpcClientOptions = {
  socketPath: string;
  token: string;
  maxBufferedBytes?: number;
  maxFrameBytes?: number;
  connectTimeoutMs?: number;
  onMessage: (message: IpcServerMessage) => void;
  onDisconnect?: () => void;
};

export type CandleIpcClient = {
  connect(): Promise<void>;
  send(message: IpcClientMessage): boolean;
  close(): void;
  isConnected(): boolean;
};

export function createCandleIpcClient(options: CandleIpcClientOptions): CandleIpcClient {
  const maxBufferedBytes = options.maxBufferedBytes ?? DEFAULT_MAX_BUFFERED_BYTES;
  const maxFrameBytes = options.maxFrameBytes ?? MAX_FRAME_BYTES;
  const connectTimeoutMs = options.connectTimeoutMs ?? 5_000;
  let socket: Socket | null = null;
  let connected = false;
  let closedByCaller = false;

  const teardown = (): void => {
    const wasConnected = connected;
    connected = false;
    const current = socket;
    socket = null;
    if (current !== null) {
      current.removeAllListeners();
      current.destroy();
    }
    if (wasConnected) options.onDisconnect?.();
  };

  return {
    connect() {
      if (connected) return Promise.resolve();
      closedByCaller = false;
      return new Promise<void>((resolve, reject) => {
        const current = createConnection(options.socketPath);
        socket = current;
        const reader = createFrameReader(maxFrameBytes);
        const timer = setTimeout(() => {
          if (!connected) {
            teardown();
            reject(new Error('candle IPC connect timed out'));
          }
        }, connectTimeoutMs);
        current.on('connect', () => {
          if (!sendFrame(current, { type: 'hello', token: options.token }, maxBufferedBytes)) {
            clearTimeout(timer);
            teardown();
            reject(new Error('candle IPC hello could not be sent'));
          }
        });
        current.on('data', (chunk: Buffer) => {
          const messages = reader.push(chunk);
          if (messages === null) {
            clearTimeout(timer);
            teardown();
            if (!connected) reject(new Error('candle IPC frame is malformed'));
            return;
          }
          for (const raw of messages) {
            if (raw === null || typeof raw !== 'object') continue;
            const message = raw as IpcServerMessage;
            if (!connected) {
              if (message.type !== 'hello-ok') {
                clearTimeout(timer);
                teardown();
                reject(new Error('candle IPC authentication failed'));
                return;
              }
              connected = true;
              clearTimeout(timer);
              resolve();
              continue;
            }
            try {
              options.onMessage(message);
            } catch {
              // A stream-process handler failure must not tear down the IPC link.
            }
          }
        });
        current.on('error', () => {
          clearTimeout(timer);
          if (!connected) {
            teardown();
            reject(new Error('candle IPC connection failed'));
          } else {
            teardown();
          }
        });
        current.on('close', () => {
          clearTimeout(timer);
          if (socket === current) {
            const wasConnected = connected;
            connected = false;
            socket = null;
            if (!wasConnected && !closedByCaller) {
              reject(new Error('candle IPC connection closed before authentication'));
            }
            if (wasConnected && !closedByCaller) options.onDisconnect?.();
          }
        });
      });
    },
    send(message) {
      const current = socket;
      if (current === null || !connected) return false;
      return sendFrame(current, message, maxBufferedBytes);
    },
    close() {
      closedByCaller = true;
      teardown();
    },
    isConnected: () => connected,
  };
}
