import type { Channel, ConfirmChannel } from "amqplib";

export interface Connection {
  // ===== Core methods =====
  createChannel(): Promise<Channel>;
  createConfirmChannel(): Promise<ConfirmChannel>;
  close(): Promise<void>;
  updateSecret(newSecret: string): Promise<void>;

  // ===== Events =====
  on(event: "close", listener: () => void): this;
  on(event: "error", listener: (err: any) => void): this;
  on(event: "blocked", listener: (reason: string) => void): this;
  on(event: "unblocked", listener: () => void): this;
  
  // Optional: Remove event listeners
  off?(event: string, listener: Function): this;
  removeAllListeners?(event?: string): this;

  // ===== Server info =====
  readonly serverProperties: {
    product: string;
    version: string;
    platform: string;
    copyright: string;
    information: string;
  };

  // ===== Connection state =====
  readonly expectSocketClose: boolean;
  sentSinceLastCheck: number;
  recvSinceLastCheck: number;
  
  // ===== Message sending =====
  sendMessage(
    channel: number,
    method: any,
    fields: any
  ): boolean;
  
  // ===== Optional diagnostic methods =====
  isConnected?(): boolean;
  getHeartbeatInterval?(): number;
}

export type ConnectionEvent = "close" | "error" | "blocked" | "unblocked";
export type ConnectionOptions = {
  heartbeat?: number;
  connectionTimeout?: number;
  noDelay?: boolean;
  channelMax?: number;
  frameMax?: number;
  vhost?: string;
};

export type ChannelOptions = {
  prefetch?: number;
  confirm?: boolean;
};

export interface ConnectionState {
  isConnected: boolean;
  isConnecting: boolean;
  isClosing: boolean;
  lastError?: Error;
  connectionTime?: Date;
  reconnectAttempts: number;
}