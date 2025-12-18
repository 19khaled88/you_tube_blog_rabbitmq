import * as amqp from "amqplib";
import type {  Channel } from "amqplib";
import dotenv from "dotenv";
import type { Connection } from "./connection.type.js";

dotenv.config();

let connection: any;
let channel: Channel | null = null;
let reconnecting = false;

/**
 * Build RabbitMQ connection URL
 */


/**
 * Connect to RabbitMQ and return a shared channel
 */
export const connectRabbitMQ = async (): Promise<Channel> => {
  if (channel) return channel;

  try {
    const conn = await amqp.connect(process.env.AMQP_URL as string);
    connection = conn;

    const ch = await conn.createChannel();
    channel = ch;

    console.log("✅ Connected to RabbitMQ");

    conn.on("close", () => {
      console.error("❌ RabbitMQ connection closed");
      channel = null;
      connection = null;

      if (!reconnecting) {
        reconnecting = true;
        setTimeout(() => {
          reconnecting = false;
          connectRabbitMQ().catch(console.error);
        }, 5000);
      }
    });

    conn.on("error", (err) => {
      console.error("RabbitMQ error:", err);
    });

    return ch;
  } catch (error) {
    console.error("❌ Error connecting to RabbitMQ:", error);
    throw error;
  }
};

/**
 * Get current channel (may be null)
 */
export const getRabbitMQChannel = (): Channel | null => {
  return channel;
};

/**
 * Gracefully close RabbitMQ connection
 */
export const disconnectRabbitMQ = async (): Promise<void> => {
  try {
    if (channel) {
      await channel.close();
      channel = null;
    }

    if (connection) {
      await connection.close();
      connection = null;
    }

    console.log("🔌 RabbitMQ disconnected");
  } catch (err) {
    console.error("Error during RabbitMQ disconnect:", err);
  }
};
export const rabbitMQ = {
  connect: connectRabbitMQ,
  getChannel: getRabbitMQChannel,
  disconnect: disconnectRabbitMQ,
};