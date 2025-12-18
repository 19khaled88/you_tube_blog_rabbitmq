import { rabbitMQ } from "../utils/rabbitmq.js";


export interface MessagePayload {
  type: string;
  data: any;
  timestamp: Date;
  source: string;
}

export class MessageProducer {
  private exchangeName: string;
  private queueName: string;
  private routingKey: string;

  constructor(
    exchangeName: string = 'app_exchange',
    queueName: string = 'app_queue',
    routingKey: string = 'app.route'
  ) {
    this.exchangeName = exchangeName;
    this.queueName = queueName;
    this.routingKey = routingKey;
  }

  async initialize(): Promise<void> {
    const channel = await rabbitMQ.connect();
    
    // Assert exchange
    await channel.assertExchange(this.exchangeName, 'direct', {
      durable: true,
    });

    // Assert queue
    await channel.assertQueue(this.queueName, {
      durable: true,
      deadLetterExchange: 'dlx_exchange',
      deadLetterRoutingKey: 'dlx.route',
    });

    // Bind queue to exchange
    await channel.bindQueue(this.queueName, this.exchangeName, this.routingKey);

    // Setup DLX (Dead Letter Exchange)
    await channel.assertExchange('dlx_exchange', 'direct', { durable: true });
    await channel.assertQueue('dlx_queue', { durable: true });
    await channel.bindQueue('dlx_queue', 'dlx_exchange', 'dlx.route');
  }

  async publishMessage(message: MessagePayload): Promise<boolean> {
    try {
      const channel = await rabbitMQ.connect();
      
      const buffer = Buffer.from(JSON.stringify({
        ...message,
        timestamp: new Date().toISOString(),
      }));

      const sent = channel.publish(
        this.exchangeName,
        this.routingKey,
        buffer,
        {
          persistent: true,
          contentType: 'application/json',
        }
      );

      if (sent) {
        console.log(`Message published to ${this.exchangeName}:${this.routingKey}`);
        return true;
      } else {
        console.error('Failed to publish message');
        return false;
      }
    } catch (error) {
      console.error('Error publishing message:', error);
      return false;
    }
  }

  // Specific message types
  async sendUserCreated(userData: any): Promise<boolean> {
    return this.publishMessage({
      type: 'USER_CREATED',
      data: userData,
      timestamp: new Date(),
      source: 'user-service',
    });
  }

  async sendEmailRequest(emailData: any): Promise<boolean> {
    return this.publishMessage({
      type: 'EMAIL_REQUEST',
      data: emailData,
      timestamp: new Date(),
      source: 'api-service',
    });
  }

  async sendNotification(notificationData: any): Promise<boolean> {
    return this.publishMessage({
      type: 'NOTIFICATION',
      data: notificationData,
      timestamp: new Date(),
      source: 'notification-service',
    });
  }
}

export const messageProducer = new MessageProducer();