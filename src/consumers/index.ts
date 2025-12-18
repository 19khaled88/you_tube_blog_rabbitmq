import type { MessagePayload } from '../producers/index.js';
import { rabbitMQ } from '../utils/rabbitmq.js';



export class MessageConsumer {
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
    
    await channel.assertExchange(this.exchangeName, 'direct', { durable: true });
    await channel.assertQueue(this.queueName, { durable: true });
    await channel.bindQueue(this.queueName, this.exchangeName, this.routingKey);

    // Setup DLX
    await channel.assertExchange('dlx_exchange', 'direct', { durable: true });
    await channel.assertQueue('dlx_queue', { durable: true });
    await channel.bindQueue('dlx_queue', 'dlx_exchange', 'dlx.route');
  }

  async startConsuming(): Promise<void> {
    try {
      const channel = await rabbitMQ.connect();
      
      await channel.prefetch(1); // Process one message at a time

      console.log(`Waiting for messages in ${this.queueName}`);

      await channel.consume(
        this.queueName,
        async (msg:any) => {
          if (msg !== null) {
            try {
              const content = JSON.parse(msg.content.toString()) as MessagePayload;
              console.log(`Received message: ${content.type}`);

              // Process message based on type
              await this.processMessage(content);

              // Acknowledge message
              channel.ack(msg);
            } catch (error) {
              console.error('Error processing message:', error);
              
              // Reject message and send to DLX
              channel.nack(msg, false, false);
            }
          }
        },
        {
          noAck: false,
        }
      );
    } catch (error) {
      console.error('Error in consumer:', error);
      setTimeout(() => this.startConsuming(), 5000);
    }
  }

  private async processMessage(message: MessagePayload): Promise<void> {
    switch (message.type) {
      case 'USER_CREATED':
        await this.handleUserCreated(message.data);
        break;
      case 'EMAIL_REQUEST':
        await this.handleEmailRequest(message.data);
        break;
      case 'NOTIFICATION':
        await this.handleNotification(message.data);
        break;
      default:
        console.log(`Unknown message type: ${message.type}`);
    }
  }

  private async handleUserCreated(userData: any): Promise<void> {
    console.log('Processing user created:', userData);
    // Add your user creation logic here
    // e.g., send welcome email, create user profile, etc.
  }

  private async handleEmailRequest(emailData: any): Promise<void> {
    console.log('Processing email request:', emailData);
    // Add your email sending logic here
  }

  private async handleNotification(notificationData: any): Promise<void> {
    console.log('Processing notification:', notificationData);
    // Add your notification logic here
  }
}

export const messageConsumer = new MessageConsumer();