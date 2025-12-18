import amqp from 'amqplib'

let channel: amqp.Channel;

export const connectRabbitMQ = async()=>{
    try {
        const connection = await amqp.connect(process.env.AMQP_URL as string);
        channel = await connection.createChannel();
        console.log('✅ Connected to RabbitMQ');
        return channel;
    } catch (error) {
        console.error('Error connecting to RabbitMQ:', error);  
    }
}