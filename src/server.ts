import express from "express";

import { messageProducer } from "./producers/index.js";
import { messageConsumer } from "./consumers/index.js";

import { connectRabbitMQ, getRabbitMQChannel, rabbitMQ } from "./utils/rabbitmq.js";

const app = express();
const PORT = process.env.PORT || 3001;

app.use(express.json());

// health check endpoint
app.get("/health", (req, res) => {
  const channel = getRabbitMQChannel;
  res.status(200).json({
    success: true,
    rabbitMQConnected:
      channel && channel !== null ? "connected" : "disconnected",
  });
});

// endpoint to publish messages
app.post("/api/messages/publish", async (req, res) => {
  try {
    const { type, data, source } = req.body;
    const payload = {
      type,
      data,
      source: "rabbitmq-service",
      timestamp: new Date(),
    };
    const success = await messageProducer.publishMessage(payload);
    if (success) {
      res
        .status(200)
        .json({ success: true, message: "Message published successfully" });
    } else {
      res
        .status(500)
        .json({ success: false, message: "Failed to publish message" });
    }
  } catch (error) {
    console.error("Error in publish endpoint:", error);
    res.status(500).json({ success: false, message: "Internal server error" });
  }
});


// initialize and start
async function startServer() {
  try {
    // Connect to RabbitMQ
    await connectRabbitMQ();

    // Initialize producer 
    await messageProducer.initialize();

    // Initialize consumer
    await messageConsumer.initialize();

    // start consuming messages
    await messageConsumer.startConsuming();

    app.listen(PORT, () => {
      console.log(`🚀 RabbitMQ Service is running on port ${PORT}`);
      console.log(`📬 Health check: http://localhost:${PORT}/health`);

    });
    } catch (error) {   
    console.error("Error starting server:", error);
    process.exit(1);
  }
}

startServer();

// Graceful shutdown
process.on('SIGTERM', async () => {
  console.log('SIGTERM received. Shutting down gracefully...');
  await rabbitMQ.disconnect();
  process.exit(0);
});