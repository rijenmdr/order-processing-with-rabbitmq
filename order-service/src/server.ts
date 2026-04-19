import "dotenv/config";
import { closeRabbitMQConnection, getRabbitMQChannel } from "../../shared/lib/rabbit";
import app from "./app.js";

const PORT = process.env.PORT || 3000;

async function startServer() {
    //Connect to RabbitMQ before starting the server
    const channel = await getRabbitMQChannel();

    // Assert a queue for demonstration purposes
    // await channel.assertQueue('order.created', { durable: true });

    // console.log('Queue "order.created" is ready');

    // await channel.consume('order.created', (msg) => {
    //     if (msg) {
    //         const content = msg.content.toString();
    //         console.log('Received message:', content);
    //         channel.ack(msg); // Acknowledge the message after processing
    //     }
    // }, { noAck: false }); //noAck false means we will manually acknowledge messages

    //Assert an exchange for publish-subscribe pattern
    await channel.assertExchange('orders', 'topic', { durable: true });
    console.log('Exchange "orders" is ready');



    app.listen(PORT, () => {
        console.log(`Server is running on port ${PORT}`);
    });
}

// Graceful shutdown: close RabbitMQ connection when the process is terminated
process.on("SIGINT", async () => {
    console.log("Shutting down gracefully...");
    await closeRabbitMQConnection();
    process.exit(0);
});

// Start the server and handle any startup errors
startServer().catch((err) => {
    console.error('Failed to start server:', err);
    process.exit(1);
});