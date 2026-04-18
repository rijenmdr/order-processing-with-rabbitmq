import { closeRabbitMQConnection, getRabbitMQChannel } from "./rabbit";


async function startServer() {
    //Connect to RabbitMQ before starting the server
    const channel = await getRabbitMQChannel();

    //Assert an exchange for publish-subscribe pattern
    await channel.assertExchange('orders', 'topic', { durable: true });
    console.log('Exchange "orders" is ready');

    //Queue and consumer setup can be added here if needed
    await channel.assertQueue('notification.sent', { durable: true });


    await channel.bindQueue('notification.sent', 'orders', 'order.#');

    await channel.prefetch(1); // Process one message at a time

    await channel.consume('notification.sent', async (msg) => {
        if (!msg) return;

        const routingKey = msg.fields.routingKey;
        const payload = JSON.parse(msg.content.toString());

        switch (routingKey) {
            case 'order.created':
                console.log(`Received order.created event:`, payload);
                // Simulate sending notification
                console.log(`Sending notification for order ${payload.id}...`);
                break;
            case 'order.deleted':
                console.log(`Received order.deleted event:`, payload);
                // Simulate sending notification
                console.log(`Deleting notification for order ${payload.id}...`);
                break;
            default:
                console.warn(`Unknown routing key: ${routingKey}`);
        }

        channel.ack(msg); // Acknowledge the message after processing
    }, { noAck: false });

    console.log("[Notification Service] consuming order.# events...");
}


process.on("SIGTERM", async () => {
    console.log("Shutting down gracefully...");
    await closeRabbitMQConnection();
    process.exit(0);
});

startServer().catch((err) => {
    console.error("Failed to start server:", err);
    process.exit(1);
});