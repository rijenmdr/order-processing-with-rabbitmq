import { getRabbitMQChannel } from "./rabbit";


async function startServer() {
    //Connect to RabbitMQ before starting the server
    const channel = await getRabbitMQChannel();

    //Assert an exchange for publish-subscribe pattern
    await channel.assertExchange('orders', 'topic', { durable: true });
    console.log('Exchange "orders" is ready');

    //Queue and consumer setup can be added here if needed
    await channel.assertQueue('inventory.check', { durable: true });

    //Bind the queue to the exchange with a routing key
    await channel.bindQueue('inventory.check', 'orders', 'order.created');
    console.log('Queue "inventory.check" is bound to exchange "orders" with routing key "order.created"');

    await channel.prefetch(1); // Process one message at a time

    await channel.consume('inventory.check', async (msg) => {
        if (!msg) return;
        const order = msg.content.toString();
        console.log('[Inventory] checking stock for order:', order);

        await new Promise((resolve) => setTimeout(resolve, 1000)); // Simulate processing time

        console.log('[Inventory] stock check complete for order:', order);
        channel.ack(msg); // Acknowledge the message after processing

    }, { noAck: false }); //noAck false means we will manually acknowledge messages

    console.log('[Inventory Service] consuming order.created messages');
}

process.on("SIGINT", async () => {
    console.log("Shutting down gracefully...");
    await getRabbitMQChannel().then(channel => channel.close());
    process.exit(0);
});

startServer().catch((err) => {
    console.error('Failed to start server:', err);
    process.exit(1);
});