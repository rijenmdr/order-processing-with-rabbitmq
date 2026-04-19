import { closeRabbitMQConnection, getRabbitMQChannel, setConsumerTag } from "../../shared/lib/rabbit";
import { createConsumer } from '../../shared/lib/consumer';
import { OrderCreatePayload } from '../../shared/types';

async function startServer() {
    const channel = await getRabbitMQChannel();

    await channel.assertExchange('orders', 'topic', { durable: true });
    console.log('Exchange "orders" is ready');

    await channel.assertQueue('inventory.check', { durable: true });
    await channel.bindQueue('inventory.check', 'orders', 'order.created');
    console.log('Queue "inventory.check" bound to exchange');

    // Simulate failure: every 3rd message throws to demonstrate nack + requeue
    let messageCount = 0;

    const tag = await createConsumer<OrderCreatePayload>(
        channel,
        'inventory.check',
        async (payload, msg) => {
            messageCount++;
            console.log(`[Inventory] processing order ${payload.id} (attempt: ${msg.fields.redelivered ? 'retry' : 'first'})`);

            // Simulate a transient failure every 3rd message
            if (messageCount % 3 === 0 && !msg.fields.redelivered) {
                throw new Error('Simulated transient DB error');
            }

            // Simulate async work
            await new Promise((res) => setTimeout(res, 100));
            console.log(`[Inventory] stock reserved for order ${payload.id}`);
        },
        { prefetch: 2 }  // process up to 2 messages concurrently
    );

    setConsumerTag(tag);
    console.log('[Inventory Service] consuming order.created messages');
}

process.on('SIGTERM', async () => {
    console.log('Shutting down gracefully...');
    await closeRabbitMQConnection();
    process.exit(0);
});

startServer().catch((err) => {
    console.error('Failed to start server:', err);
    process.exit(1);
});