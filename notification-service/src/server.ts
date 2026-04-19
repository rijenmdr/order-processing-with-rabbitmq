import { closeRabbitMQConnection, getRabbitMQChannel, setConsumerTag } from "../../shared/lib/rabbit";
import { OrderCreatePayload, OrderDeletePayload } from "../../shared/types";
import { createConsumer } from '../../shared/lib/consumer';

type NotificationType = OrderCreatePayload | OrderDeletePayload;

async function startServer() {
    const channel = await getRabbitMQChannel();

    await channel.assertExchange('orders', 'topic', { durable: true });
    console.log('Exchange "orders" is ready');

    await channel.assertQueue('notification.send', { durable: true });
    await channel.bindQueue('notification.send', 'orders', 'order.#');
    console.log('Queue "notification.send" bound to exchange');

    const tag = await createConsumer<NotificationType>(
        channel,
        'notification.send',
        async (payload, msg) => {
            const routingKey = msg.fields.routingKey;

            switch (routingKey) {
                case 'order.created':
                    console.log(`[Notification] confirmation email → order ${(payload as OrderCreatePayload).id}`);
                    break;
                case 'order.cancelled':
                    console.log(`[Notification] cancellation email → order ${(payload as OrderDeletePayload).id}`);
                    break;
                default:
                    console.warn(`[Notification] unhandled routing key: ${routingKey}`);
            }
        },
        { prefetch: 5 }  // notifications are fast, handle more concurrently
    );

    setConsumerTag(tag);
    console.log('[Notification Service] consuming order.# events');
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