import { type Channel, type ConsumeMessage } from 'amqplib';

interface ConsumerOptions {
    prefetch?: number; // Number of messages to prefetch
}

export async function createConsumer<T>(
    channel: Channel,
    queue: string,
    handler: (payload: T, msg: ConsumeMessage) => Promise<void>,
    options?: ConsumerOptions
): Promise<string> {
    await channel.prefetch(options?.prefetch || 1); // Default to processing one message at a time

    const { consumerTag } = await channel.consume(queue, async (msg) => {
        if (!msg) return;

        let payload: T;

        try {
            payload = JSON.parse(msg.content.toString()) as T;
        } catch (err) {
            console.error('Failed to parse message content:', err);
            channel.nack(msg, false, false); // Reject message without requeueing
            return;
        }

        try {
            await handler(payload, msg);
            channel.ack(msg); // Acknowledge the message after successful processing
        } catch (err) {
            const errorMessage = err instanceof Error ? err.message : String(err);
            console.error(`[Consumer] handler error on queue "${queue}"`, errorMessage)

            if (msg.fields.redelivered) {
                console.error(`[Consumer] message has already been redelivered once, rejecting without requeueing`);
                channel.nack(msg, false, false); // Reject message without requeueing
            } else {
                console.warn(`[Consumer] message will be requeued for another attempt`);
                channel.nack(msg, false, true); // Reject message and requeue for another attempt
            }
        }
    }, { noAck: false }); //noAck false means we will manually acknowledge messages

    return consumerTag; // Return the consumer tag for potential later cancellation
}