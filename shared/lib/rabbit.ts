import amqplib, { Channel, ChannelModel } from "amqplib";

let connection: ChannelModel | null = null;
let channel: Channel | null = null;
let consumeTag: string | null = null;

export async function getRabbitMQChannel(): Promise<Channel> {
    // Return existing channel if healthy
    if (channel) return channel;

    // Connect to broker — one connection per process
    connection = await amqplib.connect(process.env.RABBITMQ_URL || "amqp://localhost");

    // One channel per logical concern
    channel = await connection.createChannel();

    // Handle connection errors and closures
    connection.on("error", (err) => {
        console.error("RabbitMQ connection error:", err?.message);
        connection = null;
        channel = null;
    });

    connection.on("close", () => {
        console.warn("RabbitMQ connection closed");
        connection = null;
        channel = null;
    });

    console.log("Connected to RabbitMQ");
    return channel;
}

export async function setConsumerTag(tag: string): Promise<void> {
    consumeTag = tag;
}

export async function closeRabbitMQConnection(): Promise<void> {
    try {
        if (consumeTag && channel) {
            await channel.cancel(consumeTag);
            console.log(`Consumer with tag ${consumeTag} cancelled successfully`);
        }
        await connection?.close();
        await channel?.close();
        console.log('[RabbitMQ] connection closed cleanly')
    } catch (err) {
        console.error("Error during RabbitMQ shutdown:", err instanceof Error ? err.message : String(err));
    } finally {
        connection = null;
        channel = null;
        consumeTag = null;
    }
}
