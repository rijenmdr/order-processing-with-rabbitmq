import amqplib, { Channel, ChannelModel } from "amqplib";

let connection: ChannelModel | null = null;
let channel: Channel | null = null;

export async function getRabbitMQChannel(): Promise<Channel> {
    // Return existing channel if healthy
    if (channel) return channel;

    // Connect to broker — one connection per process
    connection = await amqplib.connect(process.env.RABBITMQ_URL || "amqp://localhost", { heartbeat: 10 });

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

export async function closeRabbitMQConnection(): Promise<void> {
    await connection?.close();
    await channel?.close();

}