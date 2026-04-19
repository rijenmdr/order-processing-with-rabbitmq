import express from "express";
import { randomUUID } from "node:crypto";
import { getRabbitMQChannel } from "../../shared/lib/rabbit.js";

const app = express();

app.use(express.json());
app.use(express.urlencoded({ extended: true }));

app.get("/", (_req, res) => {
    res.json({ message: "Order service is running" });
});

app.get("/health", (_req, res) => {
    res.json({ status: "ok" });
});

app.post("/orders", async (req, res) => {
    try {
        const order = {
            id: randomUUID(),
            ...req.body,
            createdAt: new Date().toISOString(),
        };

        const channel = await getRabbitMQChannel();

        //Sending the order to the RabbitMQ queue for further processing by other services
        // channel.sendToQueue("order.created", Buffer.from(JSON.stringify(order)), { persistent: true });

        // Using publish-subscribe pattern to allow multiple services to consume the order created event
        channel.publish(
            'orders',
            'order.created',
            Buffer.from(JSON.stringify(order)),
            { persistent: true }
        );

        console.log(`[Producer] published order.created → ${order.id}`);

        res.status(201).json({ message: "Order created", order });
    } catch (err) {
        console.error("Error creating order:", err);
        res.status(500).json({ message: "Failed to create order" });
    }
});

app.delete("/orders/:id", async (req, res) => {
    const orderId = req.params.id;

    try {
        const channel = await getRabbitMQChannel();

        channel.publish(
            'orders',
            'order.deleted',
            Buffer.from(JSON.stringify({ id: orderId })),
            { persistent: true }
        );

        console.log(`[Producer] published order.deleted → ${orderId}`);

        res.json({ message: "Order deleted", id: orderId });
    } catch (err) {
        console.error("Error deleting order:", err);
        res.status(500).json({ message: "Failed to delete order" });
    }
});

export default app;