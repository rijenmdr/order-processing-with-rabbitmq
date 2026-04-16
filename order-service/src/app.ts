import express from "express";
import { randomUUID } from "node:crypto";
import { getRabbitMQChannel } from "./rabbit.js";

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
        channel.sendToQueue("order.created", Buffer.from(JSON.stringify(order)), { persistent: true });

        res.status(201).json({ message: "Order created", order });
    } catch (err) {
        console.error("Error creating order:", err);
        res.status(500).json({ message: "Failed to create order" });
    }
});

export default app;