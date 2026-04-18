# RabbitMQ — Simply Explained (with your project as the example)

---

## The Big Picture: Why RabbitMQ?

Imagine you run a restaurant.

- A **customer** places an order at the counter.
- The counter staff don't cook — they write the order on a ticket and stick it on a rail.
- The **kitchen** picks up the ticket when ready and cooks.
- The **waiter** also looks at the rail to know when to bring water or cutlery.

Nobody waits for anybody. Everyone works at their own pace.

**RabbitMQ is that ticket rail.** It is a **message broker** — a middleman that receives messages from one service and delivers them to others, so services don't have to talk to each other directly.

In your project:
- `order-service` = customer placing the order (the **Producer**)
- `inventory-service` = kitchen checking stock (a **Consumer**)
- `notification-service` = waiter sending alerts (another **Consumer**)

---

## Core Terminologies

### 1. 🖥️ Broker
The RabbitMQ server itself. It runs at `amqp://localhost:5672` (or in your Docker container).
It is the single system responsible for receiving, storing, and delivering messages.

---

### 2. 🔌 Connection
A **TCP connection** between your application and the RabbitMQ broker.

```
your-service  ──TCP──▶  RabbitMQ Broker
```

Think of it like a **phone call**. You dial in once and keep the line open.

In your code (`rabbit.ts` in every service):
```ts
connection = await amqplib.connect("amqp://localhost");
```

**Best practice:** One connection per service process. Connections are expensive to open/close repeatedly.

---

### 3. 📺 Channel
A **virtual connection inside a real connection**.

```
Connection  ──contains──▶  Channel 1
                           Channel 2
                           Channel 3 ...
```

Think of it like **TV channels on a single cable**. One cable (connection), multiple independent streams.

You do almost everything (publish, consume, declare queues) through a channel.

In your code:
```ts
channel = await connection.createChannel();
```

**Why channels exist:** Opening a TCP connection is slow. Instead, one connection is reused and many lightweight channels can be created inside it.

---

### 4. 📮 Exchange
The **post office sorting room**.

When your `order-service` publishes a message, it doesn't send it directly to a queue. It sends it to an **exchange**. The exchange then decides which queue(s) to route the message to, based on rules.

In your project:
```ts
channel.publish('orders', 'order.created', Buffer.from(...))
//               ↑           ↑
//           exchange      routing key
```

The exchange named `'orders'` receives the message and routes it based on the routing key `'order.created'`.

#### Exchange Types

| Type    | How it routes                                           | Your project uses? |
|---------|---------------------------------------------------------|--------------------|
| direct  | Exact routing key match                                 | ❌                 |
| **topic**   | Pattern match (`order.*`, `order.#`)                | ✅ Yes             |
| fanout  | Sends to ALL bound queues, ignores routing key          | ❌                 |
| headers | Routes based on message headers                         | ❌                 |

Your exchange is declared as `topic` type:
```ts
await channel.assertExchange('orders', 'topic', { durable: true });
```

---

### 5. 🔑 Routing Key
A **label** attached to a message that tells the exchange how to route it.

In your project:
- `order.created` — sent when a new order is placed
- `order.deleted` — sent when an order is deleted

Think of it like the **address on an envelope**. The exchange reads the address and decides where to deliver.

---

### 6. 📬 Queue
The **actual mailbox** where messages sit and wait to be picked up.

Messages land in a queue after the exchange routes them there. Consumers pull messages out of queues.

In your project, two queues exist:

| Queue               | Service that consumes it    |
|---------------------|-----------------------------|
| `inventory.check`   | `inventory-service`         |
| `notification.sent` | `notification-service`      |

Declared like this:
```ts
await channel.assertQueue('inventory.check', { durable: true });
```

`durable: true` means the queue survives a RabbitMQ restart (stored to disk).

---

### 7. 🪢 Binding
A **rule that connects a queue to an exchange** via a routing key pattern.

```
Exchange (orders)
    │
    ├── binding: order.created  ──▶  Queue: inventory.check
    │
    └── binding: order.#        ──▶  Queue: notification.sent
```

In your code:
```ts
// inventory-service: only wants 'order.created'
await channel.bindQueue('inventory.check', 'orders', 'order.created');

// notification-service: wants ALL order events (order.created, order.deleted, etc.)
await channel.bindQueue('notification.sent', 'orders', 'order.#');
```

**Topic pattern syntax:**
- `*` matches exactly **one word** (e.g., `order.*` matches `order.created` but not `order.item.created`)
- `#` matches **zero or more words** (e.g., `order.#` matches everything starting with `order.`)

---

### 8. 📤 Producer
Any service that **publishes messages** to an exchange.

In your project, `order-service` is the only producer:
```ts
channel.publish('orders', 'order.created', Buffer.from(JSON.stringify(order)));
```

---

### 9. 📥 Consumer
Any service that **reads messages** from a queue.

Both `inventory-service` and `notification-service` are consumers:
```ts
channel.consume('inventory.check', async (msg) => {
    // process the message
    channel.ack(msg); // tell RabbitMQ: "done, remove it"
});
```

---

### 10. ✅ Acknowledgement (ack)
After a consumer processes a message, it sends an **ack** (acknowledgement) back to RabbitMQ.

This tells the broker: *"I received and processed it — you can remove it from the queue."*

If the consumer crashes before acking, RabbitMQ **re-delivers** the message to another consumer. This is how RabbitMQ guarantees messages are not lost.

```ts
channel.ack(msg);        // success — remove from queue
channel.nack(msg);       // failure — put it back / dead-letter it
```

Your services use `noAck: false`, meaning manual acknowledgement:
```ts
channel.consume('inventory.check', handler, { noAck: false });
```

---

### 11. 🚦 Prefetch
Limits how many unacknowledged messages a consumer can hold at once.

```ts
await channel.prefetch(1); // only take 1 message at a time
```

Without this, RabbitMQ would dump all queued messages onto the consumer at once, even if it's still processing.

With `prefetch(1)`: consumer gets 1 message → processes it → acks → only then gets the next one.

Think of it like: *"Give me one task. I'll ask for the next when I'm done."*

---

## How It All Flows Together

Here's the complete flow when someone calls `POST /orders`:

```
POST /orders
     │
     ▼
[order-service]
  Creates order object
  Calls channel.publish('orders', 'order.created', orderData)
     │
     ▼
[Exchange: 'orders' (topic)]
  Checks bindings...
  Routing key: 'order.created'
     │
     ├──── matches 'order.created' ────▶ Queue: inventory.check
     │                                        │
     │                                        ▼
     │                                  [inventory-service]
     │                                    Checks stock
     │                                    Acks message ✅
     │
     └──── matches 'order.#' ──────────▶ Queue: notification.sent
                                               │
                                               ▼
                                         [notification-service]
                                           Sends notification
                                           Acks message ✅
```

Both services receive and process the same event **independently and simultaneously**.

---

## `assertExchange` / `assertQueue` — What Does "assert" Mean?

"Assert" in RabbitMQ means: **"Make sure this exists. Create it if it doesn't. If it already exists with the same settings, do nothing."**

It's idempotent — safe to call on every startup.

```ts
await channel.assertExchange('orders', 'topic', { durable: true });
await channel.assertQueue('inventory.check', { durable: true });
```

---

## `durable` — What Does It Mean?

| Setting          | Meaning                                                     |
|------------------|-------------------------------------------------------------|
| `durable: true`  | Survives RabbitMQ restarts (saved to disk)                  |
| `durable: false` | Lives only in memory — lost if RabbitMQ restarts            |

Pair it with `persistent: true` on messages to ensure both the queue AND the message survive restarts:
```ts
channel.publish('orders', 'order.created', data, { persistent: true });
```

---

## Quick Glossary

| Term         | Simple Definition                                          |
|--------------|------------------------------------------------------------|
| Broker       | The RabbitMQ server itself                                 |
| Connection   | TCP link between your app and the broker                   |
| Channel      | Lightweight virtual connection inside a real connection    |
| Exchange     | Routes messages to the right queue(s)                      |
| Routing Key  | Label on a message used by the exchange to route it        |
| Binding      | Rule linking an exchange → queue via a routing key pattern |
| Queue        | Mailbox where messages wait for a consumer                 |
| Producer     | Service that publishes messages                            |
| Consumer     | Service that reads and processes messages                  |
| Ack          | Consumer saying "I'm done, remove this message"            |
| Prefetch     | Max number of messages a consumer holds at once            |
| durable      | Survives restarts                                          |
| persistent   | Message is saved to disk (not lost on restart)             |
