# Architecture Changes — RabbitMQ Improvements

This document explains three related changes made to improve the RabbitMQ setup:
1. Adding `consumerTag` + graceful shutdown to `rabbit.ts`
2. Extracting shared RabbitMQ code into `shared/lib/`
3. Simulating transient errors in `inventory-service` to demonstrate retry behaviour

---

## 1. Consumer Tag + Graceful Shutdown (`shared/lib/rabbit.ts`)

### What changed

The original `rabbit.ts` in each service had two functions:
- `getRabbitMQChannel()` — connect and return a channel
- `closeRabbitMQConnection()` — close the connection

The updated version adds a third: `setConsumerTag()`, and significantly improves `closeRabbitMQConnection()`.

### What is a Consumer Tag?

When a service calls `channel.consume(queue, handler)`, RabbitMQ assigns it a **consumer tag** — a unique string identifier for that subscription.

```
channel.consume('inventory.check', handler)
         └─ returns { consumerTag: "amq.ctag-xyz123..." }
```

Think of it like a **ticket number** for your subscription. You need it to cancel the subscription later.

### Why does it matter for shutdown?

Without cancelling the consumer first, a race condition can occur during shutdown:

```
Without consumer cancel:
  SIGTERM received
  → connection.close() called
  → RabbitMQ sees connection drop unexpectedly
  → requeues any in-flight messages immediately
  → another consumer picks them up → potential duplicate processing
```

```
With consumer cancel first:
  SIGTERM received
  → channel.cancel(consumerTag) ← stops new messages arriving
  → in-flight messages finish processing and are ack'd
  → connection.close() called cleanly
  → no duplicate processing
```

### The three exported functions

```ts
// Connect once, reuse the channel
getRabbitMQChannel(): Promise<Channel>

// Store the consumer tag after createConsumer() returns it
setConsumerTag(tag: string): Promise<void>

// Cancel consumer → close connection cleanly
closeRabbitMQConnection(): Promise<void>
```

### Shutdown sequence in `closeRabbitMQConnection`

```ts
export async function closeRabbitMQConnection(): Promise<void> {
    try {
        if (consumeTag && channel) {
            await channel.cancel(consumeTag);   // 1. Stop receiving new messages
        }
        await connection?.close();              // 2. Close the TCP connection
        await channel?.close();                 // 3. Close the channel
    } catch (err) {
        // Log but don't rethrow — shutdown must complete regardless
    } finally {
        connection = null;
        channel = null;
        consumeTag = null;                      // 4. Reset all state
    }
}
```

The `finally` block guarantees state is always reset, even if an error occurs during shutdown.

---

## 2. Shared Folder Structure

### Before

Each service had its own copy of `rabbit.ts`:

```
order-service/src/rabbit.ts        ← identical
inventory-service/src/rabbit.ts    ← identical
notification-service/src/rabbit.ts ← identical
```

Any bug fix or improvement had to be applied three times manually.

### After

```
shared/
├── lib/
│   ├── rabbit.ts      ← single source of truth for RabbitMQ connection
│   └── consumer.ts    ← reusable consumer wrapper
└── types.ts           ← shared TypeScript types
```

Each service now imports directly from shared:

```ts
import { getRabbitMQChannel, closeRabbitMQConnection, setConsumerTag }
    from '../../shared/lib/rabbit';

import { createConsumer } from '../../shared/lib/consumer';
```

### `shared/lib/consumer.ts` — What it does

`createConsumer` is a generic wrapper around `channel.consume()` that handles all the error and acknowledgement logic in one place, so individual services only need to write their business logic.

```
createConsumer<T>(channel, queue, handler, options)
      │
      ├── sets prefetch limit
      ├── starts consuming from queue
      │
      └── for each message:
            ├── parse JSON → typed as T
            ├── call handler(payload, msg)
            │
            ├── SUCCESS → channel.ack(msg)        remove from queue
            │
            └── ERROR
                  ├── first attempt  → channel.nack(msg, requeue: true)   retry once
                  └── redelivered    → channel.nack(msg, requeue: false)  discard (dead-letter)
```

**Generic type `<T>`** means each service declares what shape the message payload is:

```ts
// inventory-service uses OrderCreatePayload
createConsumer<OrderCreatePayload>(channel, 'inventory.check', async (payload, msg) => {
    //                                                                   ^ typed as OrderCreatePayload
    console.log(payload.id);   // ✅ TypeScript knows this field exists
});
```

---

## 3. Simulated Transient Errors in Inventory Service

### Purpose

The inventory service deliberately throws an error on every **3rd message** (on first attempt only) to demonstrate how `createConsumer` handles failures in a real-world scenario.

### The simulation code

```ts
let messageCount = 0;

const tag = await createConsumer<OrderCreatePayload>(
    channel,
    'inventory.check',
    async (payload, msg) => {
        messageCount++;

        // Throw on every 3rd message — but only on the first attempt
        if (messageCount % 3 === 0 && !msg.fields.redelivered) {
            throw new Error('Simulated transient DB error');
        }

        await new Promise((res) => setTimeout(res, 100)); // simulate async work
        console.log(`[Inventory] stock reserved for order ${payload.id}`);
    },
    { prefetch: 2 }
);

setConsumerTag(tag);
```

### What happens message by message

```
Message 1 (count=1):  handler runs → success → ack ✅
Message 2 (count=2):  handler runs → success → ack ✅
Message 3 (count=3):  handler throws 'Simulated transient DB error'
                        └── createConsumer catches error
                        └── msg.fields.redelivered = false → nack(requeue: true)
                        └── RabbitMQ requeues the message

Message 3 (retry):    msg.fields.redelivered = true
                        └── condition `!msg.fields.redelivered` is false → no throw
                        └── handler runs → success → ack ✅

Message 4 (count=4):  handler runs → success → ack ✅
Message 5 (count=5):  handler runs → success → ack ✅
Message 6 (count=6):  handler throws again → same retry cycle...
```

### Why `!msg.fields.redelivered` matters

Without this guard, the same message would throw again on retry — and `createConsumer` would then permanently dead-letter it (nack without requeue). The guard simulates a **transient** failure (e.g. a momentary DB hiccup) that resolves itself on the second attempt.

```
Transient error (e.g. DB timeout):
  attempt 1 → throws → requeue → attempt 2 → succeeds ✅

Permanent error (e.g. malformed payload):
  attempt 1 → throws → requeue → attempt 2 → throws again → dead-lettered 🗑️
```

### `prefetch: 2` explained

```ts
{ prefetch: 2 }
```

The inventory service allows RabbitMQ to dispatch up to **2 unacknowledged messages** at a time. This means while one message is being processed (e.g. the 100ms simulated delay), another can already be in-flight — improving throughput without overloading the service.

Compare:
- `prefetch: 1` — strictly sequential, safer, slower
- `prefetch: 2` — two messages in-flight at once, faster, slightly more complex failure scenarios

---

## Full Flow Summary

```
POST /orders
     │
     ▼
order-service
  └── getRabbitMQChannel()          ← from shared/lib/rabbit.ts
  └── channel.publish('orders', 'order.created', payload)
          │
          ▼
    Exchange: orders (topic)
          │
          ├──▶ Queue: inventory.check
          │         │
          │         ▼
          │    inventory-service
          │      createConsumer<OrderCreatePayload>()   ← shared/lib/consumer.ts
          │        ├── message 1,2: ack ✅
          │        ├── message 3:   nack → requeue → retry → ack ✅
          │        └── on SIGTERM: cancel(consumerTag) → closeRabbitMQConnection()
          │
          └──▶ Queue: notification.sent
                    │
                    ▼
               notification-service
                 createConsumer<OrderCreatePayload | OrderDeletePayload>()
                   └── handles order.created and order.deleted routing keys
```
