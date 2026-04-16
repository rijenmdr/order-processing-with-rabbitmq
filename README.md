# Order Processing

This repository currently contains a working order service and RabbitMQ infrastructure for an event-driven order-processing flow. The repository layout already includes `inventory-service` and `notification-service`, but those services are scaffolds only at the moment and do not contain runnable implementations yet.

## Current Architecture

- `order-service`: Express API written in TypeScript.
- `rabbitmq`: Message broker started through Docker Compose.
- `inventory-service`: Placeholder directory.
- `notification-service`: Placeholder directory.

The current flow is:

1. A client sends `POST /orders` to the order service.
2. The order service generates an order ID and timestamp.
3. The service publishes the order payload to the RabbitMQ queue `order.created`.
4. The same service also consumes messages from `order.created` and logs them for demonstration purposes.

## Repository Structure

```text
.
├── docker-compose.yml
├── inventory-service/
├── notification-service/
└── order-service/
		├── src/
		│   ├── app.ts
		│   ├── rabbit.ts
		│   └── server.ts
		├── nodemon.json
		├── package.json
		└── tsconfig.json
```

## Prerequisites

- Node.js 20+ recommended
- npm
- Docker and Docker Compose

## Configuration

The order service reads these environment variables:

- `PORT`: HTTP port for the Express server. Defaults to `3000`.
- `RABBITMQ_URL`: RabbitMQ connection string. Defaults to `amqp://localhost`.

You can provide them through your shell or an `.env` file inside `order-service/` because the server loads environment variables with `dotenv/config`.

Example:

```env
PORT=3000
RABBITMQ_URL=amqp://localhost
```

## Running RabbitMQ

Start RabbitMQ from the repository root:

```bash
docker compose up -d rabbitmq
```

This starts:

- AMQP on `localhost:5672`
- RabbitMQ Management UI on `http://localhost:15672`

Default credentials:

- username: `guest`
- password: `guest`

Stop the broker with:

```bash
docker compose down
```

## Running the Order Service

Install dependencies:

```bash
cd order-service
npm install
```

Run in development mode:

```bash
npm run dev
```

Run a production-style build:

```bash
npm run build
npm start
```

When startup succeeds, the service:

- connects to RabbitMQ
- asserts the `order.created` queue as durable
- starts a consumer for that queue
- listens for HTTP requests on the configured port

## API

### `GET /`

Health-style root endpoint.

Response:

```json
{
	"message": "Order service is running"
}
```

### `GET /health`

Readiness endpoint.

Response:

```json
{
	"status": "ok"
}
```

### `POST /orders`

Creates an order event and publishes it to RabbitMQ.

Request body:

- Any JSON object is currently accepted.
- There is no schema validation yet.

Example request:

```bash
curl -X POST http://localhost:3000/orders \
	-H "Content-Type: application/json" \
	-d '{"customerId":"cust-123","items":[{"sku":"sku-1","quantity":2}],"total":49.99}'
```

Example response:

```json
{
	"message": "Order created",
	"order": {
		"id": "generated-uuid",
		"customerId": "cust-123",
		"items": [
			{
				"sku": "sku-1",
				"quantity": 2
			}
		],
		"total": 49.99,
		"createdAt": "2026-04-16T12:00:00.000Z"
	}
}
```

If publishing fails, the API returns:

```json
{
	"message": "Failed to create order"
}
```

## Messaging Behavior

The order service uses a single shared RabbitMQ channel per process.

- Queue name: `order.created`
- Queue durability: enabled
- Published messages: persistent
- Consumer acknowledgements: manual (`ack` after logging)

At the moment, the consumer only logs the received message. This is useful for confirming that event publication works end to end, but it is not yet a full multi-service workflow.

## Current Limitations

- No database or persistent order storage
- No request validation
- No test suite in the repository yet
- `inventory-service` and `notification-service` do not have implementations yet
- The order service currently consumes its own `order.created` events for demonstration

## Useful Commands

From the repository root:

```bash
docker compose up -d rabbitmq
docker compose down
```

From `order-service/`:

```bash
npm run dev
npm run build
npm start
```
