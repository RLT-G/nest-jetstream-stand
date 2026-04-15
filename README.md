# jetstream-consumer-stand

A demo stand for working with NATS JetStream in NestJS. Implements two messaging patterns on top of JetStream: fire-and-forget (publish) and request-response (request).

## Architecture

The application runs an HTTP server and a JetStream microservice within a single process.

```
HTTP :3000
  └── AppController
        ├── GET /value/publish/:id  →  NatsPublisherService.publish()
        └── GET /value/request/:id  →  NatsPublisherService.request()

JetStreamServer (CustomTransportStrategy)
  └── @MessagePattern
        ├── value.publish   →  handlePublishValue()
        └── value.request   →  handleRequestValue()  →  returns { id, title }
```

### NATS Streams

| Stream | Subjects | Purpose |
|--------|----------|---------|
| `stream` | `stream.>` | Incoming messages |
| `stream_reply` | `stream_reply.>` | Replies for request-response |

Both streams are created automatically on startup if they do not exist.

### Request-response pattern

```
Publisher                          JetStream                        Consumer
   │                                   │                               │
   │  1. create durable consumer       │                               │
   │     filter: stream_reply.<uuid>   │                               │
   │──────────────────────────────────>│                               │
   │                                   │                               │
   │  2. publish stream.value.request  │                               │
   │     header: replyTo=stream_reply.<uuid>                           │
   │──────────────────────────────────>│──────────────────────────────>│
   │                                   │                               │
   │                                   │  3. publish stream_reply.<uuid>
   │                                   │<──────────────────────────────│
   │                                   │                               │
   │  4. consume (max_messages: 1)     │                               │
   │<──────────────────────────────────│                               │
   │                                   │                               │
   │  5. delete durable consumer       │                               │
   │──────────────────────────────────>│                               │
```

## Project structure

```
src/
├── main.ts                          # Entry point, microservice registration
├── app.module.ts
├── app.controller.ts                # HTTP endpoints + @MessagePattern handlers
├── app.service.ts                   # Business logic, calls the publisher
├── types/
│   └── types.ts                     # IRequestValueResponse interface
└── jetstream/
    ├── jetstream.server.ts          # CustomTransportStrategy for JetStream
    └── jetstream.service.ts         # NatsPublisherService: publish + request
```

## Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `NATS_URL` | `nats://localhost:4224` | NATS server address |
| `PORT` | `3000` | HTTP port |

## Running

### Docker (recommended)

Starts the app and NATS together:

```bash
docker compose up --build
```

- App: `http://localhost:3000`
- NATS monitoring: `http://localhost:8224`

### Local

Start NATS with JetStream enabled:

```bash
docker compose up nats
# or manually: nats-server -js -p 4224
```

Then run the app:

```bash
npm install
npm run start:dev
```

> When running locally, `NATS_URL` defaults to `nats://localhost:4224`. Inside Docker the app connects to `nats://nats:4222` via the internal network.

## API

### Publish (fire-and-forget)

```
GET /value/publish/:id
```

Publishes a `{ id }` message to the `stream.value.publish` subject. Does not wait for a reply.

```bash
curl http://localhost:3000/value/publish/42
# { "status": "published", "id": "42" }
```

### Request (request-response)

```
GET /value/request/:id
```

Publishes a message with the `replyTo` header and waits for a reply (15 second timeout).

```bash
curl http://localhost:3000/value/request/42
# { "id": "42", "title": "Processed by JetStream consumer (request)" }
```

## Dependencies

- **NestJS 11** — framework
- **nats 2.x** — NATS client with JetStream support
