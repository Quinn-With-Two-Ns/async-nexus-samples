# Nexus + Kafka E2E Sample

This sample demonstrates the Temporal SDK's `CompleteNexusOperation` and `FailNexusOperation` APIs by integrating Nexus with Apache Kafka.

## Flow

```
┌────────────────┐       ┌──────────────────┐       ┌─────────────┐       ┌────────────────┐
│ CallerWorkflow │──────>│  Nexus Handler   │──────>│    Kafka     │──────>│ Kafka Consumer │
│                │       │                  │       │    Topic     │       │                │
│  Waits for     │       │ Extracts callback│       │              │       │ Simulates work │
│  Nexus result  │       │ token, publishes │       │              │       │ (random delay) │
│                │<──────│ to Kafka         │       │              │       │                │
│  Gets result   │       └──────────────────┘       └─────────────┘       │ On success:    │
│  or failure    │                                                         │ CompleteNexus  │
└────────────────┘                                                         │ Operation()    │
                           callback delivers result                        │                │
                       <─────────────────────────────────────────────────── │ On failure:    │
                                                                           │ FailNexus      │
                                                                           │ Operation()    │
                                                                           └────────────────┘
```

## Prerequisites

- [Go 1.23+](https://golang.org/dl/)
- [Docker & Docker Compose](https://docs.docker.com/get-docker/)
- [Temporal CLI](https://docs.temporal.io/cli) (`temporal server start-dev`)

## Setup

### 1. Start Kafka

```bash
docker-compose up -d
```

### 2. Start Temporal

```bash
temporal server start-dev
```

### 3. Start the Worker (Terminal 1)

The worker hosts the Nexus handler and the caller workflow.

```bash
go run ./cmd/worker
```

### 4. Start the Kafka Consumer (Terminal 2)

The consumer reads from Kafka and calls `CompleteNexusOperation` or `FailNexusOperation`.

```bash
go run ./cmd/consumer
```

### 5. Run the Caller (Terminal 3)

The caller starts a workflow that invokes the Nexus operation.

```bash
go run ./cmd/caller
# Or with a custom name:
go run ./cmd/caller Alice
```

## What to Expect

- **Worker** logs: Nexus endpoint registration, incoming operation requests, Kafka publish.
- **Consumer** logs: Message received, processing delay, success/failure decision, `CompleteNexusOperation`/`FailNexusOperation` call.
- **Caller** logs: Workflow started, result received (or failure).

The consumer has a ~30% chance of simulating a processing failure and a ~15% chance of simulating a crash (process exit). Run the caller multiple times to see all paths.

## Reliability: What Happens When the Consumer Crashes?

The consumer uses **manual offset commits** (`FetchMessage` + `CommitMessages`) instead of auto-commit (`ReadMessage`). This implements **at-least-once delivery**:

1. Consumer fetches a message from Kafka (offset **not** committed)
2. Consumer processes the message
3. Consumer calls `CompleteNexusOperation` or `FailNexusOperation`
4. Only after successful delivery, the offset is committed

**If the consumer crashes at step 2 or 3**, the offset was never committed. When you restart the consumer, Kafka redelivers the same message and it gets reprocessed.

**Idempotency**: The consumer derives a deterministic callback ID from the callback token (`sha256(token)[:8]`). If the same message is reprocessed, `CompleteNexusOperation` is called with the same ID, making it idempotent on the Temporal server side.

To see this in action: run the caller, watch the consumer log a "CRASH!" message, then restart the consumer — it will pick up and reprocess the unacknowledged message.

## Project Structure

```
nexus-kafka-sample/
├── docker-compose.yml          # Kafka + Zookeeper
├── cmd/
│   ├── worker/main.go          # Temporal worker + Nexus handler
│   ├── consumer/main.go        # Kafka consumer + CompleteNexusOperation/FailNexusOperation
│   └── caller/main.go          # Starts the caller workflow
└── internal/
    ├── types.go                # Shared types and constants
    ├── kafka.go                # Kafka producer/reader helpers
    ├── nexus.go                # Nexus operation handler
    └── workflow.go             # Caller workflow
```

## Key APIs Demonstrated

- **`client.CompleteNexusOperation(ctx, callbackToken, result, opts)`** — Completes an async Nexus operation with a success result.
- **`client.FailNexusOperation(ctx, callbackToken, failure, opts)`** — Fails an async Nexus operation with an error.

Both APIs use the callback token from `nexus.StartOperationOptions.CallbackHeader.Get("Temporal-Callback-Token")` to route the completion back to the correct Nexus caller.

## Cleanup

```bash
docker-compose down
```
