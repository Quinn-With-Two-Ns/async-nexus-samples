# Nexus Stripe Payment Sample

Demonstrates using [Temporal Nexus](https://docs.temporal.io/nexus) to orchestrate a Stripe payment as an asynchronous Nexus operation. A caller workflow initiates a Stripe PaymentIntent via a Nexus operation, and a webhook server receives Stripe events to complete or fail the operation using the Nexus callback mechanism.

## Architecture

```
┌────────┐         ┌────────────────┐         ┌────────┐
│ Caller │──Nexus──▶ Payment Handler │──HTTP──▶│ Stripe │
│Workflow│         │  (Start/Cancel) │         │  API   │
└────────┘         └────────────────┘         └───┬────┘
     ▲                                            │
     │              ┌─────────┐                   │
     └──callback────│ Webhook │◀──webhook POST────┘
                    └─────────┘
```

**Caller Workflow** (`cmd/caller`) — Starts a workflow that invokes the `payment` Nexus operation and waits for the result.

**Worker** (`cmd/worker`) — Hosts the caller workflow and the Nexus `payment` operation handler. On `Start`, it creates a Stripe PaymentIntent (storing the Nexus callback token in PI metadata). On `Cancel`, it cancels the PaymentIntent. Returns an async result so the operation stays open until the webhook delivers the outcome.

**Webhook Server** (`cmd/webhook`) — Receives Stripe webhook events for `payment_intent.succeeded` and `payment_intent.canceled`. When an event contains a `nexus_callback_token` in metadata, it calls `CompleteNexusOperation` or `FailNexusOperation` on the Temporal client to deliver the result back to the waiting workflow.

## Prerequisites

- Go 1.23+
- A running Temporal server (e.g. `temporal server start-dev`)
- A Stripe API key (test mode recommended)
- [Stripe CLI](https://docs.stripe.com/stripe-cli#install) (`brew install stripe/stripe-cli/stripe` on macOS)

## Running

### 1. Set environment variables

```bash
export STRIPE_API_KEY=sk_test_XXX
```


### 2. Start the worker

```bash
go run ./stripe/cmd/worker
```

### 3. Start the webhook server

```bash
go run ./stripe/cmd/webhook
```

For local development, use the [Stripe CLI](https://docs.stripe.com/stripe-cli) to forward webhooks:

```bash
stripe listen --forward-to localhost:4242/stripe/webhook
```

### 4. Run the caller

```bash
# Default: $20.00 USD
go run ./stripe/cmd/caller

# Custom amount (in cents) and currency
go run ./stripe/cmd/caller 5000 eur
```

The caller will block until the PaymentIntent is confirmed or canceled.

### 5. Confirm or cancel the PaymentIntent

Once the caller prints the PaymentIntent ID (e.g. `pi_xxx`), use the helper command:

```bash
# Confirm (triggers payment_intent.succeeded)
go run ./stripe/cmd/confirm confirm pi_xxx

# Cancel (triggers payment_intent.canceled)
go run ./stripe/cmd/confirm cancel pi_xxx
```

The webhook server will receive the Stripe event and deliver the outcome back to the waiting workflow.
