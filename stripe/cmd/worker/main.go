package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strings"

	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	app "github.com/temporalio/async-nexus-samples/stripe/internal"
)

func main() {
	if app.StripeAPIKey() == "" {
		slog.Error("STRIPE_API_KEY environment variable is required")
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	logger := slog.Default().With("component", "worker")

	c, err := client.Dial(client.Options{})
	if err != nil {
		slog.Error("Failed to create Temporal client", "error", err)
		os.Exit(1)
	}
	defer c.Close()

	// Create the Nexus endpoint (idempotent).
	_, err = c.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: app.NexusEndpoint,
			Target: &nexuspb.EndpointTarget{
				Variant: &nexuspb.EndpointTarget_Worker_{
					Worker: &nexuspb.EndpointTarget_Worker{
						Namespace: "default",
						TaskQueue: app.TaskQueue,
					},
				},
			},
		},
	})
	if err != nil && !strings.Contains(err.Error(), "already registered") {
		slog.Error("Failed to create Nexus endpoint", "error", err)
		os.Exit(1)
	}
	logger.Info("Nexus endpoint registered", "endpoint", app.NexusEndpoint, "taskQueue", app.TaskQueue)

	sc := app.NewStripeClient()

	w := worker.New(c, app.TaskQueue, worker.Options{})
	w.RegisterWorkflow(app.CallerWorkflow)
	w.RegisterNexusService(app.NewPaymentService(sc))

	logger.Info("Starting worker", "taskQueue", app.TaskQueue)
	if err := w.Run(worker.InterruptCh()); err != nil {
		logger.Error("Worker failed", "error", err)
		os.Exit(1)
	}
}
