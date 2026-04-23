package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strconv"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	app "github.com/temporalio/async-nexus-samples/stripe/internal"
)

func main() {
	amount := int64(2000) // $20.00
	currency := "usd"

	if len(os.Args) > 1 {
		if a, err := strconv.ParseInt(os.Args[1], 10, 64); err == nil {
			amount = a
		}
	}
	if len(os.Args) > 2 {
		currency = os.Args[2]
	}

	logger := slog.Default().With("component", "caller")

	c, err := client.Dial(client.Options{})
	if err != nil {
		slog.Error("Failed to create Temporal client", "error", err)
		os.Exit(1)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	input := app.PaymentInput{Amount: amount, Currency: currency}
	logger.Info("Starting payment workflow", "amount", amount, "currency", currency)

	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       "nexus-stripe-payment",
		TaskQueue:                app.TaskQueue,
		WorkflowExecutionTimeout: 10 * time.Minute,
	}, app.CallerWorkflow, input)
	if err != nil {
		logger.Error("Failed to start workflow", "error", err)
		os.Exit(1)
	}

	logger.Info("Workflow started", "workflowID", run.GetID(), "runID", run.GetRunID())
	logger.Info("Waiting for payment to complete (confirm or cancel the PaymentIntent to continue)...")

	var result app.PaymentOutput
	if err := run.Get(ctx, &result); err != nil {
		var nexusErr *temporal.NexusOperationError
		if errors.As(err, &nexusErr) {
			logger.Info("Payment was cancelled", "operation", nexusErr.Operation)
		} else {
			logger.Error("Workflow failed", "error", err)
			os.Exit(1)
		}
	} else {
		logger.Info("Payment completed", "paymentIntentID", result.PaymentIntentID, "status", result.Status)
	}
}
