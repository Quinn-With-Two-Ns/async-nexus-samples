package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"go.temporal.io/sdk/client"

	app "github.com/temporalio/async-nexus-samples/kafka/internal"
)

func main() {
	name := "World"
	if len(os.Args) > 1 {
		name = os.Args[1]
	}

	logger := slog.Default().With("component", "caller")

	c, err := client.Dial(client.Options{})
	if err != nil {
		slog.Error("Failed to create Temporal client", "error", err)
		os.Exit(1)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	logger.Info("Starting workflow", "name", name)

	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       "nexus-kafka-greet-" + name,
		TaskQueue:                app.TaskQueue,
		WorkflowExecutionTimeout: 5 * time.Minute,
	}, app.CallerWorkflow, name)
	if err != nil {
		logger.Error("Failed to start workflow", "error", err)
		os.Exit(1)
	}

	logger.Info("Workflow started", "workflowID", run.GetID(), "runID", run.GetRunID())
	logger.Info("Waiting for result...")

	var result app.GreetOutput
	if err := run.Get(ctx, &result); err != nil {
		logger.Error("Workflow failed", "error", err)
		os.Exit(1)
	}

	logger.Info("Result received", "greeting", result.Greeting)
}
