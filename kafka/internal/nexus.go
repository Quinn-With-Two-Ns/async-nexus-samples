package internal

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
)

// GreetOp is the Nexus operation reference used by both caller and handler.
var GreetOp = nexus.NewOperationReference[GreetInput, GreetOutput]("greet")

// greetOperation is the Nexus operation handler that publishes work to Kafka.
type greetOperation struct {
	nexus.UnimplementedOperation[GreetInput, GreetOutput]
}

func NewGreetOperation() nexus.Operation[GreetInput, GreetOutput] {
	return &greetOperation{}
}

func (o *greetOperation) Name() string { return "greet" }

func (o *greetOperation) Start(
	ctx context.Context,
	input GreetInput,
	opts nexus.StartOperationOptions,
) (nexus.HandlerStartOperationResult[GreetOutput], error) {
	// Extract the callback token from the Nexus request headers.
	callbackToken := opts.CallbackHeader.Get("Temporal-Callback-Token")
	if callbackToken == "" {
		return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "missing Temporal-Callback-Token")
	}

	slog.Info("Received greet operation, publishing to Kafka", "component", "nexus-handler", "name", input.Name)

	// Publish the work to Kafka. The consumer will process it and call
	// CompleteNexusOperation or FailNexusOperation.
	err := PublishToKafka(ctx, KafkaMessage{
		CallbackToken: callbackToken,
		Input:         input,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to publish to Kafka: %w", err)
	}

	// Return async with a unique operation token.
	return &nexus.HandlerStartOperationResultAsync{
		OperationToken: uuid.NewString(),
	}, nil
}

// NewGreetService creates the Nexus service with the greet operation.
func NewGreetService() *nexus.Service {
	svc := nexus.NewService(NexusService)
	_ = svc.Register(NewGreetOperation())
	return svc
}
