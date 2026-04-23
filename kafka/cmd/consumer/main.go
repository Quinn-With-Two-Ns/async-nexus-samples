package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"time"

	"go.temporal.io/sdk/client"

	app "github.com/temporalio/async-nexus-samples/kafka/internal"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	logger := slog.Default().With("component", "consumer")

	// Create Temporal client for completing Nexus operations.
	c, err := client.Dial(client.Options{})
	if err != nil {
		slog.Error("Failed to create Temporal client", "error", err)
		os.Exit(1)
	}
	defer c.Close()

	reader := app.NewKafkaReader()
	defer reader.Close()

	logger.Info("Listening on Kafka topic", "topic", app.KafkaTopic)
	logger.Info("Using FetchMessage + manual commit (at-least-once delivery)")

	for {
		// FetchMessage does NOT auto-commit the offset. We commit manually
		// after successfully delivering the Nexus completion. If the consumer
		// crashes before committing, Kafka will redeliver the message.
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				logger.Info("Shutting down")
				return
			}
			logger.Error("Error fetching message", "error", err)
			continue
		}

		var kafkaMsg app.KafkaMessage
		if err := json.Unmarshal(msg.Value, &kafkaMsg); err != nil {
			logger.Error("Failed to unmarshal message", "error", err)
			// Commit bad messages so we don't get stuck.
			_ = reader.CommitMessages(ctx, msg)
			continue
		}

		logger.Info("Received message", "name", kafkaMsg.Input.Name, "token", kafkaMsg.CallbackToken[:16])

		// Simulate processing with a random delay (500ms - 2s).
		delay := time.Duration(500+rand.Intn(1500)) * time.Millisecond
		logger.Info("Processing", "delay", delay)
		time.Sleep(delay)

		// // Simulate consumer crash mid-processing (~15% chance).
		// // The offset was NOT committed, so when the consumer restarts
		// // Kafka will redeliver this message.
		if rand.Float64() < 0.05 {
			logger.Error("CRASH! Simulating consumer death mid-processing.")
			logger.Error("Offset NOT committed — restart the consumer to see redelivery.")
			os.Exit(1)
		}

		// Derive a deterministic callback ID from the token so that if this
		// message is reprocessed (after a crash/restart), the second
		// CompleteNexusOperation call is idempotent.
		callbackID := deterministicID(kafkaMsg.CallbackToken)

		// Simulate random processing failure (~30% chance).
		if rand.Float64() < 0.1 {
			failErr := fmt.Errorf("simulated processing failure for %q", kafkaMsg.Input.Name)
			logger.Error("Processing failure", "error", failErr)

			err = c.FailNexusOperation(ctx, kafkaMsg.CallbackToken, failErr, client.CompleteNexusOperationOptions{
				ID: callbackID,
			})
			if err != nil {
				logger.Error("Failed to call FailNexusOperation", "error", err)
				continue
			}
			logger.Info("FailNexusOperation delivered successfully")

			if err := reader.CommitMessages(ctx, msg); err != nil {
				logger.Error("Failed to commit offset", "error", err)
			}
			continue
		}

		// Success path: produce the greeting.
		result := app.GreetOutput{
			Greeting: fmt.Sprintf("Hello, %s! (processed via Kafka)", kafkaMsg.Input.Name),
		}
		logger.Info("Processing succeeded", "greeting", result.Greeting)

		err = c.CompleteNexusOperation(ctx, kafkaMsg.CallbackToken, result, client.CompleteNexusOperationOptions{
			ID: callbackID,
		})
		if err != nil {
			logger.Error("Failed to call CompleteNexusOperation", "error", err)
			continue
		}
		logger.Info("CompleteNexusOperation delivered successfully")

		if err := reader.CommitMessages(ctx, msg); err != nil {
			logger.Error("Failed to commit offset", "error", err)
		}
	}
}

// deterministicID derives a stable callback execution ID from the callback token.
// This ensures that reprocessing the same Kafka message (after a crash) results
// in an idempotent CompleteNexusOperation/FailNexusOperation call.
func deterministicID(callbackToken string) string {
	h := sha256.Sum256([]byte(callbackToken))
	return fmt.Sprintf("kafka-cb-%x", h[:8])
}
