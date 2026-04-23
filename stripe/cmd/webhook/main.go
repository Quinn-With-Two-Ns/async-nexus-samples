package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"

	"go.temporal.io/sdk/client"

	app "github.com/temporalio/async-nexus-samples/stripe/internal"
)

func main() {
	if app.StripeAPIKey() == "" {
		slog.Error("STRIPE_API_KEY environment variable is required")
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	logger := slog.Default().With("component", "webhook")

	c, err := client.Dial(client.Options{})
	if err != nil {
		slog.Error("Failed to create Temporal client", "error", err)
		os.Exit(1)
	}
	defer c.Close()

	addr := ":4242"
	if port := os.Getenv("PORT"); port != "" {
		addr = ":" + port
	}

	http.HandleFunc("/stripe/webhook", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "failed to read body", http.StatusBadRequest)
			return
		}

		var evt app.StripeEvent
		if err := json.Unmarshal(body, &evt); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}

		var pi app.StripePaymentIntent
		if err := json.Unmarshal(evt.Data.Object, &pi); err != nil {
			http.Error(w, "failed to unmarshal event data", http.StatusBadRequest)
			return
		}

		callbackToken := pi.Metadata["nexus_callback_token"]
		if callbackToken == "" {
			// Not one of ours — acknowledge and ignore.
			w.WriteHeader(http.StatusOK)
			return
		}

		logger.Info("Processing event", "eventID", evt.ID, "type", evt.Type, "paymentIntentID", pi.ID)

		switch evt.Type {
		case "payment_intent.succeeded":
			result := app.PaymentOutput{
				PaymentIntentID: pi.ID,
				Status:          pi.Status,
			}
			err = c.CompleteNexusOperation(ctx, callbackToken, result, client.CompleteNexusOperationOptions{
				ID: evt.ID,
			})
			if err != nil {
				logger.Error("Failed to complete Nexus operation", "error", err)
				http.Error(w, "internal error", http.StatusInternalServerError)
				return
			}
			logger.Info("CompleteNexusOperation delivered", "paymentIntentID", pi.ID)

		case "payment_intent.canceled":
			err = c.FailNexusOperation(ctx, callbackToken, fmt.Errorf("payment cancelled"), client.CompleteNexusOperationOptions{
				ID: evt.ID,
			})
			if err != nil {
				logger.Error("Failed to fail Nexus operation", "error", err)
				http.Error(w, "internal error", http.StatusInternalServerError)
				return
			}
			logger.Info("FailNexusOperation (cancelled) delivered", "paymentIntentID", pi.ID)

		default:
			// Unhandled event type — acknowledge.
		}

		w.WriteHeader(http.StatusOK)
	})

	server := &http.Server{Addr: addr}

	go func() {
		<-ctx.Done()
		server.Close()
	}()

	logger.Info("Listening for Stripe webhooks", "addr", addr, "path", "/stripe/webhook")
	if err := server.ListenAndServe(); err != http.ErrServerClosed {
		logger.Error("Server failed", "error", err)
		os.Exit(1)
	}
}
