package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	app "github.com/temporalio/async-nexus-samples/stripe/internal"
)

func main() {
	if app.StripeAPIKey() == "" {
		slog.Error("STRIPE_API_KEY environment variable is required")
		os.Exit(1)
	}

	if len(os.Args) < 3 {
		fmt.Fprintf(os.Stderr, "Usage: %s <confirm|cancel> <payment_intent_id>\n", os.Args[0])
		os.Exit(1)
	}

	ctx := context.Background()
	sc := app.NewStripeClient()
	action := os.Args[1]
	piID := os.Args[2]

	switch action {
	case "confirm":
		if _, err := app.ConfirmPaymentIntent(ctx, sc, piID); err != nil {
			slog.Error("Failed to confirm PaymentIntent", "id", piID, "error", err)
			os.Exit(1)
		}
		slog.Info("PaymentIntent confirmed", "id", piID)
	case "cancel":
		if _, err := app.CancelPaymentIntent(ctx, sc, piID); err != nil {
			slog.Error("Failed to cancel PaymentIntent", "id", piID, "error", err)
			os.Exit(1)
		}
		slog.Info("PaymentIntent canceled", "id", piID)
	default:
		fmt.Fprintf(os.Stderr, "Unknown action %q, expected 'confirm' or 'cancel'\n", action)
		os.Exit(1)
	}
}
