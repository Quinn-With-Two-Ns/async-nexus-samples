package internal

import (
	"context"
	"encoding/json"
	"os"

	"github.com/stripe/stripe-go/v82"
)

func StripeAPIKey() string {
	return os.Getenv("STRIPE_API_KEY")
}

func NewStripeClient() *stripe.Client {
	return stripe.NewClient(StripeAPIKey())
}

// StripeEvent represents a Stripe webhook event.
type StripeEvent struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	Data struct {
		Object json.RawMessage `json:"object"`
	} `json:"data"`
}

// StripePaymentIntent represents the relevant fields from a Stripe PaymentIntent.
type StripePaymentIntent struct {
	ID       string            `json:"id"`
	Status   string            `json:"status"`
	Metadata map[string]string `json:"metadata"`
}

// CreatePaymentIntent creates a Stripe PaymentIntent.
// The callback token is stored in metadata so the webhook handler can retrieve it.
func CreatePaymentIntent(ctx context.Context, sc *stripe.Client, amount int64, currency, callbackToken string) (*stripe.PaymentIntent, error) {
	return sc.V1PaymentIntents.Create(ctx, &stripe.PaymentIntentCreateParams{
		Amount:   stripe.Int64(amount),
		Currency: stripe.String(currency),
		Metadata: map[string]string{
			"nexus_callback_token": callbackToken,
		},
		AutomaticPaymentMethods: &stripe.PaymentIntentCreateAutomaticPaymentMethodsParams{
			Enabled:        stripe.Bool(true),
			AllowRedirects: stripe.String("never"),
		},
	})
}

// CancelPaymentIntent cancels a Stripe PaymentIntent.
func CancelPaymentIntent(ctx context.Context, sc *stripe.Client, paymentIntentID string) (*stripe.PaymentIntent, error) {
	return sc.V1PaymentIntents.Cancel(ctx, paymentIntentID, nil)
}

// ConfirmPaymentIntent confirms a Stripe PaymentIntent with a test payment method.
func ConfirmPaymentIntent(ctx context.Context, sc *stripe.Client, paymentIntentID string) (*stripe.PaymentIntent, error) {
	return sc.V1PaymentIntents.Confirm(ctx, paymentIntentID, &stripe.PaymentIntentConfirmParams{
		PaymentMethod: stripe.String("pm_card_visa"),
	})
}
