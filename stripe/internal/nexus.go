package internal

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stripe/stripe-go/v82"
)

// PaymentOp is the Nexus operation reference used by both caller and handler.
var PaymentOp = nexus.NewOperationReference[PaymentInput, PaymentOutput]("payment")

// paymentOperation is the Nexus operation handler that creates a Stripe PaymentIntent.
type paymentOperation struct {
	nexus.UnimplementedOperation[PaymentInput, PaymentOutput]
	sc *stripe.Client
}

func NewPaymentOperation(sc *stripe.Client) nexus.Operation[PaymentInput, PaymentOutput] {
	return &paymentOperation{sc: sc}
}

func (o *paymentOperation) Name() string { return "payment" }

func (o *paymentOperation) Cancel(
	ctx context.Context,
	token string,
	opts nexus.CancelOperationOptions,
) error {
	// token is the PaymentIntent ID (set as the operation token in Start).
	slog.Info("Cancelling PaymentIntent", "component", "nexus-handler", "paymentIntentID", token)
	_, err := CancelPaymentIntent(ctx, o.sc, token)
	return err
}

func (o *paymentOperation) Start(
	ctx context.Context,
	input PaymentInput,
	opts nexus.StartOperationOptions,
) (nexus.HandlerStartOperationResult[PaymentOutput], error) {
	callbackToken := opts.CallbackHeader.Get("Temporal-Callback-Token")
	if callbackToken == "" {
		return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "missing Temporal-Callback-Token")
	}

	slog.Info("Creating PaymentIntent", "component", "nexus-handler", "amount", input.Amount, "currency", input.Currency)

	pi, err := CreatePaymentIntent(ctx, o.sc, input.Amount, input.Currency, callbackToken)
	if err != nil {
		return nil, fmt.Errorf("failed to create PaymentIntent: %w", err)
	}

	slog.Info("PaymentIntent created", "component", "nexus-handler", "paymentIntentID", pi.ID)

	// Use the PaymentIntent ID as the operation token so Cancel can find it.
	return &nexus.HandlerStartOperationResultAsync{
		OperationToken: pi.ID,
	}, nil
}

// NewPaymentService creates the Nexus service with the payment operation.
func NewPaymentService(sc *stripe.Client) *nexus.Service {
	svc := nexus.NewService(NexusService)
	_ = svc.Register(NewPaymentOperation(sc))
	return svc
}
