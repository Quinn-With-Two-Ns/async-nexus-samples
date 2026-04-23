package internal

// PaymentInput is the input for the Nexus operation.
type PaymentInput struct {
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}

// PaymentOutput is the output from the Nexus operation.
type PaymentOutput struct {
	PaymentIntentID string `json:"payment_intent_id"`
	Status          string `json:"status"`
}

const (
	TaskQueue     = "nexus-stripe-sample"
	NexusEndpoint = "nexus-stripe-ep"
	NexusService  = "payment-service"
)
