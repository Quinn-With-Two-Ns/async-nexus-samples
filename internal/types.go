package internal

// GreetInput is the input for the Nexus operation.
type GreetInput struct {
	Name string `json:"name"`
}

// GreetOutput is the output from the Nexus operation.
type GreetOutput struct {
	Greeting string `json:"greeting"`
}

// KafkaMessage is the message published to Kafka by the Nexus handler
// and consumed by the Kafka consumer to complete the Nexus operation.
type KafkaMessage struct {
	CallbackToken string     `json:"callback_token"`
	Input         GreetInput `json:"input"`
}

const (
	KafkaTopic  = "nexus-operations"
	KafkaBroker = "localhost:9092"
	TaskQueue        = "nexus-kafka-sample"
	NexusEndpoint    = "nexus-kafka-ep"
	NexusService     = "greeting-service"
)
