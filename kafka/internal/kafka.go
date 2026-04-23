package internal

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/segmentio/kafka-go"
)

// PublishToKafka writes a KafkaMessage to the configured topic.
func PublishToKafka(ctx context.Context, msg KafkaMessage) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	w := &kafka.Writer{
		Addr:                   kafka.TCP(KafkaBroker),
		Topic:                  KafkaTopic,
		AllowAutoTopicCreation: true,
	}
	defer w.Close()

	slog.Info("Publishing message", "component", "kafka-producer", "token", msg.CallbackToken[:16])
	return w.WriteMessages(ctx, kafka.Message{
		Key:   []byte(msg.CallbackToken),
		Value: data,
	})
}

// NewKafkaReader creates a Kafka reader for the operations topic.
func NewKafkaReader() *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{KafkaBroker},
		Topic:   KafkaTopic,
		GroupID: "nexus-kafka-consumer",
	})
}
