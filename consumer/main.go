package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
)

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	broker := getenv("KAFKA_BROKER", "kafka:9092")
	topic := getenv("KAFKA_TOPIC", "test-topic")
	groupID := getenv("KAFKA_GROUP_ID", "test-group")

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       topic,
		GroupID:     groupID,
		StartOffset: kafka.LastOffset,
	})

	ctx := context.Background()
	for {
		msg, err := r.ReadMessage(ctx)
		if err != nil {
			log.Printf("❌ error reading message: %v, retrying in 2s...", err)
			time.Sleep(2 * time.Second)
			continue
		}
		log.Printf("📩 message | partition=%d offset=%d key=%s value=%s",
			msg.Partition, msg.Offset, string(msg.Key), string(msg.Value))
	}
}
