package quality

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaProducer publishes with franz-go, waiting for every in-sync replica to store the message.
type KafkaProducer struct{ cl *kgo.Client }

// NewKafkaProducer connects to the brokers. Close it when done.
func NewKafkaProducer(brokers []string) (*KafkaProducer, error) {
	if len(brokers) == 0 {
		return nil, errors.New("quality: no Kafka brokers")
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		return nil, err
	}
	return &KafkaProducer{cl: cl}, nil
}

// Publish implements Producer: it returns when the broker stored the message, or an error.
func (p *KafkaProducer) Publish(ctx context.Context, topic string, key, value []byte) error {
	return p.cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: key, Value: value}).FirstErr()
}

// Close releases the connection.
func (p *KafkaProducer) Close() { p.cl.Close() }
