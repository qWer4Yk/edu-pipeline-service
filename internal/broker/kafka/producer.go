// Package kafka provides a Kafka event publisher backed by segmentio/kafka-go.
package kafka

import (
	"context"
	"fmt"
	"sync"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// Producer publishes domain events to Kafka topics.
type Producer struct {
	brokers []string
	mu      sync.Mutex
	writers map[string]*kafkago.Writer
}

// NewProducer creates a Kafka producer pool keyed by topic.
func NewProducer(brokers []string) *Producer {
	return &Producer{
		brokers: brokers,
		writers: make(map[string]*kafkago.Writer),
	}
}

func (p *Producer) writerFor(topic string) *kafkago.Writer {
	p.mu.Lock()
	defer p.mu.Unlock()

	if w, ok := p.writers[topic]; ok {
		return w
	}

	w := &kafkago.Writer{
		Addr:         kafkago.TCP(p.brokers...),
		Topic:        topic,
		Balancer:     &kafkago.Hash{},
		RequiredAcks: kafkago.RequireAll,
		BatchTimeout: 10 * time.Millisecond,
	}
	p.writers[topic] = w
	return w
}

// Publish writes a single keyed message to the target Kafka topic.
func (p *Producer) Publish(ctx context.Context, topic, key string, payload []byte) error {
	if len(p.brokers) == 0 {
		return fmt.Errorf("kafka brokers are not configured")
	}
	w := p.writerFor(topic)
	return w.WriteMessages(ctx, kafkago.Message{
		Key:   []byte(key),
		Value: payload,
		Time:  time.Now().UTC(),
	})
}

// Close flushes and closes all open topic writers.
func (p *Producer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var firstErr error
	for topic, w := range p.writers {
		if err := w.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(p.writers, topic)
	}
	return firstErr
}

// NoopPublisher is used when Kafka is disabled in local/dev runs.
type NoopPublisher struct{}

// Publish is a no-op implementation of repository.Publisher.
func (NoopPublisher) Publish(context.Context, string, string, []byte) error { return nil }

// Close is a no-op implementation of repository.Publisher.
func (NoopPublisher) Close() error { return nil }
