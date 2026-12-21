package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/IBM/sarama"
)

type Header struct {
	Key   string
	Value []byte
}

type OutboundMessage struct {
	Key     []byte
	Value   []byte
	Headers []Header
}

// Produce sends messages with a dedicated SyncProducer. A dedicated producer
// (instead of NewSyncProducerFromClient) keeps the shared client config
// untouched: a fixed partition requires Producer.Partitioner=ManualPartitioner,
// which must not leak into consumers of the same config.
func (s *Service) Produce(ctx context.Context, topic string, partition *int32, interval time.Duration, messages []OutboundMessage) (int, error) {
	if topic == "" {
		return 0, fmt.Errorf("topic is required")
	}
	if len(messages) == 0 {
		return 0, fmt.Errorf("no messages to produce")
	}
	cfg, err := NewSaramaConfig(s.context)
	if err != nil {
		return 0, err
	}
	cfg.Producer.Return.Errors = true
	cfg.Producer.Return.Successes = true
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	if partition != nil {
		cfg.Producer.Partitioner = sarama.NewManualPartitioner
	}
	producer, err := sarama.NewSyncProducer(s.context.Brokers, cfg)
	if err != nil {
		return 0, fmt.Errorf("create producer: %w", err)
	}
	defer func() { _ = producer.Close() }()
	producerCtx, _ := producer.(sarama.SyncProducerContext)

	sent := 0
	for i, message := range messages {
		if err := ctx.Err(); err != nil {
			return sent, fmt.Errorf("produce stopped after %d messages: %w", sent, err)
		}
		record := &sarama.ProducerMessage{Topic: topic}
		if partition != nil {
			record.Partition = *partition
		}
		if len(message.Key) > 0 {
			record.Key = sarama.ByteEncoder(message.Key)
		}
		record.Value = sarama.ByteEncoder(message.Value)
		for _, header := range message.Headers {
			record.Headers = append(record.Headers, sarama.RecordHeader{Key: []byte(header.Key), Value: header.Value})
		}
		var sendErr error
		if producerCtx != nil {
			_, _, sendErr = producerCtx.SendMessageContext(ctx, record)
		} else {
			_, _, sendErr = producer.SendMessage(record)
		}
		if sendErr != nil {
			return sent, fmt.Errorf("produce message %d: %w", i+1, sendErr)
		}
		sent++
		if interval > 0 && sent < len(messages) {
			timer := time.NewTimer(interval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return sent, fmt.Errorf("produce stopped after %d messages: %w", sent, ctx.Err())
			case <-timer.C:
			}
		}
	}
	return sent, nil
}
