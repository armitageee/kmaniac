package consume

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"

	"github.com/armitageee/kmaniac/internal/decode"
)

type StartKind string

const (
	StartRecent    StartKind = "recent"
	StartLatest    StartKind = "latest"
	StartEarliest  StartKind = "earliest"
	StartTimestamp StartKind = "timestamp"
	StartOffset    StartKind = "offset"
)

type Spec struct {
	Topic      string
	Partitions []int32
	Kind       StartKind
	Timestamp  time.Time
	Offset     int64
	Tail       int64
	Offsets    map[int32]int64
}

type Stream struct {
	Messages <-chan decode.Record
	Errors   <-chan error
	Done     <-chan struct{}

	partitions []sarama.PartitionConsumer
	cancel     context.CancelFunc
	mu         sync.Mutex
	closed     atomic.Bool
}

type OffsetResolver interface {
	GetOffset(topic string, partitionID int32, timestamp int64) (int64, error)
}

func Start(ctx context.Context, consumer sarama.Consumer, offsets OffsetResolver, spec Spec) (*Stream, error) {
	if spec.Topic == "" || len(spec.Partitions) == 0 {
		return nil, fmt.Errorf("topic and at least one partition are required")
	}
	if spec.Kind == "" {
		spec.Kind = StartLatest
	}
	streamCtx, cancel := context.WithCancel(ctx)
	messages := make(chan decode.Record, 256)
	errorsChannel := make(chan error, 64)
	var partitions []sarama.PartitionConsumer
	for _, partition := range spec.Partitions {
		offset, ok := spec.Offsets[partition]
		if !ok {
			var err error
			offset, err = startOffset(streamCtx, offsets, spec, partition)
			if err != nil {
				closePartitions(partitions)
				cancel()
				return nil, err
			}
		}
		partitionConsumer, err := consumer.ConsumePartition(spec.Topic, partition, offset)
		if err != nil {
			closePartitions(partitions)
			cancel()
			return nil, fmt.Errorf("consume %s/%d: %w", spec.Topic, partition, err)
		}
		partitions = append(partitions, partitionConsumer)
	}

	var wg sync.WaitGroup
	for _, partitionConsumer := range partitions {
		wg.Add(1)
		go func(pc sarama.PartitionConsumer) {
			defer wg.Done()
			defer func() { _ = pc.Close() }()
			for {
				select {
				case <-streamCtx.Done():
					return
				case message, ok := <-pc.Messages():
					if !ok {
						return
					}
					record := decode.Record{
						Topic:     message.Topic,
						Partition: message.Partition,
						Offset:    message.Offset,
						Timestamp: message.Timestamp,
						Key:       message.Key,
						Value:     message.Value,
						Headers:   headers(message.Headers),
					}
					select {
					case messages <- record:
					case <-streamCtx.Done():
						return
					}
				case consumerErr, ok := <-pc.Errors():
					if !ok {
						return
					}
					select {
					case errorsChannel <- fmt.Errorf("consume %s/%d: %w", consumerErr.Topic, consumerErr.Partition, consumerErr.Err):
					case <-streamCtx.Done():
						return
					}
				}
			}
		}(partitionConsumer)
	}
	go func() {
		wg.Wait()
		close(messages)
		close(errorsChannel)
	}()

	return &Stream{
		Messages:   messages,
		Errors:     errorsChannel,
		Done:       waitGroupDone(&wg),
		partitions: partitions,
		cancel:     cancel,
	}, nil
}

func (s *Stream) Pause() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return
	}
	for _, partition := range s.partitions {
		partition.Pause()
	}
}

func (s *Stream) Resume() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return
	}
	for _, partition := range s.partitions {
		partition.Resume()
	}
}

func (s *Stream) Close() {
	if s.closed.CompareAndSwap(false, true) {
		s.cancel()
	}
}

func (s *Stream) Wait() {
	<-s.Done
}

func startOffset(ctx context.Context, offsets OffsetResolver, spec Spec, partition int32) (int64, error) {
	switch spec.Kind {
	case StartRecent:
		newest, err := offsets.GetOffset(spec.Topic, partition, sarama.OffsetNewest)
		if err != nil {
			return 0, fmt.Errorf("resolve newest offset for %s/%d: %w", spec.Topic, partition, err)
		}
		start := max(0, newest-spec.Tail)
		oldest, err := offsets.GetOffset(spec.Topic, partition, sarama.OffsetOldest)
		if err != nil {
			return 0, fmt.Errorf("resolve oldest offset for %s/%d: %w", spec.Topic, partition, err)
		}
		return max(start, oldest), nil
	case StartLatest:
		return sarama.OffsetNewest, nil
	case StartEarliest:
		return sarama.OffsetOldest, nil
	case StartOffset:
		return spec.Offset, nil
	case StartTimestamp:
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		offset, err := offsets.GetOffset(spec.Topic, partition, spec.Timestamp.UnixMilli())
		if err != nil {
			return 0, fmt.Errorf("resolve offset by timestamp for %s/%d: %w", spec.Topic, partition, err)
		}
		if offset < 0 {
			return sarama.OffsetNewest, nil
		}
		return offset, nil
	default:
		return 0, fmt.Errorf("unsupported start kind %q", spec.Kind)
	}
}

func closePartitions(partitions []sarama.PartitionConsumer) {
	for _, partition := range partitions {
		_ = partition.Close()
	}
}

func headers(input []*sarama.RecordHeader) map[string][]byte {
	if len(input) == 0 {
		return nil
	}
	result := make(map[string][]byte, len(input))
	for _, header := range input {
		if header != nil {
			result[string(header.Key)] = header.Value
		}
	}
	return result
}

func waitGroupDone(wg *sync.WaitGroup) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	return done
}
