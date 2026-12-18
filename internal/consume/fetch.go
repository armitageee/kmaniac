package consume

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/IBM/sarama"

	"github.com/armitageee/kmaniac/internal/decode"
)

type OffsetRange struct {
	Start int64
	End   int64
}

func FetchRange(ctx context.Context, consumer sarama.Consumer, topic string, ranges map[int32]OffsetRange) ([]decode.Record, error) {
	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		opened   []sarama.PartitionConsumer
		records  []decode.Record
		firstErr error
	)
	for partition, r := range ranges {
		if r.End <= r.Start {
			continue
		}
		pc, err := consumer.ConsumePartition(topic, partition, r.Start)
		if err != nil {
			cancel()
			for _, openedPC := range opened {
				_ = openedPC.Close()
			}
			wg.Wait()
			return nil, fmt.Errorf("consume %s/%d: %w", topic, partition, err)
		}
		opened = append(opened, pc)
		wg.Add(1)
		go func(end int64, pc sarama.PartitionConsumer) {
			defer wg.Done()
			defer func() { _ = pc.Close() }()
			for {
				select {
				case <-fetchCtx.Done():
					return
				case msg, ok := <-pc.Messages():
					if !ok {
						return
					}
					if msg.Offset >= end {
						return
					}
					mu.Lock()
					records = append(records, decode.Record{
						Topic:     msg.Topic,
						Partition: msg.Partition,
						Offset:    msg.Offset,
						Timestamp: msg.Timestamp,
						Key:       msg.Key,
						Value:     msg.Value,
						Headers:   headers(msg.Headers),
					})
					mu.Unlock()
					if msg.Offset+1 >= end {
						return
					}
				case consumerErr, ok := <-pc.Errors():
					if !ok {
						return
					}
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("consume %s/%d: %w", consumerErr.Topic, consumerErr.Partition, consumerErr.Err)
					}
					mu.Unlock()
					return
				}
			}
		}(r.End, pc)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sort.Slice(records, func(i, j int) bool {
		if !records[i].Timestamp.Equal(records[j].Timestamp) {
			return records[i].Timestamp.Before(records[j].Timestamp)
		}
		if records[i].Partition != records[j].Partition {
			return records[i].Partition < records[j].Partition
		}
		return records[i].Offset < records[j].Offset
	})
	return records, nil
}
