package kafka

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/IBM/sarama"

	"github.com/armitageee/kmaniac/internal/consume"
	"github.com/armitageee/kmaniac/internal/decode"
)

type FetchResult struct {
	Records []decode.Record
	Ranges  map[int32]consume.OffsetRange
}

func (s *Service) FetchRecent(ctx context.Context, topic string, limit int) (FetchResult, error) {
	partitions, err := s.browsePartitions(topic, nil)
	if err != nil {
		return FetchResult{}, err
	}
	per := perPartitionLimit(limit, len(partitions))
	ranges := make(map[int32]consume.OffsetRange, len(partitions))
	for _, p := range partitions {
		oldest, newest, err := s.watermarks(topic, p)
		if err != nil {
			return FetchResult{}, err
		}
		ranges[p] = consume.OffsetRange{Start: max(oldest, newest-per), End: newest}
	}
	return s.fetchRanges(ctx, topic, ranges)
}

func (s *Service) FetchEarliest(ctx context.Context, topic string, limit int) (FetchResult, error) {
	partitions, err := s.browsePartitions(topic, nil)
	if err != nil {
		return FetchResult{}, err
	}
	per := perPartitionLimit(limit, len(partitions))
	ranges := make(map[int32]consume.OffsetRange, len(partitions))
	for _, p := range partitions {
		oldest, newest, err := s.watermarks(topic, p)
		if err != nil {
			return FetchResult{}, err
		}
		ranges[p] = consume.OffsetRange{Start: oldest, End: min(newest, oldest+per)}
	}
	return s.fetchRanges(ctx, topic, ranges)
}

func (s *Service) FetchOlder(ctx context.Context, topic string, before map[int32]consume.OffsetRange, limit int) (FetchResult, error) {
	partitions, err := s.browsePartitions(topic, before)
	if err != nil {
		return FetchResult{}, err
	}
	per := perPartitionLimit(limit, len(partitions))
	ranges := make(map[int32]consume.OffsetRange, len(partitions))
	for _, p := range partitions {
		oldest, newest, err := s.watermarks(topic, p)
		if err != nil {
			return FetchResult{}, err
		}
		end := newest
		if r, ok := before[p]; ok {
			end = min(end, r.Start)
		}
		end = max(oldest, end)
		ranges[p] = consume.OffsetRange{Start: max(oldest, end-per), End: end}
	}
	return s.fetchRanges(ctx, topic, ranges)
}

func (s *Service) FetchNewer(ctx context.Context, topic string, after map[int32]consume.OffsetRange, limit int) (FetchResult, error) {
	partitions, err := s.browsePartitions(topic, after)
	if err != nil {
		return FetchResult{}, err
	}
	per := perPartitionLimit(limit, len(partitions))
	ranges := make(map[int32]consume.OffsetRange, len(partitions))
	for _, p := range partitions {
		oldest, newest, err := s.watermarks(topic, p)
		if err != nil {
			return FetchResult{}, err
		}
		start := oldest
		if r, ok := after[p]; ok {
			start = max(start, r.End)
		}
		start = min(start, newest)
		ranges[p] = consume.OffsetRange{Start: start, End: min(newest, start+per)}
	}
	return s.fetchRanges(ctx, topic, ranges)
}

func (s *Service) FetchAtOffset(ctx context.Context, topic string, partition *int32, offset int64, limit int) (FetchResult, error) {
	var partitions []int32
	if partition != nil {
		partitions = []int32{*partition}
	} else {
		var err error
		partitions, err = s.browsePartitions(topic, nil)
		if err != nil {
			return FetchResult{}, err
		}
	}
	per := perPartitionLimit(limit, len(partitions))
	ranges := make(map[int32]consume.OffsetRange, len(partitions))
	for _, p := range partitions {
		oldest, newest, err := s.watermarks(topic, p)
		if err != nil {
			return FetchResult{}, err
		}
		if offset >= newest {
			ranges[p] = consume.OffsetRange{Start: max(oldest, newest-per), End: newest}
			continue
		}
		start := max(oldest, offset-per/2)
		ranges[p] = consume.OffsetRange{Start: start, End: min(newest, start+per)}
	}
	return s.fetchRanges(ctx, topic, ranges)
}

func (s *Service) FetchFromTimestamp(ctx context.Context, topic string, ts time.Time, limit int) (FetchResult, error) {
	partitions, err := s.browsePartitions(topic, nil)
	if err != nil {
		return FetchResult{}, err
	}
	per := perPartitionLimit(limit, len(partitions))
	ranges := make(map[int32]consume.OffsetRange, len(partitions))
	for _, p := range partitions {
		_, newest, err := s.watermarks(topic, p)
		if err != nil {
			return FetchResult{}, err
		}
		start, err := s.client.Sarama().GetOffset(topic, p, ts.UnixMilli())
		if err != nil {
			return FetchResult{}, fmt.Errorf("resolve offset by timestamp for %s/%d: %w", topic, p, err)
		}
		if start < 0 || start >= newest {
			ranges[p] = consume.OffsetRange{Start: newest, End: newest}
			continue
		}
		ranges[p] = consume.OffsetRange{Start: start, End: min(newest, start+per)}
	}
	return s.fetchRanges(ctx, topic, ranges)
}

func (s *Service) browsePartitions(topic string, hint map[int32]consume.OffsetRange) ([]int32, error) {
	if len(hint) > 0 {
		partitions := make([]int32, 0, len(hint))
		for p := range hint {
			partitions = append(partitions, p)
		}
		sort.Slice(partitions, func(i, j int) bool { return partitions[i] < partitions[j] })
		return partitions, nil
	}
	partitions, err := s.client.Sarama().Partitions(topic)
	if err != nil {
		return nil, fmt.Errorf("list partitions for %s: %w", topic, err)
	}
	return partitions, nil
}

func (s *Service) watermarks(topic string, partition int32) (int64, int64, error) {
	oldest, err := s.client.Sarama().GetOffset(topic, partition, sarama.OffsetOldest)
	if err != nil {
		return 0, 0, fmt.Errorf("resolve oldest offset for %s/%d: %w", topic, partition, err)
	}
	newest, err := s.client.Sarama().GetOffset(topic, partition, sarama.OffsetNewest)
	if err != nil {
		return 0, 0, fmt.Errorf("resolve newest offset for %s/%d: %w", topic, partition, err)
	}
	return oldest, newest, nil
}

func (s *Service) fetchRanges(ctx context.Context, topic string, ranges map[int32]consume.OffsetRange) (FetchResult, error) {
	records, err := consume.FetchRange(ctx, s.consumer, topic, ranges)
	if err != nil {
		return FetchResult{}, err
	}
	return FetchResult{Records: records, Ranges: ranges}, nil
}

func perPartitionLimit(limit, partitions int) int64 {
	if partitions <= 0 || limit <= 0 {
		return 0
	}
	return max(1, (int64(limit)+int64(partitions)-1)/int64(partitions))
}
