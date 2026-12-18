package consume

import (
	"context"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

type fakeOffsets struct {
	offset int64
	oldest int64
	newest int64
	err    error
	called bool
	lastTs int64
}

func (f *fakeOffsets) GetOffset(topic string, partitionID int32, timestamp int64) (int64, error) {
	f.called = true
	f.lastTs = timestamp
	switch timestamp {
	case sarama.OffsetOldest:
		return f.oldest, f.err
	case sarama.OffsetNewest:
		return f.newest, f.err
	default:
		return f.offset, f.err
	}
}

func TestStartOffsetRecent(t *testing.T) {
	cases := []struct {
		name   string
		oldest int64
		newest int64
		tail   int64
		want   int64
	}{
		{"backfill from middle", 0, 1000, 167, 833},
		{"short topic reads from zero", 0, 100, 500, 0},
		{"empty topic", 0, 0, 500, 0},
		{"clamped to oldest after retention", 950, 1000, 500, 950},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resolver := &fakeOffsets{oldest: tc.oldest, newest: tc.newest}
			spec := Spec{Topic: "orders", Kind: StartRecent, Tail: tc.tail}
			got, err := startOffset(context.Background(), resolver, spec, 0)
			if err != nil || got != tc.want {
				t.Fatalf("startOffset = %d, err=%v; want %d", got, err, tc.want)
			}
		})
	}
}

func TestStartOffset(t *testing.T) {
	resolver := &fakeOffsets{offset: -1}
	spec := Spec{Topic: "orders", Kind: StartTimestamp, Timestamp: time.Unix(100, 0)}
	offset, err := startOffset(context.Background(), resolver, spec, 0)
	if err != nil || !resolver.called || offset != sarama.OffsetNewest {
		t.Fatalf("unexpected timestamp fallback: %d, %v", offset, err)
	}

	spec.Kind = StartEarliest
	offset, err = startOffset(context.Background(), resolver, spec, 0)
	if err != nil || offset != sarama.OffsetOldest {
		t.Fatalf("unexpected earliest offset: %d, %v", offset, err)
	}
}
