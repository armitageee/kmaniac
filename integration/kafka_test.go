//go:build integration

package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/IBM/sarama"

	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/consume"
	"github.com/armitageee/kmaniac/internal/kafka"
)

func TestProbe(t *testing.T) {
	client, err := kafka.Dial(config.Context{Brokers: []string{"localhost:19092"}, ClientID: "kmaniac-probe"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	result, err := client.Probe()
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Brokers) == 0 || result.Topics < 0 {
		t.Fatalf("unexpected probe result: %+v", result)
	}
}

func TestKafkaBrowseWindows(t *testing.T) {
	ctx := config.Context{Brokers: []string{"localhost:19092"}, ClientID: "kmaniac-browse"}
	service, err := kafka.NewService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()

	name := fmt.Sprintf("kmaniac-browse-%d", time.Now().UnixNano())
	if err := service.CreateTopic(context.Background(), kafka.TopicInfo{Name: name, Partitions: 3, ReplicationFactor: 1}, nil); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = service.DeleteTopic(context.Background(), name) }()

	producerConfig := sarama.NewConfig()
	producerConfig.Producer.Return.Successes = true
	producerConfig.Producer.Partitioner = sarama.NewManualPartitioner
	producerConfig.Producer.Idempotent = true
	producerConfig.Producer.RequiredAcks = sarama.WaitForAll
	producerConfig.Net.MaxOpenRequests = 1
	producer, err := sarama.NewSyncProducer([]string{"localhost:19092"}, producerConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	probeClient, err := kafka.Dial(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probeClient.Close() }()

	baseTime := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
	perPartition := make(map[int32]int64)
	for p := int32(0); p < 3; p++ {
		for offset := int64(0); offset < 10; offset++ {
			msg := &sarama.ProducerMessage{
				Topic:     name,
				Partition: p,
				Key:       sarama.StringEncoder(fmt.Sprintf("p%d-%d", p, offset)),
				Value:     sarama.StringEncoder(fmt.Sprintf(`{"p":%d,"o":%d}`, p, offset)),
				Timestamp: baseTime.Add(time.Duration(int(p)*10+int(offset)) * time.Second),
			}
			if _, _, err := producer.SendMessage(msg); err != nil {
				t.Fatal(err)
			}
		}
		perPartition[p], err = probeClient.Sarama().GetOffset(name, p, sarama.OffsetNewest)
		if err != nil {
			t.Fatal(err)
		}
	}

	recent, err := service.FetchRecent(context.Background(), name, 15)
	if err != nil {
		t.Fatal(err)
	}
	if len(recent.Records) != 15 {
		t.Fatalf("recent records = %d, want 15", len(recent.Records))
	}
	for p := int32(0); p < 3; p++ {
		r := recent.Ranges[p]
		if r.End != perPartition[p] || r.End-r.Start != 5 {
			t.Fatalf("recent range[%d] = %+v, want [%d,%d)", p, r, perPartition[p]-5, perPartition[p])
		}
	}

	older, err := service.FetchOlder(context.Background(), name, recent.Ranges, 15)
	if err != nil {
		t.Fatal(err)
	}
	if len(older.Records) != 15 {
		t.Fatalf("older records = %d, want 15", len(older.Records))
	}
	seen := make(map[string]bool)
	for _, rec := range recent.Records {
		seen[string(rec.Key)] = true
	}
	for _, rec := range older.Records {
		if seen[string(rec.Key)] {
			t.Fatalf("duplicate record across pages: %s", string(rec.Key))
		}
		if rec.Offset >= recent.Ranges[rec.Partition].Start {
			t.Fatalf("older record %d/%d is not before %d", rec.Partition, rec.Offset, recent.Ranges[rec.Partition].Start)
		}
	}

	partition := int32(1)
	atOffset, err := service.FetchAtOffset(context.Background(), name, &partition, 4, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(atOffset.Records) != 4 || atOffset.Records[0].Partition != 1 {
		t.Fatalf("unexpected atOffset result: %+v", atOffset.Records)
	}
	found := false
	for _, rec := range atOffset.Records {
		if rec.Offset == 4 {
			found = true
		}
	}
	if !found {
		t.Fatal("offset 4 not found in atOffset window")
	}

	cutoff := baseTime.Add(25 * time.Second)
	fromTs, err := service.FetchFromTimestamp(context.Background(), name, cutoff, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(fromTs.Records) != 5 {
		t.Fatalf("fromTs records = %d, want 5 (timestamps >= base+25s)", len(fromTs.Records))
	}
	for _, rec := range fromTs.Records {
		if rec.Timestamp.Before(cutoff) {
			t.Fatalf("record %s at %s is before cutoff %s", string(rec.Key), rec.Timestamp, cutoff)
		}
	}
}

func TestKafkaCRUDAndLiveRead(t *testing.T) {
	ctx := config.Context{Brokers: []string{"localhost:19092"}, ClientID: "kmaniac-integration"}
	service, err := kafka.NewService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()

	name := fmt.Sprintf("kmaniac-it-%d", time.Now().UnixNano())
	topic := kafka.TopicInfo{Name: name, Partitions: 1, ReplicationFactor: 1}
	if err := service.CreateTopic(context.Background(), topic, map[string]string{"retention.ms": "60000"}); err != nil {
		t.Fatal(err)
	}
	details, err := service.DescribeTopic(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	if details.Partitions != 1 {
		t.Fatalf("partitions = %d", details.Partitions)
	}
	if _, err := service.UpdateTopic(context.Background(), details, 2, map[string]string{"retention.ms": "120000"}); err != nil {
		t.Fatal(err)
	}

	producerConfig := sarama.NewConfig()
	producerConfig.Producer.Return.Successes = true
	producer, err := sarama.NewSyncProducer([]string{"localhost:19092"}, producerConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	for i := 0; i < 2; i++ {
		if _, _, err := producer.SendMessage(&sarama.ProducerMessage{Topic: name, Key: sarama.StringEncoder(fmt.Sprintf("key-%d", i)), Value: sarama.StringEncoder(fmt.Sprintf(`{"n":%d}`, i))}); err != nil {
			t.Fatal(err)
		}
	}

	stream, err := service.StartStream(consume.Spec{Topic: name, Kind: consume.StartEarliest})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	seen := 0
	timeout := time.After(15 * time.Second)
	for seen < 2 {
		select {
		case record, ok := <-stream.Messages:
			if !ok {
				t.Fatal("stream closed before both messages arrived")
			}
			if record.Topic == name {
				seen++
			}
		case err := <-stream.Errors:
			t.Fatal(err)
		case <-timeout:
			t.Fatalf("timed out with %d messages", seen)
		}
	}
	stream.Close()

	if err := service.DeleteTopic(context.Background(), name); err != nil {
		t.Fatal(err)
	}
}

func TestKafkaProduceAndACLs(t *testing.T) {
	ctx := config.Context{Brokers: []string{"localhost:19092"}, ClientID: "kmaniac-produce"}
	service, err := kafka.NewService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()

	name := fmt.Sprintf("kmaniac-produce-%d", time.Now().UnixNano())
	topic := kafka.TopicInfo{Name: name, Partitions: 3, ReplicationFactor: 1}
	if err := service.CreateTopic(context.Background(), topic, nil); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = service.DeleteTopic(context.Background(), name) }()

	partition := int32(1)
	messages := []kafka.OutboundMessage{
		{Key: []byte("key-1"), Value: []byte(`{"n":1}`), Headers: []kafka.Header{{Key: "origin", Value: []byte("kmaniac")}}},
		{Key: []byte("key-2"), Value: []byte(`{"n":2}`), Headers: []kafka.Header{{Key: "origin", Value: []byte("kmaniac")}}},
	}
	sent, err := service.Produce(context.Background(), name, &partition, 0, messages)
	if err != nil {
		t.Fatal(err)
	}
	if sent != 2 {
		t.Fatalf("sent = %d, want 2", sent)
	}

	recent, err := service.FetchRecent(context.Background(), name, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(recent.Records) != 2 {
		t.Fatalf("records = %d, want 2", len(recent.Records))
	}
	for _, record := range recent.Records {
		if record.Partition != 1 {
			t.Fatalf("record landed in partition %d, want 1 (manual)", record.Partition)
		}
		if string(record.Headers["origin"]) != "kmaniac" {
			t.Fatalf("header origin = %q", record.Headers["origin"])
		}
	}

	// Brokers without an authorizer answer DescribeAcls with an error; the
	// service must surface it instead of panicking, and return a sorted list
	// when an authorizer is present.
	acls, err := service.ListACLs(context.Background())
	if err != nil {
		t.Logf("ListACLs returned expected error on cluster without authorizer: %v", err)
		return
	}
	t.Logf("ListACLs returned %d ACLs", len(acls))
	for i := 1; i < len(acls); i++ {
		if acls[i-1].ResourceType > acls[i].ResourceType ||
			(acls[i-1].ResourceType == acls[i].ResourceType && acls[i-1].ResourceName > acls[i].ResourceName) {
			t.Fatalf("ACLs not sorted: %+v before %+v", acls[i-1], acls[i])
		}
	}
}
