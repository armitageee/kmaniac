package kafka

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/IBM/sarama"
)

type TopicInfo struct {
	Name              string
	Partitions        int32
	ReplicationFactor int16
}

type TopicDetails struct {
	TopicInfo
	Configs []TopicConfig
}

type TopicConfig struct {
	Name      string
	Value     string
	Default   bool
	ReadOnly  bool
	Sensitive bool
	Source    string
}

type UpdateResult struct {
	PartitionsFrom int32
	PartitionsTo   int32
	ConfigChanges  map[string]string
}

func (s *Service) ListTopics(ctx context.Context) ([]TopicInfo, error) {
	details, err := s.admin.ListTopics()
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}
	topics := make([]TopicInfo, 0, len(details))
	for name, detail := range details {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		topics = append(topics, TopicInfo{
			Name:              name,
			Partitions:        detail.NumPartitions,
			ReplicationFactor: detail.ReplicationFactor,
		})
	}
	sort.Slice(topics, func(i, j int) bool { return topics[i].Name < topics[j].Name })
	return topics, nil
}

func (s *Service) DescribeTopic(ctx context.Context, name string) (TopicDetails, error) {
	var result TopicDetails
	metadata, err := s.admin.DescribeTopics([]string{name})
	if err != nil {
		return result, fmt.Errorf("describe topic %s: %w", name, err)
	}
	if len(metadata) == 0 {
		return result, fmt.Errorf("topic %s not found", name)
	}
	if metadata[0].Err != sarama.ErrNoError {
		return result, fmt.Errorf("describe topic %s: %w", name, metadata[0].Err)
	}
	result.Name = name
	result.Partitions = int32(len(metadata[0].Partitions))
	if len(metadata[0].Partitions) > 0 {
		result.ReplicationFactor = int16(len(metadata[0].Partitions[0].Replicas))
	}
	results, err := s.admin.DescribeConfigs([]*sarama.ConfigResource{{Type: sarama.TopicResource, Name: name}}, sarama.DescribeConfigsOptions{})
	if err != nil {
		return result, fmt.Errorf("describe topic configs %s: %w", name, err)
	}
	if len(results) == 0 {
		return result, fmt.Errorf("describe topic configs %s: empty response", name)
	}
	if results[0].ErrorCode != sarama.ErrNoError {
		return result, fmt.Errorf("describe topic configs %s: %w", name, results[0].ErrorCode)
	}
	for _, entry := range results[0].Configs {
		result.Configs = append(result.Configs, TopicConfig{
			Name:      entry.Name,
			Value:     entry.Value,
			Default:   entry.Default,
			ReadOnly:  entry.ReadOnly,
			Sensitive: entry.Sensitive,
			Source:    fmt.Sprint(entry.Source),
		})
	}
	sort.Slice(result.Configs, func(i, j int) bool { return result.Configs[i].Name < result.Configs[j].Name })
	return result, nil
}

func (s *Service) CreateTopic(ctx context.Context, info TopicInfo, configs map[string]string) error {
	if info.Name == "" || info.Partitions <= 0 || info.ReplicationFactor <= 0 {
		return fmt.Errorf("topic name, positive partitions and replication factor are required")
	}
	entries := make(map[string]*string, len(configs))
	for key, value := range configs {
		valueCopy := value
		entries[key] = &valueCopy
	}
	detail := &sarama.TopicDetail{
		NumPartitions:     info.Partitions,
		ReplicationFactor: info.ReplicationFactor,
		ConfigEntries:     entries,
	}
	if err := s.admin.CreateTopic(info.Name, detail, false); err != nil {
		return fmt.Errorf("create topic %s: %w", info.Name, err)
	}
	return s.wait(ctx, func() (bool, error) {
		described, err := s.DescribeTopic(ctx, info.Name)
		if err != nil {
			return false, nil
		}
		return described.Partitions >= info.Partitions, nil
	})
}

func (s *Service) UpdateTopic(ctx context.Context, current TopicDetails, partitions int32, changes map[string]string) (UpdateResult, error) {
	result := UpdateResult{
		PartitionsFrom: current.Partitions,
		PartitionsTo:   current.Partitions,
		ConfigChanges:  changes,
	}
	if partitions < current.Partitions {
		return result, fmt.Errorf("kafka cannot decrease topic partitions from %d to %d", current.Partitions, partitions)
	}
	if partitions > current.Partitions {
		if err := s.admin.CreatePartitions(current.Name, partitions, nil, false); err != nil {
			return result, fmt.Errorf("increase partitions for %s: %w", current.Name, err)
		}
		result.PartitionsTo = partitions
		if err := s.wait(ctx, func() (bool, error) {
			described, err := s.DescribeTopic(ctx, current.Name)
			if err != nil {
				return false, nil
			}
			return described.Partitions >= partitions, nil
		}); err != nil {
			return result, err
		}
	}
	if len(changes) > 0 {
		entries := make(map[string]sarama.IncrementalAlterConfigsEntry, len(changes))
		for key, value := range changes {
			valueCopy := value
			entries[key] = sarama.IncrementalAlterConfigsEntry{
				Operation: sarama.IncrementalAlterConfigsOperationSet,
				Value:     &valueCopy,
			}
		}
		if err := s.admin.IncrementalAlterConfig(sarama.TopicResource, current.Name, entries, false); err != nil {
			return result, fmt.Errorf("alter topic configs %s: %w", current.Name, err)
		}
		if err := s.wait(ctx, func() (bool, error) {
			described, err := s.DescribeTopic(ctx, current.Name)
			if err != nil {
				return false, nil
			}
			values := make(map[string]string, len(described.Configs))
			for _, entry := range described.Configs {
				values[entry.Name] = entry.Value
			}
			for key, want := range changes {
				if values[key] != want {
					return false, nil
				}
			}
			return true, nil
		}); err != nil {
			return result, err
		}
	}
	return result, nil
}

func (s *Service) DeleteTopic(ctx context.Context, name string) error {
	if err := s.admin.DeleteTopic(name); err != nil {
		return fmt.Errorf("delete topic %s: %w", name, err)
	}
	return s.wait(ctx, func() (bool, error) {
		metadata, err := s.admin.DescribeTopics([]string{name})
		if err != nil {
			return false, nil
		}
		return len(metadata) == 0 || metadata[0].Err == sarama.ErrUnknownTopicOrPartition, nil
	})
}

func (s *Service) wait(ctx context.Context, condition func() (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		ok, err := condition()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("kafka metadata did not converge: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}
