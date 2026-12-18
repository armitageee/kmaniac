package kafka

import (
	"context"
	"fmt"
	"sync"

	"github.com/IBM/sarama"

	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/consume"
)

type Service struct {
	context  config.Context
	ctx      context.Context
	client   *Client
	admin    sarama.ClusterAdmin
	consumer sarama.Consumer
	cancel   context.CancelFunc

	closeOnce sync.Once
	closeErr  error
}

func NewService(ctx config.Context) (*Service, error) {
	client, err := Dial(ctx)
	if err != nil {
		return nil, err
	}
	admin, err := sarama.NewClusterAdminFromClient(client.Sarama())
	if err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("create cluster admin: %w", err)
	}
	consumer, err := sarama.NewConsumerFromClient(client.Sarama())
	if err != nil {
		_ = admin.Close()
		return nil, fmt.Errorf("create consumer: %w", err)
	}
	serviceCtx, cancel := context.WithCancel(context.Background())
	return &Service{
		context:  ctx,
		ctx:      serviceCtx,
		client:   client,
		admin:    admin,
		consumer: consumer,
		cancel:   cancel,
	}, nil
}

func (s *Service) StartStream(spec consume.Spec) (*consume.Stream, error) {
	if len(spec.Partitions) == 0 {
		partitions, err := s.client.Sarama().Partitions(spec.Topic)
		if err != nil {
			return nil, fmt.Errorf("list partitions for %s: %w", spec.Topic, err)
		}
		spec.Partitions = partitions
	}
	if spec.Kind == consume.StartRecent && spec.Tail > 0 && len(spec.Partitions) > 0 {
		count := int64(len(spec.Partitions))
		spec.Tail = max(1, (spec.Tail+count-1)/count)
	}
	return consume.Start(s.ctx, s.consumer, s.client.Sarama(), spec)
}

func (s *Service) Context() config.Context {
	return s.context
}

func (s *Service) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		consumerErr := s.consumer.Close()
		adminErr := s.admin.Close()
		if consumerErr != nil {
			s.closeErr = consumerErr
		} else {
			s.closeErr = adminErr
		}
	})
	return s.closeErr
}
