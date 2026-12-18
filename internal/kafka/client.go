package kafka

import (
	"fmt"
	"sort"
	"sync"

	"github.com/IBM/sarama"

	"github.com/armitageee/kmaniac/internal/config"
)

type Client struct {
	context config.Context
	sarama  sarama.Client

	closeOnce sync.Once
	closeErr  error
}

type ProbeResult struct {
	Context  string
	Brokers  []string
	Topics   int
	ClientID string
}

func Dial(ctx config.Context) (*Client, error) {
	cfg, err := NewSaramaConfig(ctx)
	if err != nil {
		return nil, err
	}
	client, err := sarama.NewClient(ctx.Brokers, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect to %v: %w", ctx.Brokers, err)
	}
	return &Client{context: ctx, sarama: client}, nil
}

func (c *Client) Probe() (ProbeResult, error) {
	if err := c.sarama.RefreshMetadata(); err != nil {
		return ProbeResult{}, fmt.Errorf("refresh metadata: %w", err)
	}
	topics, err := c.sarama.Topics()
	if err != nil {
		return ProbeResult{}, fmt.Errorf("list topics: %w", err)
	}
	var brokers []string
	for _, broker := range c.sarama.Brokers() {
		brokers = append(brokers, broker.Addr())
	}
	sort.Strings(brokers)
	return ProbeResult{
		Context:  c.context.ClientID,
		Brokers:  brokers,
		Topics:   len(topics),
		ClientID: c.sarama.Config().ClientID,
	}, nil
}

func (c *Client) Sarama() sarama.Client {
	return c.sarama
}

func (c *Client) Context() config.Context {
	return c.context
}

func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.closeErr = c.sarama.Close()
	})
	return c.closeErr
}
