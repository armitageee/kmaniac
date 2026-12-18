package kafka

import (
	"crypto/sha256"
	"crypto/sha512"
	"hash"

	"github.com/xdg/scram"
)

type scramClient struct {
	*scram.Client
	*scram.ClientConversation
	scram.HashGeneratorFcn
}

func newSCRAMClient(sha512Enabled bool) *scramClient {
	if sha512Enabled {
		return &scramClient{HashGeneratorFcn: func() hash.Hash { return sha512.New() }}
	}
	return &scramClient{HashGeneratorFcn: func() hash.Hash { return sha256.New() }}
}

func (c *scramClient) Begin(username, password, authzID string) error {
	client, err := c.NewClient(username, password, authzID)
	if err != nil {
		return err
	}
	c.Client = client
	c.ClientConversation = client.NewConversation()
	return nil
}

func (c *scramClient) Step(challenge string) (string, error) {
	return c.ClientConversation.Step(challenge)
}

func (c *scramClient) Done() bool {
	return c.ClientConversation.Done()
}
