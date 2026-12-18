package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"time"

	"github.com/IBM/sarama"

	"github.com/armitageee/kmaniac/internal/config"
)

func NewSaramaConfig(ctx config.Context) (*sarama.Config, error) {
	cfg := sarama.NewConfig()
	cfg.ClientID = ctx.ClientID
	if cfg.ClientID == "" {
		cfg.ClientID = "kmaniac"
	}
	cfg.Metadata.AllowAutoTopicCreation = false
	cfg.Consumer.Return.Errors = true
	cfg.Consumer.MaxWaitTime = 250 * time.Millisecond
	cfg.Admin.Timeout = 20 * time.Second
	cfg.Net.ReadTimeout = 20 * time.Second
	cfg.Net.WriteTimeout = 20 * time.Second
	cfg.Metadata.Timeout = 20 * time.Second

	if ctx.TLS.Enabled || ctx.TLS.CAFile != "" || ctx.TLS.CertFile != "" || ctx.TLS.InsecureSkipVerify {
		tlsConfig, err := BuildTLSConfig(ctx.TLS)
		if err != nil {
			return nil, err
		}
		cfg.Net.TLS.Enable = true
		cfg.Net.TLS.Config = tlsConfig
	}

	if err := applyAuth(cfg, ctx.Auth); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate sarama config: %w", err)
	}
	return cfg, nil
}

func BuildTLSConfig(input config.TLS) (*tls.Config, error) {
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ServerName:         input.ServerName,
		InsecureSkipVerify: input.InsecureSkipVerify,
	}
	if input.CAFile != "" {
		pemData, err := os.ReadFile(input.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemData) {
			return nil, fmt.Errorf("CA file %s contains no certificates", input.CAFile)
		}
		cfg.RootCAs = pool
	}
	if input.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(input.CertFile, input.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func applyAuth(cfg *sarama.Config, auth config.Auth) error {
	switch auth.Type {
	case "", config.AuthNone:
		return nil
	case config.AuthPlain, config.AuthSCRAM:
		password, err := auth.Password()
		if err != nil {
			return err
		}
		cfg.Net.SASL.Enable = true
		cfg.Net.SASL.User = auth.Username
		cfg.Net.SASL.Password = password
		if auth.Type == config.AuthPlain {
			cfg.Net.SASL.Mechanism = sarama.SASLTypePlaintext
			return nil
		}
		mechanism := auth.Mechanism
		if mechanism == "" {
			mechanism = "SCRAM-SHA-512"
		}
		switch mechanism {
		case "SCRAM-SHA-256":
			cfg.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
			cfg.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return newSCRAMClient(false)
			}
		case "SCRAM-SHA-512":
			cfg.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
			cfg.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return newSCRAMClient(true)
			}
		default:
			return fmt.Errorf("unsupported SCRAM mechanism %q", mechanism)
		}
		return nil
	case config.AuthKerberos:
		gssapi, err := BuildGSSAPIConfig(auth)
		if err != nil {
			return err
		}
		cfg.Net.SASL.Enable = true
		cfg.Net.SASL.Mechanism = sarama.SASLTypeGSSAPI
		cfg.Net.SASL.GSSAPI = gssapi
		return nil
	default:
		return fmt.Errorf("unsupported auth type %q", auth.Type)
	}
}
