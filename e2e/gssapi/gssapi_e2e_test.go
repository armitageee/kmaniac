//go:build gssapi_e2e

package gssapi

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/kafka"
)

func TestSaramaGSSAPI(t *testing.T) {
	if os.Getenv("GSSAPI_E2E") != "1" {
		t.Skip("set GSSAPI_E2E=1 and run through e2e/gssapi/docker-compose.yml")
	}
	krb5Conf := os.Getenv("KRB5_CONFIG")
	cases := map[string]config.Auth{
		"keytab": {
			Type:            config.AuthKerberos,
			Principal:       "kmaniac/ci@EXAMPLE.TEST",
			Keytab:          os.Getenv("KMANIAC_E2E_KEYTAB"),
			Krb5Conf:        krb5Conf,
			DisablePAFXFAST: true,
		},
		"password": {
			Type:            config.AuthKerberos,
			Principal:       "alice",
			PasswordEnv:     "KMANIAC_E2E_PASSWORD",
			Krb5Conf:        krb5Conf,
			DisablePAFXFAST: true,
		},
	}
	t.Setenv("KMANIAC_E2E_PASSWORD", "alicepw")

	for name, auth := range cases {
		t.Run(name, func(t *testing.T) {
			service, err := kafka.NewService(config.Context{
				Brokers: []string{os.Getenv("KAFKA_BOOTSTRAP")},
				Auth:    auth,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer service.Close()
			name := fmt.Sprintf("kmaniac-gssapi-%d", time.Now().UnixNano())
			if err := service.CreateTopic(context.Background(), kafka.TopicInfo{Name: name, Partitions: 1, ReplicationFactor: 1}, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := service.DescribeTopic(context.Background(), name); err != nil {
				t.Fatal(err)
			}
			if err := service.DeleteTopic(context.Background(), name); err != nil {
				t.Fatal(err)
			}
		})
	}
}
