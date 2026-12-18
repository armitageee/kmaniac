package kafka

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/IBM/sarama"

	"github.com/armitageee/kmaniac/internal/config"
)

func TestBuildGSSAPIKeytab(t *testing.T) {
	t.Setenv("KRB5_CONFIG", "")
	dir := t.TempDir()
	krb5 := filepath.Join(dir, "krb5.conf")
	if err := os.WriteFile(krb5, []byte("[libdefaults]\n default_realm = CORP.EXAMPLE\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := BuildGSSAPIConfig(config.Auth{
		Type:      config.AuthKerberos,
		Principal: "client/COMPUTER@CORP.EXAMPLE",
		Keytab:    "/keys/client.keytab",
		Krb5Conf:  krb5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.AuthType != sarama.KRB5_KEYTAB_AUTH || got.Username != "client/COMPUTER" || got.Realm != "CORP.EXAMPLE" || got.ServiceName != "kafka" {
		t.Fatalf("unexpected GSSAPI config: %+v", got)
	}
}

func TestBuildGSSAPIPasswordAndRealmFromKrb5(t *testing.T) {
	t.Setenv("GSSAPI_TEST_PASSWORD", "s3cret")
	dir := t.TempDir()
	krb5 := filepath.Join(dir, "krb5.conf")
	if err := os.WriteFile(krb5, []byte("[libdefaults]\n default_realm = EXAMPLE.COM\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := BuildGSSAPIConfig(config.Auth{
		Type:        config.AuthKerberos,
		Username:    "client",
		PasswordEnv: "GSSAPI_TEST_PASSWORD",
		Krb5Conf:    krb5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.AuthType != sarama.KRB5_USER_AUTH || got.Password != "s3cret" || got.Realm != "EXAMPLE.COM" {
		t.Fatalf("unexpected GSSAPI config: %+v", got)
	}
}

func TestCCacheRejectsNonFileBackend(t *testing.T) {
	if _, err := ccachePath("KCM:"); err == nil {
		t.Fatal("expected non-file cache error")
	}
	if got, err := ccachePath("FILE:/tmp/krb5cc"); err != nil || got != "/tmp/krb5cc" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestNewSaramaConfigPlain(t *testing.T) {
	t.Setenv("PLAIN_TEST_PASSWORD", "pw")
	cfg, err := NewSaramaConfig(config.Context{
		Brokers: []string{"localhost:9092"},
		Auth: config.Auth{
			Type:        config.AuthPlain,
			Username:    "user",
			PasswordEnv: "PLAIN_TEST_PASSWORD",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Net.SASL.Enable || cfg.Net.SASL.Mechanism != sarama.SASLTypePlaintext || cfg.Net.SASL.Password != "pw" {
		t.Fatalf("unexpected SASL config")
	}
}
