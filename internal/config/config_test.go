package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadValidConfig(t *testing.T) {
	t.Setenv("KMANIAC_TEST_PASSWORD", "secret")
	path := writeConfig(t, `
default_context = "local"
[contexts.local]
brokers = ["localhost:9092"]
[contexts.local.auth]
type = "plain"
username = "app"
password_env = "KMANIAC_TEST_PASSWORD"
[contexts.local.custom_decoders.upper]
command = ["/bin/cat"]
timeout_seconds = 2
[contexts.local.decoder_bindings.orders]
value = "upper"
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := cfg.Context("")
	if err != nil {
		t.Fatal(err)
	}
	password, err := ctx.Auth.Password()
	if err != nil {
		t.Fatal(err)
	}
	if password != "secret" {
		t.Fatalf("unexpected password")
	}
	if got := cfg.Names(); len(got) != 1 || got[0] != "local" {
		t.Fatalf("unexpected context names: %v", got)
	}
}

func TestValidateRejectsUnknownDecoder(t *testing.T) {
	ctx := Context{
		Brokers: []string{"localhost:9092"},
		DecoderBindings: map[string]DecoderBinding{
			"orders": {Value: "missing"},
		},
	}
	if err := ctx.Validate(); err == nil {
		t.Fatal("expected unknown decoder error")
	}
}

func TestValidateRequiresSecretReference(t *testing.T) {
	ctx := Context{
		Brokers: []string{"localhost:9092"},
		Auth:    Auth{Type: AuthSCRAM, Username: "app"},
	}
	if err := ctx.Validate(); err == nil {
		t.Fatal("expected secret reference error")
	}
}

func TestResolveSecretFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(path, []byte("value\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := ResolveSecret("", path)
	if err != nil {
		t.Fatal(err)
	}
	if got != "value" {
		t.Fatalf("got %q", got)
	}
}

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
