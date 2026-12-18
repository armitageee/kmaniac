package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
)

const (
	AuthNone     = "none"
	AuthPlain    = "plain"
	AuthSCRAM    = "scram"
	AuthKerberos = "kerberos"
)

type Config struct {
	DefaultContext string             `toml:"default_context"`
	Contexts       map[string]Context `toml:"contexts"`
}

type Context struct {
	Brokers         []string                  `toml:"brokers"`
	ClientID        string                    `toml:"client_id"`
	Auth            Auth                      `toml:"auth"`
	TLS             TLS                       `toml:"tls"`
	SchemaRegistry  *SchemaRegistry           `toml:"schema_registry"`
	CustomDecoders  map[string]CommandDecoder `toml:"custom_decoders"`
	DecoderBindings map[string]DecoderBinding `toml:"decoder_bindings"`
}

type Auth struct {
	Type            string `toml:"type"`
	Username        string `toml:"username"`
	PasswordEnv     string `toml:"password_env"`
	PasswordFile    string `toml:"password_file"`
	Mechanism       string `toml:"mechanism"`
	Principal       string `toml:"principal"`
	Realm           string `toml:"realm"`
	ServiceName     string `toml:"service_name"`
	Keytab          string `toml:"keytab"`
	CCache          string `toml:"ccache"`
	Krb5Conf        string `toml:"krb5_conf"`
	DisablePAFXFAST bool   `toml:"disable_pafx_fast"`
}

type TLS struct {
	Enabled            bool   `toml:"enabled"`
	CAFile             string `toml:"ca_file"`
	CertFile           string `toml:"cert_file"`
	KeyFile            string `toml:"key_file"`
	ServerName         string `toml:"server_name"`
	InsecureSkipVerify bool   `toml:"insecure_skip_verify"`
}

type SchemaRegistry struct {
	URL          string `toml:"url"`
	Username     string `toml:"username"`
	PasswordEnv  string `toml:"password_env"`
	PasswordFile string `toml:"password_file"`
	TLS          TLS    `toml:"tls"`
}

type CommandDecoder struct {
	Command        []string `toml:"command"`
	TimeoutSeconds int      `toml:"timeout_seconds"`
}

type DecoderBinding struct {
	Key   string `toml:"key"`
	Value string `toml:"value"`
}

func DefaultPath() string {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "kmaniac.toml"
	}
	return filepath.Join(dir, "kmaniac", "config.toml")
}

func Load(path string) (*Config, error) {
	var cfg Config
	if _, err := toml.DecodeFile(path, &cfg); err != nil {
		return nil, fmt.Errorf("load config %s: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) Validate() error {
	if len(c.Contexts) == 0 {
		return errors.New("config has no contexts")
	}
	if c.DefaultContext != "" {
		if _, ok := c.Contexts[c.DefaultContext]; !ok {
			return fmt.Errorf("default_context %q is not defined", c.DefaultContext)
		}
	}
	for name, ctx := range c.Contexts {
		if err := ctx.Validate(); err != nil {
			return fmt.Errorf("context %q: %w", name, err)
		}
	}
	return nil
}

func (c *Context) Validate() error {
	if len(c.Brokers) == 0 {
		return errors.New("brokers is empty")
	}
	for _, broker := range c.Brokers {
		if strings.TrimSpace(broker) == "" {
			return errors.New("brokers contains an empty address")
		}
	}
	if c.Auth.Type == "" {
		c.Auth.Type = AuthNone
	}
	switch c.Auth.Type {
	case AuthNone:
	case AuthPlain, AuthSCRAM:
		if c.Auth.Username == "" {
			return errors.New("auth.username is required")
		}
		if c.Auth.PasswordEnv == "" && c.Auth.PasswordFile == "" {
			return errors.New("auth.password_env or auth.password_file is required")
		}
		if c.Auth.Type == AuthSCRAM {
			switch c.Auth.Mechanism {
			case "", "SCRAM-SHA-256", "SCRAM-SHA-512":
			default:
				return fmt.Errorf("unsupported SCRAM mechanism %q", c.Auth.Mechanism)
			}
		}
	case AuthKerberos:
		if c.Auth.Principal == "" && c.Auth.Username == "" && c.Auth.CCache == "" && os.Getenv("KRB5CCNAME") == "" {
			return errors.New("kerberos requires principal, username or a credentials cache")
		}
	default:
		return fmt.Errorf("unsupported auth.type %q", c.Auth.Type)
	}
	if (c.TLS.CertFile == "") != (c.TLS.KeyFile == "") {
		return errors.New("tls.cert_file and tls.key_file must be set together")
	}
	if c.SchemaRegistry != nil {
		if c.SchemaRegistry.URL == "" {
			return errors.New("schema_registry.url is required")
		}
		if (c.SchemaRegistry.TLS.CertFile == "") != (c.SchemaRegistry.TLS.KeyFile == "") {
			return errors.New("schema_registry.tls.cert_file and tls.key_file must be set together")
		}
	}
	for name, decoder := range c.CustomDecoders {
		if len(decoder.Command) == 0 || strings.TrimSpace(decoder.Command[0]) == "" {
			return fmt.Errorf("custom decoder %q has an empty command", name)
		}
		if decoder.TimeoutSeconds < 0 {
			return fmt.Errorf("custom decoder %q has a negative timeout", name)
		}
	}
	for topic, binding := range c.DecoderBindings {
		for _, decoderName := range []string{binding.Key, binding.Value} {
			if decoderName == "" || BuiltinDecoder(decoderName) {
				continue
			}
			if _, ok := c.CustomDecoders[decoderName]; !ok {
				return fmt.Errorf("decoder binding for topic %q references unknown decoder %q", topic, decoderName)
			}
		}
	}
	return nil
}

func BuiltinDecoder(name string) bool {
	switch name {
	case "auto", "raw", "json", "yaml", "xml", "base64", "hex":
		return true
	default:
		return false
	}
}

func (c *Config) Names() []string {
	names := make([]string, 0, len(c.Contexts))
	for name := range c.Contexts {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (c *Config) Context(name string) (Context, error) {
	if name == "" {
		name = c.DefaultContext
	}
	ctx, ok := c.Contexts[name]
	if !ok {
		return Context{}, fmt.Errorf("unknown context %q", name)
	}
	return ctx, nil
}

func (a Auth) Password() (string, error) {
	return ResolveSecret(a.PasswordEnv, a.PasswordFile)
}

func (s SchemaRegistry) Password() (string, error) {
	return ResolveSecret(s.PasswordEnv, s.PasswordFile)
}

func ResolveSecret(envName, fileName string) (string, error) {
	if fileName != "" {
		data, err := os.ReadFile(fileName)
		if err != nil {
			return "", fmt.Errorf("read secret file: %w", err)
		}
		return strings.TrimSpace(string(data)), nil
	}
	if envName != "" {
		value, ok := os.LookupEnv(envName)
		if !ok {
			return "", fmt.Errorf("environment variable %s is not set", envName)
		}
		return value, nil
	}
	return "", nil
}
