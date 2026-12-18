package sr

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/armitageee/kmaniac/internal/config"
)

type Reference struct {
	Name    string `json:"name"`
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

type Schema struct {
	ID         int         `json:"id"`
	SchemaType string      `json:"schemaType"`
	Schema     string      `json:"schema"`
	References []Reference `json:"references"`
}

type SubjectSchema struct {
	Subject string `json:"subject"`
	Version int    `json:"version"`
	Schema
}

type Client struct {
	baseURL  string
	username string
	password string
	http     *http.Client
}

func NewClient(input config.SchemaRegistry) (*Client, error) {
	transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}}
	if input.TLS.CAFile != "" || input.TLS.CertFile != "" || input.TLS.InsecureSkipVerify {
		cfg, err := buildTLSConfig(input.TLS)
		if err != nil {
			return nil, err
		}
		transport.TLSClientConfig = cfg
	}
	password, err := input.Password()
	if err != nil {
		return nil, err
	}
	return &Client{
		baseURL:  strings.TrimRight(input.URL, "/"),
		username: input.Username,
		password: password,
		http:     &http.Client{Transport: transport, Timeout: 15 * time.Second},
	}, nil
}

func (c *Client) SchemaByID(ctx context.Context, id int) (*Schema, error) {
	var schema Schema
	if err := c.get(ctx, fmt.Sprintf("/schemas/ids/%d", id), &schema); err != nil {
		return nil, err
	}
	schema.ID = id
	return &schema, nil
}

func (c *Client) SubjectVersion(ctx context.Context, subject string, version int) (*SubjectSchema, error) {
	return c.subjectVersion(ctx, subject, fmt.Sprintf("%d", version))
}

func (c *Client) SubjectLatest(ctx context.Context, subject string) (*SubjectSchema, error) {
	return c.subjectVersion(ctx, subject, "latest")
}

func (c *Client) subjectVersion(ctx context.Context, subject, version string) (*SubjectSchema, error) {
	var schema SubjectSchema
	path := fmt.Sprintf("/subjects/%s/versions/%s", url.PathEscape(subject), version)
	if err := c.get(ctx, path, &schema); err != nil {
		return nil, err
	}
	return &schema, nil
}

func (c *Client) Subjects(ctx context.Context) ([]string, error) {
	var subjects []string
	if err := c.get(ctx, "/subjects", &subjects); err != nil {
		return nil, err
	}
	return subjects, nil
}

func (c *Client) get(ctx context.Context, path string, target any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return err
	}
	if c.username != "" || c.password != "" {
		req.SetBasicAuth(c.username, c.password)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("schema registry GET %s: %w", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("schema registry GET %s: HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if err := json.Unmarshal(body, target); err != nil {
		return fmt.Errorf("decode schema registry response: %w", err)
	}
	return nil
}

func buildTLSConfig(input config.TLS) (*tls.Config, error) {
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ServerName:         input.ServerName,
		InsecureSkipVerify: input.InsecureSkipVerify,
	}
	if input.CAFile != "" {
		pool, err := loadCertPool(input.CAFile)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = pool
	}
	if input.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(input.CertFile, input.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load schema registry client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}
