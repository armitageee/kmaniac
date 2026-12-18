package decode

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/sr"
)

func TestRendererTypedNilSchemaRegistryDoesNotPanic(t *testing.T) {
	var registry *sr.Registry
	renderer := NewRenderer(registry, nil, nil)
	payload := []byte{0x00, 0x01, 0x05, 0xff, 0x10, 0x20, 0x7f}

	auto := renderer.Render(context.Background(), Input{Record: Record{Topic: "raw-bytes", Value: payload}, Part: Value, Format: FormatAuto})
	want := base64.StdEncoding.EncodeToString(payload)
	if auto.Err != nil || auto.Text != want {
		t.Fatalf("auto format = %+v, want base64 %q", auto, want)
	}

	explicit := renderer.Render(context.Background(), Input{Record: Record{Topic: "raw-bytes", Value: payload}, Part: Value, Format: FormatSchema})
	if explicit.Err == nil || !strings.Contains(explicit.Err.Error(), "schema registry is not configured") {
		t.Fatalf("schema format should report unconfigured registry, got %+v", explicit)
	}
}

func TestRendererAutoAndExplicitFormats(t *testing.T) {
	renderer := NewRenderer(nil, nil, nil)
	record := Record{Key: []byte(`{"id":1}`), Value: []byte(`{"id":1,"name":"kyoto"}`)}

	result := renderer.Render(context.Background(), Input{Record: record, Part: Value, Format: FormatAuto})
	if result.Err != nil || !strings.Contains(result.Text, `"name": "kyoto"`) {
		t.Fatalf("unexpected JSON result: %+v", result)
	}

	xmlResult := renderer.Render(context.Background(), Input{Record: Record{Value: []byte(`<root><id>1</id></root>`)}, Part: Value, Format: FormatXML})
	if xmlResult.Err != nil || !strings.Contains(xmlResult.Text, "\n  <id>1</id>") {
		t.Fatalf("unexpected XML result: %+v", xmlResult)
	}

	yamlResult := renderer.Render(context.Background(), Input{Record: Record{Value: []byte(`{"id":1,"items":["a","b"]}`)}, Part: Value, Format: FormatYAML})
	if yamlResult.Err != nil || !strings.Contains(yamlResult.Text, "items:") {
		t.Fatalf("unexpected YAML result: %+v", yamlResult)
	}

	binaryResult := renderer.Render(context.Background(), Input{Record: Record{Value: []byte{0, 1, 2}}, Part: Value, Format: FormatAuto})
	want := base64.StdEncoding.EncodeToString([]byte{0, 1, 2})
	if binaryResult.Text != want {
		t.Fatalf("got %q, want %q", binaryResult.Text, want)
	}
}

func TestRendererExternalDecoder(t *testing.T) {
	renderer := NewRenderer(nil, map[string]config.DecoderBinding{
		"orders": {Value: "upper"},
	}, map[string]config.CommandDecoder{
		"upper": {
			Command: []string{"/bin/sh", "-c", `cat >/dev/null; printf '{"text":"{\"decoded\":true}","language":"json"}'`},
		},
	})
	result := renderer.Render(context.Background(), Input{Record: Record{Topic: "orders", Value: []byte("value")}, Part: Value, Format: FormatAuto})
	if result.Err != nil || result.Text != `{"decoded":true}` {
		t.Fatalf("unexpected custom decoder result: %+v", result)
	}
}

func TestRendererExternalDecoderTimeout(t *testing.T) {
	renderer := NewRenderer(nil, map[string]config.DecoderBinding{
		"orders": {Value: "slow"},
	}, map[string]config.CommandDecoder{
		"slow": {Command: []string{"/bin/sh", "-c", "sleep 2"}, TimeoutSeconds: 1},
	})
	result := renderer.Render(context.Background(), Input{Record: Record{Topic: "orders", Value: []byte("value")}, Part: Value, Format: FormatAuto})
	if result.Err == nil || !strings.Contains(result.Err.Error(), "timed out") {
		t.Fatalf("expected timeout, got %+v", result)
	}
}
