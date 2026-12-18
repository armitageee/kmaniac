package sr

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/hamba/avro/v2"

	"github.com/armitageee/kmaniac/internal/config"
)

func TestRegistryDecodesAvroJSONAndProtobuf(t *testing.T) {
	avroSchema := `{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"amount","type":"double"}]}`
	parsedAvro, err := avro.Parse(avroSchema)
	if err != nil {
		t.Fatal(err)
	}
	avroPayload, err := avro.Marshal(parsedAvro, map[string]any{"id": "A-1", "amount": 12.5})
	if err != nil {
		t.Fatal(err)
	}
	schemas := map[string]any{
		"/schemas/ids/1": map[string]any{"schemaType": "AVRO", "schema": avroSchema},
		"/schemas/ids/2": map[string]any{"schemaType": "JSON", "schema": `{"type":"object"}`},
		"/schemas/ids/3": map[string]any{"schemaType": "PROTOBUF", "schema": `syntax = "proto3"; message Order { string id = 1; int32 amount = 2; }`},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		response, ok := schemas[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(response)
	}))
	defer server.Close()

	registry := NewRegistry(mustClient(t, server.URL))
	avroResult, err := registry.Decode(context.Background(), frame(1, avroPayload))
	if err != nil || !strings.Contains(avroResult.Text, `"id": "A-1"`) {
		t.Fatalf("unexpected Avro result: %+v, %v", avroResult, err)
	}

	jsonResult, err := registry.Decode(context.Background(), frame(2, []byte(`{"id":2}`)))
	if err != nil || !strings.Contains(jsonResult.Text, `"id": 2`) {
		t.Fatalf("unexpected JSON result: %+v, %v", jsonResult, err)
	}

	protoBody := []byte{0, 0x0a, 0x03, 'k', 'y', 'o', 0x10, 0x07}
	protoResult, err := registry.Decode(context.Background(), frame(3, protoBody))
	if err != nil {
		t.Fatalf("unexpected Protobuf error: %v", err)
	}
	var protoValue map[string]any
	if err := json.Unmarshal([]byte(protoResult.Text), &protoValue); err != nil {
		t.Fatal(err)
	}
	if protoValue["id"] != "kyo" || protoValue["amount"] != float64(7) {
		t.Fatalf("unexpected Protobuf value: %+v", protoValue)
	}
}

func TestRegistryDecodesProtobufReferences(t *testing.T) {
	root := `syntax = "proto3"; import "other.proto"; message Root { Other other = 1; }`
	other := `syntax = "proto3"; message Other { string value = 1; }`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/schemas/ids/4":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"schemaType": "PROTOBUF",
				"schema":     root,
				"references": []map[string]any{{"name": "other.proto", "subject": "other", "version": 1}},
			})
		case "/subjects/other/versions/1":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 5, "schemaType": "PROTOBUF", "schema": other})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	registry := NewRegistry(mustClient(t, server.URL))
	protoBody := []byte{0, 0x0a, 0x03, 0x0a, 0x01, 'x'}
	result, err := registry.Decode(context.Background(), frame(4, protoBody))
	if err != nil {
		t.Fatalf("unexpected referenced Protobuf error: %v", err)
	}
	var value map[string]any
	if err := json.Unmarshal([]byte(result.Text), &value); err != nil {
		t.Fatal(err)
	}
	nested, ok := value["other"].(map[string]any)
	if !ok || nested["value"] != "x" {
		t.Fatalf("unexpected referenced Protobuf value: %+v", value)
	}
}

func mustClient(t *testing.T, url string) *Client {
	t.Helper()
	client, err := NewClient(config.SchemaRegistry{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func frame(id int, body []byte) []byte {
	result := make([]byte, 5, 5+len(body))
	result[0] = 0
	binary.BigEndian.PutUint32(result[1:5], uint32(id))
	return append(result, body...)
}
