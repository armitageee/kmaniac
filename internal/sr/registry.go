package sr

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/bufbuild/protocompile"
	"github.com/hamba/avro/v2"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

type Result struct {
	Text       string
	Language   string
	SchemaID   int
	SchemaType string
}

type Registry struct {
	client *Client

	mu      sync.Mutex
	schemas map[int]*Schema

	compileMu sync.Mutex
	proto     map[int]protoreflect.FileDescriptor
}

func NewRegistry(client *Client) *Registry {
	return &Registry{
		client:  client,
		schemas: make(map[int]*Schema),
		proto:   make(map[int]protoreflect.FileDescriptor),
	}
}

func IsWireFormat(payload []byte) bool {
	return len(payload) >= 5 && payload[0] == 0
}

func Unframe(payload []byte) (int, []byte, error) {
	if !IsWireFormat(payload) {
		return 0, nil, fmt.Errorf("not a Confluent wire-format payload")
	}
	return int(binary.BigEndian.Uint32(payload[1:5])), payload[5:], nil
}

var errNotConfigured = fmt.Errorf("schema registry is not configured")

func (r *Registry) Decode(ctx context.Context, payload []byte) (Result, error) {
	if r == nil || r.client == nil {
		return Result{}, errNotConfigured
	}
	id, body, err := Unframe(payload)
	if err != nil {
		return Result{}, err
	}
	schema, err := r.schema(ctx, id)
	if err != nil {
		return Result{}, err
	}
	result := Result{SchemaID: id, SchemaType: schema.SchemaType}
	switch strings.ToUpper(schema.SchemaType) {
	case "", "AVRO":
		result.Language = "json"
		result.Text, err = decodeAvro(schema.Schema, body)
	case "JSON":
		result.Language = "json"
		result.Text, err = prettyJSON(body)
	case "PROTOBUF":
		result.Language = "json"
		result.Text, err = r.decodeProtobuf(ctx, id, body)
	default:
		return result, fmt.Errorf("unsupported schema type %q (id %d)", schema.SchemaType, id)
	}
	if err != nil {
		return result, fmt.Errorf("decode schema %d (%s): %w", id, result.SchemaType, err)
	}
	return result, nil
}

func (r *Registry) Subjects(ctx context.Context) ([]string, error) {
	if r == nil || r.client == nil {
		return nil, errNotConfigured
	}
	return r.client.Subjects(ctx)
}

func (r *Registry) SubjectVersion(ctx context.Context, subject string, version int) (*SubjectSchema, error) {
	if r == nil || r.client == nil {
		return nil, errNotConfigured
	}
	return r.client.SubjectVersion(ctx, subject, version)
}

func (r *Registry) SubjectLatest(ctx context.Context, subject string) (*SubjectSchema, error) {
	if r == nil || r.client == nil {
		return nil, errNotConfigured
	}
	return r.client.SubjectLatest(ctx, subject)
}

func (r *Registry) schema(ctx context.Context, id int) (*Schema, error) {
	r.mu.Lock()
	if schema, ok := r.schemas[id]; ok {
		r.mu.Unlock()
		return schema, nil
	}
	r.mu.Unlock()

	schema, err := r.client.SchemaByID(ctx, id)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.schemas[id] = schema
	r.mu.Unlock()
	return schema, nil
}

func decodeAvro(schema string, payload []byte) (string, error) {
	parsed, err := avro.Parse(schema)
	if err != nil {
		return "", err
	}
	var value any
	if err := avro.Unmarshal(parsed, payload, &value); err != nil {
		return "", err
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func prettyJSON(payload []byte) (string, error) {
	var out bytes.Buffer
	if err := json.Indent(&out, payload, "", "  "); err != nil {
		return "", err
	}
	return out.String(), nil
}

func (r *Registry) decodeProtobuf(ctx context.Context, id int, payload []byte) (string, error) {
	fd, err := r.protobufFile(ctx, id)
	if err != nil {
		return "", err
	}
	indexes, body, err := decodeMessageIndexes(payload)
	if err != nil {
		return "", err
	}
	messages := fd.Messages()
	var message protoreflect.MessageDescriptor
	for _, index := range indexes {
		if index < 0 || index >= messages.Len() {
			return "", fmt.Errorf("message index %d is out of range", index)
		}
		message = messages.Get(index)
		messages = message.Messages()
	}
	if message == nil {
		return "", fmt.Errorf("protobuf schema has no messages")
	}
	dynamicMessage := dynamicpb.NewMessage(message)
	if err := proto.Unmarshal(body, dynamicMessage); err != nil {
		return "", err
	}
	data, err := (protojson.MarshalOptions{Multiline: true, Indent: "  "}).Marshal(dynamicMessage)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func (r *Registry) protobufFile(ctx context.Context, id int) (protoreflect.FileDescriptor, error) {
	r.compileMu.Lock()
	defer r.compileMu.Unlock()
	if fd, ok := r.proto[id]; ok {
		return fd, nil
	}
	schema, err := r.schema(ctx, id)
	if err != nil {
		return nil, err
	}
	files := make(map[string]string)
	if err := r.loadProtoFiles(ctx, schema, "root.proto", files, map[int]bool{}); err != nil {
		return nil, err
	}
	compiler := protocompile.Compiler{
		Resolver: protocompile.WithStandardImports(protocompile.ResolverFunc(func(name string) (protocompile.SearchResult, error) {
			if content, ok := files[name]; ok {
				return protocompile.SearchResult{Source: strings.NewReader(content)}, nil
			}
			return protocompile.SearchResult{}, fmt.Errorf("protobuf reference %q is not available", name)
		})),
	}
	parsed, err := compiler.Compile(ctx, "root.proto")
	if err != nil {
		return nil, fmt.Errorf("compile protobuf schema %d: %w", id, err)
	}
	if len(parsed) != 1 {
		return nil, fmt.Errorf("expected one protobuf root file, got %d", len(parsed))
	}
	r.proto[id] = parsed[0]
	return parsed[0], nil
}

func (r *Registry) loadProtoFiles(ctx context.Context, schema *Schema, name string, files map[string]string, visiting map[int]bool) error {
	if schema.ID != 0 {
		if visiting[schema.ID] {
			return fmt.Errorf("cyclic protobuf schema reference at %s", name)
		}
		visiting[schema.ID] = true
		defer delete(visiting, schema.ID)
	}
	files[name] = schema.Schema
	for _, ref := range schema.References {
		if _, ok := files[ref.Name]; ok {
			continue
		}
		referenced, err := r.client.SubjectVersion(ctx, ref.Subject, ref.Version)
		if err != nil {
			return fmt.Errorf("load protobuf reference %s: %w", ref.Name, err)
		}
		if err := r.loadProtoFiles(ctx, &referenced.Schema, ref.Name, files, visiting); err != nil {
			return err
		}
	}
	return nil
}
