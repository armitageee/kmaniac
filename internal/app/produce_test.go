package app

import (
	"strings"
	"testing"
	"time"
)

func TestRenderProduceTemplate(t *testing.T) {
	now := time.UnixMilli(1700000000123)
	got := renderProduceTemplate(`{"i": {{i}}, "ts": {{ts}}, "id": "{{uuid}}"}`, 4, now, "abcdef0123456789abcdef0123456789")
	want := `{"i": 5, "ts": 1700000000123, "id": "abcdef0123456789abcdef0123456789"}`
	if got != want {
		t.Fatalf("renderProduceTemplate() = %q, want %q", got, want)
	}
	if plain := renderProduceTemplate("static body", 0, now, "x"); plain != "static body" {
		t.Fatalf("static template changed: %q", plain)
	}
}

func TestProduceSpecDefaults(t *testing.T) {
	form := newProduceForm("orders")
	spec, err := form.produceSpec()
	if err != nil {
		t.Fatal(err)
	}
	if spec.topic != "orders" || spec.partition != nil || spec.count != 1 || spec.interval != 0 {
		t.Fatalf("unexpected defaults: %+v", spec)
	}
	if len(spec.headers) != 0 {
		t.Fatalf("headers = %+v, want none", spec.headers)
	}
	if !strings.Contains(spec.valueTmpl, "{{i}}") {
		t.Fatalf("default value template lost placeholders: %q", spec.valueTmpl)
	}
}

func TestProduceSpecFull(t *testing.T) {
	form := newProduceForm("orders")
	values := map[string]string{
		"topic":     "orders",
		"count":     "25",
		"partition": "2",
		"key":       "key-{{i}}",
		"value":     `{"n": {{i}}}`,
		"headers":   "b=2, a=1",
		"interval":  "5",
	}
	for i := range form.fields {
		if value, ok := values[form.fields[i].key]; ok {
			form.fields[i].value = value
		}
	}
	spec, err := form.produceSpec()
	if err != nil {
		t.Fatal(err)
	}
	if spec.partition == nil || *spec.partition != 2 {
		t.Fatalf("partition = %v, want 2", spec.partition)
	}
	if spec.count != 25 || spec.interval != 5*time.Millisecond {
		t.Fatalf("count/interval = %d/%s", spec.count, spec.interval)
	}
	if len(spec.headers) != 2 || spec.headers[0].Key != "a" || spec.headers[1].Key != "b" {
		t.Fatalf("headers not sorted: %+v", spec.headers)
	}
	messages := spec.messages()
	if len(messages) != 25 {
		t.Fatalf("messages = %d, want 25", len(messages))
	}
	if string(messages[0].Key) != "key-1" || string(messages[24].Key) != "key-25" {
		t.Fatalf("key templates: %q / %q", messages[0].Key, messages[24].Key)
	}
	if string(messages[0].Value) != `{"n": 1}` {
		t.Fatalf("value template: %q", messages[0].Value)
	}
	if len(messages[0].Headers) != 2 || string(messages[0].Headers[0].Value) != "1" {
		t.Fatalf("headers on message: %+v", messages[0].Headers)
	}
}

func TestProduceSpecValidation(t *testing.T) {
	cases := []struct {
		name  string
		key   string
		value string
	}{
		{"count", "count", "0"},
		{"count huge", "count", "10001"},
		{"partition negative", "partition", "-1"},
		{"interval negative", "interval", "-5"},
		{"bad headers", "headers", "no-equals-sign"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			form := newProduceForm("orders")
			for i := range form.fields {
				if form.fields[i].key == tc.key {
					form.fields[i].value = tc.value
				}
			}
			if _, err := form.produceSpec(); err == nil {
				t.Fatalf("produceSpec(%s=%q) accepted", tc.key, tc.value)
			}
		})
	}
}
