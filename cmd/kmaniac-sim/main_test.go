package main

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"
)

func TestSampleRecordFormats(t *testing.T) {
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	for _, spec := range topicSpecs {
		key, value := sampleRecord("test", spec.Name, 3, now)
		if len(key) == 0 || len(value) == 0 {
			t.Fatalf("%s: empty record", spec.Name)
		}
		switch spec.Name {
		case "orders", "payments":
			if !json.Valid(value) {
				t.Fatalf("%s: invalid JSON: %s", spec.Name, value)
			}
		case "raw-bytes":
			if bytes.IndexByte(value, 0xff) < 0 {
				t.Fatalf("raw-bytes: expected binary payload")
			}
		}
	}
}
