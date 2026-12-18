package decode

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/beevik/etree"
	"gopkg.in/yaml.v3"

	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/sr"
)

type Format string

const (
	FormatAuto   Format = "auto"
	FormatRaw    Format = "raw"
	FormatJSON   Format = "json"
	FormatYAML   Format = "yaml"
	FormatXML    Format = "xml"
	FormatBase64 Format = "base64"
	FormatHex    Format = "hex"
	FormatSchema Format = "schema"
)

type Part string

const (
	Key   Part = "key"
	Value Part = "value"
)

type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp time.Time
	Key       []byte
	Value     []byte
	Headers   map[string][]byte
}

type Input struct {
	Record Record
	Part   Part
	Format Format
}

type Result struct {
	Text     string
	Language string
	Format   Format
	Err      error
}

type SchemaDecoder interface {
	Decode(ctx context.Context, payload []byte) (sr.Result, error)
}

type Renderer struct {
	schema   SchemaDecoder
	bindings map[string]config.DecoderBinding
	commands map[string]config.CommandDecoder
}

func NewRenderer(schema SchemaDecoder, bindings map[string]config.DecoderBinding, commands map[string]config.CommandDecoder) *Renderer {
	if registry, ok := schema.(*sr.Registry); ok && registry == nil {
		schema = nil
	}
	return &Renderer{schema: schema, bindings: bindings, commands: commands}
}

func (r *Renderer) Render(ctx context.Context, input Input) Result {
	payload := input.Record.Value
	if input.Part == Key {
		payload = input.Record.Key
	}
	format := input.Format
	if format == "" {
		format = FormatAuto
	}
	if format == FormatAuto {
		if custom := r.binding(input.Record.Topic, input.Part); custom != "" && custom != "auto" {
			return r.renderNamed(ctx, input, custom)
		}
		if r.schema != nil && sr.IsWireFormat(payload) {
			return r.renderSchema(ctx, input)
		}
		if json.Valid(payload) {
			return renderJSON(payload)
		}
		if printable(payload) {
			return Result{Text: string(payload), Language: "text", Format: FormatRaw}
		}
		return Result{Text: base64.StdEncoding.EncodeToString(payload), Language: "base64", Format: FormatBase64}
	}
	return r.renderNamed(ctx, input, string(format))
}

func (r *Renderer) renderNamed(ctx context.Context, input Input, name string) Result {
	payload := input.Record.Value
	if input.Part == Key {
		payload = input.Record.Key
	}
	switch Format(name) {
	case FormatAuto:
		input.Format = FormatAuto
		return r.Render(ctx, input)
	case FormatRaw:
		return Result{Text: string(payload), Language: "text", Format: FormatRaw}
	case FormatJSON:
		return renderJSON(payload)
	case FormatYAML:
		var value any
		if err := yaml.Unmarshal(payload, &value); err != nil {
			return failed(input, payload, "yaml", err)
		}
		data, err := yaml.Marshal(value)
		if err != nil {
			return failed(input, payload, "yaml", err)
		}
		return Result{Text: string(data), Language: "yaml", Format: FormatYAML}
	case FormatXML:
		document := etree.NewDocument()
		if err := document.ReadFromBytes(payload); err != nil {
			return failed(input, payload, "xml", err)
		}
		document.Indent(2)
		text, err := document.WriteToString()
		if err != nil {
			return failed(input, payload, "xml", err)
		}
		return Result{Text: text, Language: "xml", Format: FormatXML}
	case FormatBase64:
		return Result{Text: base64.StdEncoding.EncodeToString(payload), Language: "base64", Format: FormatBase64}
	case FormatHex:
		return Result{Text: hex.EncodeToString(payload), Language: "hex", Format: FormatHex}
	case FormatSchema:
		return r.renderSchema(ctx, input)
	default:
		if _, ok := r.commands[name]; ok {
			return r.renderCommand(ctx, input, name)
		}
		return failed(input, payload, "text", fmt.Errorf("unknown decoder %q", name))
	}
}

func (r *Renderer) renderSchema(ctx context.Context, input Input) Result {
	if r.schema == nil {
		return failed(input, payloadFor(input), "text", fmt.Errorf("schema registry is not configured"))
	}
	decoded, err := r.schema.Decode(ctx, payloadFor(input))
	if err != nil {
		return failed(input, payloadFor(input), "text", err)
	}
	return Result{Text: decoded.Text, Language: decoded.Language, Format: FormatSchema}
}

func (r *Renderer) renderCommand(ctx context.Context, input Input, name string) Result {
	spec := r.commands[name]
	timeout := time.Duration(spec.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	payload := map[string]any{
		"topic":        input.Record.Topic,
		"partition":    input.Record.Partition,
		"offset":       input.Record.Offset,
		"timestamp":    input.Record.Timestamp.UTC().Format(time.RFC3339Nano),
		"part":         input.Part,
		"key_base64":   base64.StdEncoding.EncodeToString(input.Record.Key),
		"value_base64": base64.StdEncoding.EncodeToString(input.Record.Value),
		"headers":      input.Record.Headers,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return failed(input, payloadFor(input), "text", err)
	}
	commandCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(commandCtx, spec.Command[0], spec.Command[1:]...)
	cmd.Stdin = bytes.NewReader(append(data, '\n'))
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &limitedBuffer{Buffer: &stdout, limit: 8 << 20}
	cmd.Stderr = &limitedBuffer{Buffer: &stderr, limit: 64 << 10}
	cmd.WaitDelay = time.Second
	if err := cmd.Run(); err != nil && !errors.Is(err, exec.ErrWaitDelay) {
		if commandCtx.Err() != nil {
			return failed(input, payloadFor(input), "text", fmt.Errorf("decoder %q timed out after %s", name, timeout))
		}
		return failed(input, payloadFor(input), "text", fmt.Errorf("decoder %q failed: %w: %s", name, err, strings.TrimSpace(stderr.String())))
	}
	var response struct {
		Text     string `json:"text"`
		Language string `json:"language"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &response); err == nil && response.Text != "" {
		return Result{Text: response.Text, Language: response.Language, Format: Format(name)}
	}
	return Result{Text: stdout.String(), Language: "text", Format: Format(name)}
}

func (r *Renderer) binding(topic string, part Part) string {
	binding, ok := r.bindings[topic]
	if !ok {
		binding, ok = r.bindings["*"]
	}
	if !ok {
		return ""
	}
	if part == Key {
		return binding.Key
	}
	return binding.Value
}

func renderJSON(payload []byte) Result {
	var out bytes.Buffer
	if err := json.Indent(&out, payload, "", "  "); err != nil {
		return failed(Input{Format: FormatJSON}, payload, "json", err)
	}
	return Result{Text: out.String(), Language: "json", Format: FormatJSON}
}

func failed(input Input, payload []byte, language string, err error) Result {
	result := Result{Text: string(payload), Language: "text", Format: input.Format, Err: err}
	if !printable(payload) {
		result.Text = base64.StdEncoding.EncodeToString(payload)
		result.Language = "base64"
	}
	return result
}

func payloadFor(input Input) []byte {
	if input.Part == Key {
		return input.Record.Key
	}
	return input.Record.Value
}

func printable(payload []byte) bool {
	if !utf8.Valid(payload) {
		return false
	}
	for _, r := range string(payload) {
		if r < 0x20 && r != '\n' && r != '\r' && r != '\t' {
			return false
		}
	}
	return true
}

func Preview(text string, max int) string {
	text = strings.Join(strings.Fields(text), " ")
	runes := []rune(text)
	if len(runes) <= max {
		return text
	}
	return string(runes[:max]) + "…"
}

func NextFormat(current Format, hasSchema bool) Format {
	formats := []Format{FormatAuto, FormatRaw, FormatJSON, FormatYAML, FormatXML, FormatBase64, FormatHex}
	if hasSchema {
		formats = append(formats, FormatSchema)
	}
	for i, format := range formats {
		if current == format {
			return formats[(i+1)%len(formats)]
		}
	}
	return FormatAuto
}

type limitedBuffer struct {
	*bytes.Buffer
	limit int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	remaining := b.limit - b.Len()
	if remaining <= 0 {
		return len(p), nil
	}
	if len(p) > remaining {
		p = p[:remaining]
	}
	return b.Buffer.Write(p)
}
