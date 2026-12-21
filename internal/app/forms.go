package app

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/armitageee/kmaniac/internal/kafka"
)

type formKind uint8

const (
	formCreateTopic formKind = iota
	formEditTopic
	formProduce
)

type formField struct {
	label string
	key   string
	value string
}

type Form struct {
	kind   formKind
	fields []formField
	cursor int
}

func newCreateTopicForm() *Form {
	return &Form{
		kind: formCreateTopic,
		fields: []formField{
			{label: "Topic name", key: "name"},
			{label: "Partitions", key: "partitions", value: "1"},
			{label: "Replication factor", key: "replication", value: "1"},
			{label: "Configs (key=value, ...)", key: "configs"},
		},
	}
}

func newEditTopicForm(details kafka.TopicDetails) *Form {
	return &Form{
		kind: formEditTopic,
		fields: []formField{
			{label: "Partitions (increase only)", key: "partitions", value: strconv.FormatInt(int64(details.Partitions), 10)},
			{label: "Config key", key: "config_key"},
			{label: "Config value", key: "config_value"},
		},
	}
}

func newProduceForm(topic string) *Form {
	return &Form{
		kind: formProduce,
		fields: []formField{
			{label: "Topic", key: "topic", value: topic},
			{label: "Count", key: "count", value: "1"},
			{label: "Partition (empty = auto)", key: "partition"},
			{label: "Key (empty = none; {{i}} {{ts}} {{uuid}})", key: "key"},
			{label: "Value ({{i}} {{ts}} {{uuid}})", key: "value", value: `{"i": {{i}}, "ts": {{ts}}}`},
			{label: "Headers (k=v, ...)", key: "headers"},
			{label: "Interval ms (0 = flood)", key: "interval", value: "0"},
		},
	}
}

func (f *Form) HandleKey(msg tea.KeyPressMsg) {
	switch msg.String() {
	case "tab", "down":
		f.cursor = (f.cursor + 1) % len(f.fields)
	case "shift+tab", "up":
		f.cursor = (f.cursor - 1 + len(f.fields)) % len(f.fields)
	case "backspace":
		field := &f.fields[f.cursor]
		runes := []rune(field.value)
		if len(runes) > 0 {
			field.value = string(runes[:len(runes)-1])
		}
	default:
		if text := msg.Key().Text; text != "" {
			f.fields[f.cursor].value += text
		}
	}
}

func (f *Form) value(key string) string {
	return strings.TrimSpace(f.rawValue(key))
}

func (f *Form) rawValue(key string) string {
	for _, field := range f.fields {
		if field.key == key {
			return field.value
		}
	}
	return ""
}

func (f *Form) createSpec() (kafka.TopicInfo, map[string]string, error) {
	partitions, err := strconv.ParseInt(f.value("partitions"), 10, 32)
	if err != nil || partitions <= 0 {
		return kafka.TopicInfo{}, nil, fmt.Errorf("partitions must be a positive integer")
	}
	replication, err := strconv.ParseInt(f.value("replication"), 10, 16)
	if err != nil || replication <= 0 {
		return kafka.TopicInfo{}, nil, fmt.Errorf("replication factor must be a positive integer")
	}
	configs, err := parseConfigs(f.value("configs"))
	if err != nil {
		return kafka.TopicInfo{}, nil, err
	}
	info := kafka.TopicInfo{
		Name:              f.value("name"),
		Partitions:        int32(partitions),
		ReplicationFactor: int16(replication),
	}
	if info.Name == "" {
		return kafka.TopicInfo{}, nil, fmt.Errorf("topic name is required")
	}
	return info, configs, nil
}

func (f *Form) editSpec() (int32, map[string]string, error) {
	partitions, err := strconv.ParseInt(f.value("partitions"), 10, 32)
	if err != nil || partitions <= 0 {
		return 0, nil, fmt.Errorf("partitions must be a positive integer")
	}
	key := f.value("config_key")
	value := f.value("config_value")
	if key == "" && value == "" {
		return int32(partitions), nil, nil
	}
	if key == "" {
		return 0, nil, fmt.Errorf("config key is required when setting a value")
	}
	return int32(partitions), map[string]string{key: value}, nil
}

const maxProduceCount = 10000

type produceSpec struct {
	topic     string
	partition *int32
	count     int
	interval  time.Duration
	keyTmpl   string
	valueTmpl string
	headers   []kafka.Header
}

func (f *Form) produceSpec() (produceSpec, error) {
	var spec produceSpec
	spec.topic = f.value("topic")
	if spec.topic == "" {
		return spec, fmt.Errorf("topic is required")
	}
	count, err := strconv.Atoi(f.value("count"))
	if err != nil || count < 1 || count > maxProduceCount {
		return spec, fmt.Errorf("count must be an integer between 1 and %d", maxProduceCount)
	}
	spec.count = count
	partitionInput := f.value("partition")
	if partitionInput != "" {
		partition, err := strconv.ParseInt(partitionInput, 10, 32)
		if err != nil || partition < 0 {
			return spec, fmt.Errorf("partition must be a non-negative integer or empty for auto")
		}
		partitionCopy := int32(partition)
		spec.partition = &partitionCopy
	}
	intervalMS, err := strconv.Atoi(f.value("interval"))
	if err != nil || intervalMS < 0 || intervalMS > 60000 {
		return spec, fmt.Errorf("interval must be an integer between 0 and 60000 ms")
	}
	spec.interval = time.Duration(intervalMS) * time.Millisecond
	spec.keyTmpl = f.value("key")
	spec.valueTmpl = f.rawValue("value")
	headerPairs, err := parseConfigs(f.value("headers"))
	if err != nil {
		return spec, err
	}
	keys := make([]string, 0, len(headerPairs))
	for key := range headerPairs {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		spec.headers = append(spec.headers, kafka.Header{Key: key, Value: []byte(headerPairs[key])})
	}
	return spec, nil
}

func (spec produceSpec) messages() []kafka.OutboundMessage {
	messages := make([]kafka.OutboundMessage, 0, spec.count)
	for i := 0; i < spec.count; i++ {
		now := time.Now()
		message := kafka.OutboundMessage{
			Value:   []byte(renderProduceTemplate(spec.valueTmpl, i, now, newProduceID())),
			Headers: spec.headers,
		}
		if spec.keyTmpl != "" {
			message.Key = []byte(renderProduceTemplate(spec.keyTmpl, i, now, newProduceID()))
		}
		messages = append(messages, message)
	}
	return messages
}

func renderProduceTemplate(tmpl string, index int, now time.Time, id string) string {
	if !strings.Contains(tmpl, "{{") {
		return tmpl
	}
	return strings.NewReplacer(
		"{{i}}", strconv.Itoa(index+1),
		"{{ts}}", strconv.FormatInt(now.UnixMilli(), 10),
		"{{uuid}}", id,
	).Replace(tmpl)
}

func newProduceID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	return hex.EncodeToString(buf[:])
}

func parseConfigs(input string) (map[string]string, error) {
	result := make(map[string]string)
	input = strings.TrimSpace(input)
	if input == "" {
		return result, nil
	}
	parts := strings.FieldsFunc(input, func(r rune) bool { return r == ',' || r == '\n' })
	for _, part := range parts {
		key, value, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || strings.TrimSpace(key) == "" {
			return nil, fmt.Errorf("invalid config entry %q: expected key=value", part)
		}
		result[strings.TrimSpace(key)] = strings.TrimSpace(value)
	}
	return result, nil
}

func editDiff(details kafka.TopicDetails, partitions int32, changes map[string]string) string {
	var lines []string
	if partitions != details.Partitions {
		lines = append(lines, fmt.Sprintf("partitions: %d → %d", details.Partitions, partitions))
	}
	current := make(map[string]string, len(details.Configs))
	for _, entry := range details.Configs {
		current[entry.Name] = entry.Value
	}
	for key, value := range changes {
		lines = append(lines, fmt.Sprintf("%s: %s → %s", key, current[key], value))
	}
	if len(lines) == 0 {
		return "No changes"
	}
	return strings.Join(lines, "\n")
}
