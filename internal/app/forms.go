package app

import (
	"fmt"
	"strconv"
	"strings"

	tea "charm.land/bubbletea/v2"

	"github.com/armitageee/kmaniac/internal/kafka"
)

type formKind uint8

const (
	formCreateTopic formKind = iota
	formEditTopic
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
	for _, field := range f.fields {
		if field.key == key {
			return strings.TrimSpace(field.value)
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
