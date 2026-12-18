package app

import (
	"fmt"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"

	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/consume"
	"github.com/armitageee/kmaniac/internal/decode"
	"github.com/armitageee/kmaniac/internal/kafka"
)

func TestFullscreenLayoutGeometry(t *testing.T) {
	sizes := []struct{ width, height int }{
		{120, 40},
		{100, 30},
		{80, 24},
		{40, 14},
	}
	for _, size := range sizes {
		model := newLayoutTestModel()
		session := model.manager.Active()
		scenarios := []struct {
			name  string
			setup func()
		}{
			{"topics", func() { session.Screen = screenTopics }},
			{"messages", func() {
				session.Screen = screenMessages
				session.Stream = &consume.Stream{}
			}},
			{"message detail", func() {
				session.Screen = screenMessages
				session.Stream = nil
				session.DetailRecord = &session.Messages[0]
				session.DetailResult = decode.Result{Text: "{\n  \"ok\": true\n}", Format: decode.FormatJSON, Language: "json"}
				model.mode = modeDetail
			}},
			{"topic details", func() {
				model.mode = modeNormal
				session.Screen = screenTopicDetails
			}},
			{"command", func() {
				session.Screen = screenTopics
				model.mode = modeCommand
				model.input = "context local"
			}},
			{"picker overlay", func() {
				model.mode = modePicker
			}},
			{"help overlay", func() {
				model.mode = modeHelp
			}},
			{"delete overlay", func() {
				model.mode = modeDelete
				model.deleteTopic = "orders"
			}},
		}
		for _, scenario := range scenarios {
			t.Run(fmt.Sprintf("%dx%d/%s", size.width, size.height, scenario.name), func(t *testing.T) {
				model.mode = modeNormal
				session.Stream = nil
				scenario.setup()
				model.width = size.width
				model.height = size.height
				content := model.View().Content
				lines := strings.Split(content, "\n")
				if len(lines) != size.height {
					t.Fatalf("line count = %d, want %d", len(lines), size.height)
				}
				for i, line := range lines {
					if w := ansi.StringWidth(line); w > size.width {
						t.Fatalf("line %d width = %d, want <= %d: %q", i, w, size.width, ansi.Strip(line))
					}
				}
				isOverlay := model.mode == modePicker || model.mode == modeHelp || model.mode == modeDelete
				if !isOverlay {
					for i, line := range lines {
						if w := ansi.StringWidth(line); w != size.width {
							t.Fatalf("base line %d width = %d, want %d", i, w, size.width)
						}
					}
					if first := ansi.Strip(lines[0]); !strings.HasPrefix(first, "╭") || !strings.HasSuffix(first, "╮") {
						t.Fatalf("unexpected header top border: %q", first)
					}
					if last := ansi.Strip(lines[len(lines)-1]); !strings.HasPrefix(last, "╰") || !strings.HasSuffix(last, "╯") {
						t.Fatalf("unexpected footer bottom border: %q", last)
					}
				}
			})
		}
	}
}

func TestRenderPanelBordersAndTitle(t *testing.T) {
	panel := ansi.Strip(renderPanel("Topics · plain", []string{"orders"}, 30, 5, borderStyle))
	lines := strings.Split(panel, "\n")
	if len(lines) != 5 {
		t.Fatalf("panel height = %d, want 5", len(lines))
	}
	if want := "╭─ Topics · plain ───────────╮"; lines[0] != want {
		t.Fatalf("top border = %q, want %q", lines[0], want)
	}
	if want := "│orders                      │"; lines[1] != want {
		t.Fatalf("first row = %q, want %q", lines[1], want)
	}
	if want := "╰────────────────────────────╯"; lines[4] != want {
		t.Fatalf("bottom border = %q, want %q", lines[4], want)
	}
}

func TestWelcomeHintsAnchoredAboveFooter(t *testing.T) {
	cfg := &config.Config{Contexts: map[string]config.Context{
		"plain": {Brokers: []string{"localhost:9092"}},
	}}
	model := NewModel(cfg, "")
	model.width = 80
	model.height = 20
	lines := strings.Split(ansi.Strip(model.View().Content), "\n")
	content := strings.Join(lines, "\n")
	if strings.Contains(content, "эстетике") {
		t.Fatalf("welcome tagline should be removed:\n%s", content)
	}
	if !strings.Contains(lines[model.height-8], "Contexts: plain") {
		t.Fatalf("contexts list is not anchored above footer:\n%s", content)
	}
	if !strings.Contains(lines[model.height-6], "Нажми ? для справки.") {
		t.Fatalf("last hint is not at the bottom of the welcome panel:\n%s", content)
	}
}

func TestFooterIsPinnedToBottom(t *testing.T) {
	model := newLayoutTestModel()
	model.width = 80
	model.height = 24
	model.manager.Active().Topics = []kafka.TopicInfo{{Name: "orders", Partitions: 1, ReplicationFactor: 1}}
	lines := strings.Split(ansi.Strip(model.View().Content), "\n")
	if !strings.Contains(lines[model.height-3], "ready") {
		t.Fatalf("status line is not pinned to bottom: %q", lines[model.height-3])
	}
	if !strings.Contains(lines[model.height-2], "enter messages") {
		t.Fatalf("hints line is not pinned to bottom: %q", lines[model.height-2])
	}
}

func TestModalOverlayKeepsBackgroundVisible(t *testing.T) {
	model := newLayoutTestModel()
	model.width = 90
	model.height = 26
	model.openPicker()
	content := ansi.Strip(model.View().Content)
	for _, want := range []string{"1:local", "Topics · local", "orders", "Open context in a new tab", "filter:"} {
		if !strings.Contains(content, want) {
			t.Fatalf("overlay view missing %q:\n%s", want, content)
		}
	}
	lines := strings.Split(content, "\n")
	modalTop := -1
	for i, line := range lines {
		if strings.Contains(line, "Open context in a new tab") {
			modalTop = i
			if strings.Index(line, "╭") <= 0 {
				t.Fatalf("modal is not horizontally centered: %q", line)
			}
		}
	}
	if modalTop <= 3 {
		t.Fatalf("modal is not vertically centered: top=%d", modalTop)
	}
}

func TestTruncatePreservesANSIAndWideRunes(t *testing.T) {
	styled := accentStyle.Render("прод-европа-кластер-01")
	got := truncate(styled, 10)
	if w := ansi.StringWidth(got); w != 10 {
		t.Fatalf("truncated width = %d, want 10 (%q)", w, ansi.Strip(got))
	}
	if !strings.HasSuffix(ansi.Strip(got), "…") {
		t.Fatalf("truncated string missing ellipsis: %q", ansi.Strip(got))
	}
	if !strings.Contains(got, "\x1b[") {
		t.Fatalf("truncated string lost ANSI styling: %q", got)
	}
	if w := ansi.StringWidth(padRight("привет", 10)); w != 10 {
		t.Fatalf("padded width = %d, want 10", w)
	}
}

func TestTopicDetailsScrolling(t *testing.T) {
	model := newLayoutTestModel()
	model.width = 80
	model.height = 14
	session := model.manager.Active()
	session.Screen = screenTopicDetails
	session.Details = &kafka.TopicDetails{
		TopicInfo: kafka.TopicInfo{Name: "orders", Partitions: 3, ReplicationFactor: 1},
	}
	for i := 0; i < 20; i++ {
		session.Details.Configs = append(session.Details.Configs, kafka.TopicConfig{
			Name:  fmt.Sprintf("config-%02d", i),
			Value: "value",
		})
	}
	initial := ansi.Strip(model.View().Content)
	if !strings.Contains(initial, "config-00") || strings.Contains(initial, "config-19") {
		t.Fatalf("unexpected initial topic details window:\n%s", initial)
	}
	for i := 0; i < 20; i++ {
		_, _ = model.handleKey(tea.KeyPressMsg(tea.Key{Code: 'j', Text: "j"}))
	}
	scrolled := ansi.Strip(model.View().Content)
	if !strings.Contains(scrolled, "config-19") || strings.Contains(scrolled, "Partitions:") {
		t.Fatalf("topic details did not scroll down:\n%s", scrolled)
	}
}

func newLayoutTestModel() *Model {
	cfg := &config.Config{Contexts: map[string]config.Context{
		"local": {Brokers: []string{"localhost:9092"}},
	}}
	model := NewModel(cfg, "")
	session := &Session{
		ID:          1,
		ContextName: "local",
		Screen:      screenTopics,
		Topics: []kafka.TopicInfo{
			{Name: "orders", Partitions: 3, ReplicationFactor: 1},
			{Name: "payments", Partitions: 2, ReplicationFactor: 1},
		},
		Details: &kafka.TopicDetails{
			TopicInfo: kafka.TopicInfo{Name: "orders", Partitions: 3, ReplicationFactor: 1},
			Configs:   []kafka.TopicConfig{{Name: "retention.ms", Value: "604800000", Default: true}},
		},
		Messages: []decode.Record{
			{Topic: "orders", Partition: 0, Offset: 1, Key: []byte("k1"), Value: []byte(`{"ok":true}`)},
		},
	}
	model.manager.Attach(session)
	return model
}
