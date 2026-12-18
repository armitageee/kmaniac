package app

import (
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/consume"
	"github.com/armitageee/kmaniac/internal/decode"
	"github.com/armitageee/kmaniac/internal/kafka"
)

func TestSessionRecordBufferIsBoundedNewestFirst(t *testing.T) {
	if maxSessionRecords != 500 {
		t.Fatalf("maxSessionRecords = %d, want 500", maxSessionRecords)
	}
	session := &Session{Stream: &consume.Stream{}}
	for i := 0; i < maxSessionRecords+maxStreamBatch+50; i++ {
		session.appendRecords([]decode.Record{{Offset: int64(i)}})
	}
	if len(session.Messages) > maxSessionRecords+maxStreamBatch {
		t.Fatalf("backing buffer grew unbounded: %d", len(session.Messages))
	}
	if got := session.messageCount(); got != maxSessionRecords {
		t.Fatalf("visible message count = %d, want %d", got, maxSessionRecords)
	}
	if session.MessageCursor != 0 {
		t.Fatalf("cursor = %d, want 0 (newest selected)", session.MessageCursor)
	}
	selected, ok := session.selectedMessage()
	if !ok || selected.Offset != int64(maxSessionRecords+maxStreamBatch+49) {
		t.Fatalf("selected message = %+v, ok=%v; want newest", selected, ok)
	}
	oldest, ok := session.messageAt(maxSessionRecords - 1)
	if !ok || oldest.Offset != 150 {
		t.Fatalf("oldest visible message offset = %d, want 150", oldest.Offset)
	}
}

func TestSessionHistoryPagingMergesAndKeepsCursor(t *testing.T) {
	session := &Session{}
	initial := make([]decode.Record, 0, 500)
	for i := 500; i < 1000; i++ {
		initial = append(initial, decode.Record{Partition: 0, Offset: int64(i), Timestamp: time.UnixMilli(int64(i))})
	}
	session.replaceMessages(initial, map[int32]consume.OffsetRange{0: {Start: 500, End: 1000}})
	if session.Live() {
		t.Fatal("history session should not be live")
	}
	if got := session.messageCount(); got != 500 {
		t.Fatalf("initial count = %d, want 500", got)
	}
	session.MessageCursor = 499
	selected, _ := session.selectedMessage()
	if selected.Offset != 500 {
		t.Fatalf("selected offset = %d, want 500", selected.Offset)
	}

	older := make([]decode.Record, 0, 501)
	for i := 0; i <= 500; i++ {
		older = append(older, decode.Record{Partition: 0, Offset: int64(i), Timestamp: time.UnixMilli(int64(i))})
	}
	session.mergeMessages(older, map[int32]consume.OffsetRange{0: {Start: 0, End: 501}})
	if got := session.messageCount(); got != 1000 {
		t.Fatalf("merged count = %d, want 1000 (deduplicated)", got)
	}
	selected, _ = session.selectedMessage()
	if selected.Offset != 500 || session.MessageCursor != 499 {
		t.Fatalf("cursor moved after older merge: offset=%d cursor=%d", selected.Offset, session.MessageCursor)
	}
	if r := session.LoadedRanges[0]; r.Start != 0 || r.End != 1000 {
		t.Fatalf("merged range = %+v, want [0,1000)", r)
	}

	newer := []decode.Record{{Partition: 0, Offset: 1000, Timestamp: time.UnixMilli(1000)}}
	before := session.messageCount()
	session.mergeMessages(newer, map[int32]consume.OffsetRange{0: {Start: 1000, End: 1001}})
	session.MessageCursor += session.messageCount() - before
	selected, _ = session.selectedMessage()
	if selected.Offset != 500 || session.MessageCursor != 500 {
		t.Fatalf("cursor moved after newer merge: offset=%d cursor=%d", selected.Offset, session.MessageCursor)
	}
	if got := session.liveResumeOffsets(); got[0] != 1001 {
		t.Fatalf("live resume offsets = %v, want partition 0 -> 1001", got)
	}
}

func TestSelectOffsetAndTimestampAfterJump(t *testing.T) {
	session := &Session{}
	var records []decode.Record
	for i := 0; i < 222; i++ {
		records = append(records, decode.Record{Topic: "orders", Partition: 0, Offset: int64(i), Timestamp: time.UnixMilli(int64(i * 1000))})
	}
	session.replaceMessages(records, map[int32]consume.OffsetRange{0: {Start: 0, End: 222}})

	part := int32(0)
	session.selectOffset(&part, 100)
	selected, _ := session.selectedMessage()
	if selected.Offset != 100 || session.MessageCursor != 121 {
		t.Fatalf("selectOffset(100) selected offset=%d cursor=%d, want 100 / 121", selected.Offset, session.MessageCursor)
	}
	start, end := visibleWindow(session.MessageCursor, session.messageCount(), 23)
	if start != 99 || end != 122 {
		t.Fatalf("visible window = %d..%d, want 99..122", start, end)
	}

	session.selectTimestamp(time.UnixMilli(50_000))
	selected, _ = session.selectedMessage()
	if selected.Offset != 50 {
		t.Fatalf("selectTimestamp(50s) selected offset=%d, want 50", selected.Offset)
	}

	session.selectOffset(&part, 500)
	if session.MessageCursor != 0 {
		t.Fatalf("offset beyond newest should select newest, cursor=%d", session.MessageCursor)
	}
}

func TestSessionScrolledCursorStaysOnSameRecord(t *testing.T) {
	session := &Session{}
	for i := 0; i < 10; i++ {
		session.appendRecords([]decode.Record{{Offset: int64(i)}})
	}
	session.MessageCursor = 3
	selected, _ := session.selectedMessage()
	if selected.Offset != 6 {
		t.Fatalf("selected offset = %d, want 6", selected.Offset)
	}
	session.appendRecords([]decode.Record{{Offset: 10}, {Offset: 11}})
	selected, _ = session.selectedMessage()
	if selected.Offset != 6 {
		t.Fatalf("selected offset changed to %d while scrolled", selected.Offset)
	}
	session.MessageCursor = 0
	session.appendRecords([]decode.Record{{Offset: 12}})
	selected, _ = session.selectedMessage()
	if selected.Offset != 12 || session.MessageCursor != 0 {
		t.Fatalf("cursor at top did not follow newest: offset=%d cursor=%d", selected.Offset, session.MessageCursor)
	}
}

func TestSessionFiltersAndManagerLifecycle(t *testing.T) {
	manager := NewManager(&config.Config{Contexts: map[string]config.Context{
		"local": {Brokers: []string{"localhost:9092"}},
	}})
	first := &Session{ID: 1, ContextName: "local", Topics: []kafka.TopicInfo{{Name: "orders"}, {Name: "payments"}}}
	second := &Session{ID: 2, ContextName: "local"}
	manager.Attach(first)
	manager.Attach(second)
	if manager.Active() != second {
		t.Fatal("second session should be active")
	}
	manager.Previous()
	first.TopicFilter = "pay"
	if got := first.visibleTopics(); len(got) != 1 || got[0].Name != "payments" {
		t.Fatalf("unexpected filtered topics: %+v", got)
	}
	first.Messages = []decode.Record{{Offset: 1, Key: []byte("a")}, {Offset: 2, Key: []byte("pay-2")}, {Offset: 3, Key: []byte("pay-3")}}
	first.MessageFilter = "pay"
	if got := first.visibleMessages(); len(got) != 2 || got[0].Offset != 3 || got[1].Offset != 2 {
		t.Fatalf("filtered messages should be newest-first: %+v", got)
	}
	manager.CloseActive()
	if manager.Active() != second {
		t.Fatal("closing first session should keep second active")
	}
}

func TestFormsAndDiff(t *testing.T) {
	create := newCreateTopicForm()
	create.fields[0].value = "orders"
	create.fields[1].value = "3"
	create.fields[2].value = "2"
	create.fields[3].value = "cleanup.policy=compact,retention.ms=1000"
	info, configs, err := create.createSpec()
	if err != nil {
		t.Fatal(err)
	}
	if info.Partitions != 3 || info.ReplicationFactor != 2 || configs["cleanup.policy"] != "compact" {
		t.Fatalf("unexpected create spec: %+v %+v", info, configs)
	}

	details := kafka.TopicDetails{TopicInfo: kafka.TopicInfo{Name: "orders", Partitions: 3}, Configs: []kafka.TopicConfig{{Name: "retention.ms", Value: "1000"}}}
	diff := editDiff(details, 4, map[string]string{"retention.ms": "2000"})
	want := "partitions: 3 → 4\nretention.ms: 1000 → 2000"
	if diff != want {
		t.Fatalf("diff = %q, want %q", diff, want)
	}
}

func TestModelModalInputDoesNotTriggerGlobalCommands(t *testing.T) {
	cfg := &config.Config{Contexts: map[string]config.Context{"local": {Brokers: []string{"localhost:9092"}}}}
	model := &Model{cfg: cfg, manager: NewManager(cfg), nextSessionID: 1}
	model.mode = modeCommand
	if _, cmd := model.handleKey(keyPress("q")); cmd != nil || model.input != "q" || model.mode != modeCommand {
		t.Fatalf("q should be inserted in command mode")
	}
	if _, cmd := model.handleKey(keyPress(":")); cmd != nil || model.input != "q:" {
		t.Fatalf(": should be inserted in command mode")
	}
	if _, cmd := model.handleKey(keyPress("?")); cmd != nil || model.input != "q:?" {
		t.Fatalf("? should be inserted in command mode")
	}
}

func TestViewRendersTopicsAndMessages(t *testing.T) {
	cfg := &config.Config{Contexts: map[string]config.Context{"local": {Brokers: []string{"localhost:9092"}}}}
	model := NewModel(cfg, "")
	model.width = 100
	model.height = 30
	session := &Session{
		ID:          1,
		ContextName: "local",
		Screen:      screenTopics,
		Topics:      []kafka.TopicInfo{{Name: "orders", Partitions: 2, ReplicationFactor: 1}},
	}
	model.manager.Attach(session)
	if content := model.View().Content; !strings.Contains(content, "orders") {
		t.Fatalf("topics view does not contain topic: %s", content)
	}
	session.Screen = screenMessages
	session.SelectedTopic = "orders"
	session.Messages = []decode.Record{{Topic: "orders", Partition: 0, Offset: 1, Key: []byte("k"), Value: []byte(`{"ok":true}`)}}
	if content := model.View().Content; !strings.Contains(content, "Messages") {
		t.Fatalf("messages view was not rendered: %s", content)
	}
}

func TestFuzzyMatch(t *testing.T) {
	if !fuzzyMatch("prd", "prod-eu") || fuzzyMatch("xyz", "prod-eu") || !fuzzyMatch("прд", "прод-европа") {
		t.Fatal("unexpected fuzzy match result")
	}
}

func TestVisibleWindow(t *testing.T) {
	start, end := visibleWindow(12, 20, 5)
	if start != 8 || end != 13 {
		t.Fatalf("got %d..%d", start, end)
	}
}

func keyPress(text string) tea.KeyPressMsg {
	switch text {
	case "enter":
		return tea.KeyPressMsg(tea.Key{Code: tea.KeyEnter})
	case "esc":
		return tea.KeyPressMsg(tea.Key{Code: tea.KeyEsc})
	case "backspace":
		return tea.KeyPressMsg(tea.Key{Code: tea.KeyBackspace})
	default:
		runes := []rune(text)
		return tea.KeyPressMsg(tea.Key{Code: runes[0], Text: text})
	}
}
