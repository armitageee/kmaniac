package app

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/consume"
	"github.com/armitageee/kmaniac/internal/decode"
	"github.com/armitageee/kmaniac/internal/sr"
)

func TestRenderDetailCmdRawBytesWithoutSchemaRegistry(t *testing.T) {
	var registry *sr.Registry
	session := &Session{
		ID:       1,
		Renderer: decode.NewRenderer(registry, nil, nil),
	}
	payload := []byte{0x00, 0x01, 0x05, 0xff, 0x10, 0x20, 0x7f}
	msg := renderDetailCmd(session, decode.Record{Topic: "raw-bytes", Partition: 0, Offset: 77, Value: payload}, decode.FormatAuto)()
	rendered := msg.(detailRenderedMsg)
	want := base64.StdEncoding.EncodeToString(payload)
	if rendered.result.Err != nil || rendered.result.Text != want {
		t.Fatalf("unexpected result for raw-bytes: %+v", rendered.result)
	}
}

func TestWaitStreamCmdBatchesAvailableRecords(t *testing.T) {
	ch := make(chan decode.Record, 10)
	errs := make(chan error, 1)
	for i := 0; i < 5; i++ {
		ch <- decode.Record{Offset: int64(i)}
	}
	stream := &consume.Stream{Messages: ch, Errors: errs}
	session := &Session{ID: 7}

	msg := waitStreamCmd(session, stream)()
	batch, ok := msg.(recordsMsg)
	if !ok {
		t.Fatalf("expected recordsMsg, got %T", msg)
	}
	if len(batch.records) != 5 || batch.ended {
		t.Fatalf("got %d records, ended=%v; want 5, false", len(batch.records), batch.ended)
	}

	ch <- decode.Record{Offset: 5}
	close(ch)
	msg = waitStreamCmd(session, stream)()
	batch, ok = msg.(recordsMsg)
	if !ok || !batch.ended || len(batch.records) != 1 {
		t.Fatalf("expected ended recordsMsg with final record, got %#v", msg)
	}

	msg = waitStreamCmd(session, stream)()
	if _, ok := msg.(streamEndedMsg); !ok {
		t.Fatalf("expected streamEndedMsg on drained closed channel, got %#v", msg)
	}
}

func TestAsyncDetailRenderingAndStaleResultIgnored(t *testing.T) {
	model := newLayoutTestModel()
	session := model.manager.Active()
	session.Renderer = decode.NewRenderer(nil, nil, nil)
	session.Screen = screenMessages
	session.Messages = []decode.Record{{Topic: "orders", Partition: 0, Offset: 1, Value: []byte(`{"ok":true}`)}}

	_, cmd := model.handleMessagesKey(session, keyPress("enter"))
	if cmd == nil || model.mode != modeDetail || !session.DetailLoading {
		t.Fatalf("expected async detail loading, mode=%v loading=%v", model.mode, session.DetailLoading)
	}
	msg := cmd()
	rendered, ok := msg.(detailRenderedMsg)
	if !ok || rendered.result.Language != "json" {
		t.Fatalf("unexpected detail result: %#v", msg)
	}
	_, _ = model.Update(rendered)
	if session.DetailLoading || session.DetailResult.Language != "json" {
		t.Fatalf("detail was not applied: %+v", session.DetailResult)
	}

	_, cmd = model.handleDetailKey(keyPress("f"))
	if session.DetailFormat != decode.FormatRaw || !session.DetailLoading {
		t.Fatalf("expected raw format loading, got %v", session.DetailFormat)
	}
	rawMsg := cmd().(detailRenderedMsg)
	_, _ = model.handleDetailKey(keyPress("f"))
	stale := rawMsg
	stale.result.Text = "stale"
	_, _ = model.Update(stale)
	if session.DetailResult.Text == "stale" {
		t.Fatal("stale decode result overwrote newer format")
	}
	_ = cmd
}

func TestCopyResultUpdatesStatus(t *testing.T) {
	model := newLayoutTestModel()
	_, _ = model.Update(copyResultMsg{})
	if model.status != "Copied to clipboard" {
		t.Fatalf("status = %q", model.status)
	}
}

func TestParseOffsetAndTimestampJump(t *testing.T) {
	offset, partition, err := parseOffsetJump("1234")
	if err != nil || offset != 1234 || partition != nil {
		t.Fatalf("parseOffsetJump(1234) = %d, %v, %v", offset, partition, err)
	}
	offset, partition, err = parseOffsetJump("2:567")
	if err != nil || offset != 567 || partition == nil || *partition != 2 {
		t.Fatalf("parseOffsetJump(2:567) = %d, %v, %v", offset, partition, err)
	}
	if _, _, err := parseOffsetJump("-1"); err == nil {
		t.Fatal("negative offset should fail")
	}
	if _, _, err := parseOffsetJump("bad:1"); err == nil {
		t.Fatal("non-numeric partition should fail")
	}

	ts, err := parseTimestampJump("1766000000000")
	if err != nil || ts.UnixMilli() != 1766000000000 {
		t.Fatalf("parseTimestampJump(ms) = %v, %v", ts, err)
	}
	ts, err = parseTimestampJump("1766000000")
	if err != nil || ts.Unix() != 1766000000 {
		t.Fatalf("parseTimestampJump(sec) = %v, %v", ts, err)
	}
	ts, err = parseTimestampJump("2026-12-18 10:20:30")
	if err != nil || ts.Hour() != 10 || ts.Minute() != 20 {
		t.Fatalf("parseTimestampJump(local) = %v, %v", ts, err)
	}
	if _, err := parseTimestampJump("not-a-time"); err == nil {
		t.Fatal("invalid timestamp should fail")
	}
}

func TestSanitizeTerminalEscapesControlSequences(t *testing.T) {
	got := sanitizeTerminal("hello\x1b]52;c;AAAA\x07\x00\xff")
	if strings.Contains(got, "\x1b") || strings.Contains(got, "\x07") || strings.Contains(got, "\x00") {
		t.Fatalf("control characters were not escaped: %q", got)
	}
	if !strings.Contains(got, `\x1b]52;c;AAAA\x07\x00`) {
		t.Fatalf("unexpected escaped output: %q", got)
	}
}

func TestRenderDetailCommandSurvivesDecoderForkedChild(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("posix shell test")
	}
	dir := t.TempDir()
	script := filepath.Join(dir, "decoder.sh")
	content := "#!/bin/sh\ncat >/dev/null\n(sleep 30) &\necho '{\"text\":\"decoded\",\"language\":\"json\"}'\n"
	if err := os.WriteFile(script, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
	session := &Session{
		ID: 1,
		Renderer: decode.NewRenderer(nil, nil, map[string]config.CommandDecoder{
			"custom": {Command: []string{script}, TimeoutSeconds: 2},
		}),
	}
	start := time.Now()
	msg := renderDetailCmd(session, decode.Record{Topic: "orders", Value: []byte("x")}, decode.Format("custom"))()
	rendered := msg.(detailRenderedMsg)
	if rendered.result.Err != nil || rendered.result.Text != "decoded" {
		t.Fatalf("unexpected decoder result: %+v", rendered.result)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("decoder blocked for %s on forked child pipe", elapsed)
	}
}
