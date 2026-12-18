package clipboard

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestOSC52Sequence(t *testing.T) {
	got := osc52Sequence("hello")
	want := "\x1b]52;c;aGVsbG8=\x07"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestRunDoesNotHangOnForkedChildHoldingPipe(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("posix shell test")
	}
	dir := t.TempDir()
	script := filepath.Join(dir, "fake-xclip")
	if err := os.WriteFile(script, []byte("#!/bin/sh\ncat >/dev/null\n(sleep 30) &\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := run(script, "payload"); err != nil {
		t.Fatalf("run returned error: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("run blocked for %s on forked child pipe", elapsed)
	}
}

func TestRunTimesOutHungCommand(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("posix shell test")
	}
	dir := t.TempDir()
	script := filepath.Join(dir, "hung-xclip")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nsleep 30\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err := run(script, "payload")
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout error, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > commandTimeout+2*time.Second {
		t.Fatalf("timeout took too long: %s", elapsed)
	}
}

func TestSave(t *testing.T) {
	path := filepath.Join(t.TempDir(), "message.txt")
	if err := Save(path, "content"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "content" {
		t.Fatalf("got %q", data)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %o", info.Mode().Perm())
	}
}
