package clipboard

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"
)

const commandTimeout = 2 * time.Second

func Copy(text string) error {
	if runtime.GOOS == "windows" {
		if path, err := exec.LookPath("clip"); err == nil {
			return run(path, text)
		}
	}
	if os.Getenv("WSL_DISTRO_NAME") != "" {
		if path, err := exec.LookPath("clip.exe"); err == nil {
			return run(path, text)
		}
	}
	if os.Getenv("WAYLAND_DISPLAY") != "" {
		if path, err := exec.LookPath("wl-copy"); err == nil {
			return run(path, text)
		}
	}
	if runtime.GOOS == "darwin" {
		if path, err := exec.LookPath("pbcopy"); err == nil {
			return run(path, text)
		}
	}
	if os.Getenv("DISPLAY") != "" {
		if path, err := exec.LookPath("xclip"); err == nil {
			return run(path, text, "-selection", "clipboard")
		}
		if path, err := exec.LookPath("xsel"); err == nil {
			return run(path, text, "--clipboard", "--input")
		}
	}
	return copyOSC52(text)
}

func Save(path, text string) error {
	if path == "" {
		return fmt.Errorf("output path is empty")
	}
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		return fmt.Errorf("save %s: %w", path, err)
	}
	return nil
}

func run(path, text string, args ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Stdin = &stringReader{text: text}
	var stderr bytes.Buffer
	cmd.Stdout = io.Discard
	cmd.Stderr = &stderr
	cmd.WaitDelay = 100 * time.Millisecond
	if err := cmd.Run(); err != nil && !errors.Is(err, exec.ErrWaitDelay) {
		if ctx.Err() != nil {
			return fmt.Errorf("clipboard command timed out after %s", commandTimeout)
		}
		return fmt.Errorf("clipboard command failed: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

func copyOSC52(text string) error {
	sequence := osc52Sequence(text)
	if len(sequence) > 128<<10 {
		return fmt.Errorf("message is too large for OSC 52 and no system clipboard utility was found")
	}
	tty, err := os.OpenFile("/dev/tty", os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("no clipboard utility and cannot open /dev/tty: %w", err)
	}
	defer func() { _ = tty.Close() }()
	if _, err := tty.WriteString(sequence); err != nil {
		return fmt.Errorf("write OSC 52 clipboard sequence: %w", err)
	}
	return nil
}

func osc52Sequence(text string) string {
	return "\x1b]52;c;" + base64.StdEncoding.EncodeToString([]byte(text)) + "\x07"
}

type stringReader struct {
	text string
	pos  int
}

func (r *stringReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.text) {
		return 0, io.EOF
	}
	n := copy(p, r.text[r.pos:])
	r.pos += n
	return n, nil
}
