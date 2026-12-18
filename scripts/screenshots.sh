#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

FREEZE_VERSION="v0.2.2"
SOCKET="kmaniac-shots"
SESSION="shot"
CONF="$(mktemp)"
BIN="$(mktemp)"

cleanup() {
  tmux -L "$SOCKET" kill-server >/dev/null 2>&1 || true
  rm -f "$CONF" "$BIN" /tmp/kmaniac-shot-*.ansi
  ./scripts/simulate.sh down >/dev/null 2>&1 || true
}
trap cleanup EXIT

cat > "$CONF" <<'EOF'
set -g default-terminal "tmux-256color"
set -ga terminal-features ",xterm-256color:RGB"
set -g status off
EOF

CGO_ENABLED=0 go build -o "$BIN" ./cmd/kmaniac
./scripts/simulate.sh up >/dev/null
./scripts/simulate.sh produce -count 3 -interval 1ms >/dev/null

tmux -L "$SOCKET" kill-server >/dev/null 2>&1 || true
tmux -L "$SOCKET" -f "$CONF" new-session -d -s "$SESSION" -x 110 -y 30 \
  "env -u NO_COLOR TERM=xterm-256color COLORTERM=truecolor $BIN --config testdata/simulation/config.simulation.toml --context plain"
sleep 2

tmux -L "$SOCKET" send-keys -t "$SESSION" C-n
sleep 0.3
tmux -L "$SOCKET" send-keys -t "$SESSION" 'scram'
sleep 0.2
tmux -L "$SOCKET" send-keys -t "$SESSION" Enter
sleep 1.2
tmux -L "$SOCKET" capture-pane -t "$SESSION" -e -p -N > /tmp/kmaniac-shot-topics.ansi

tmux -L "$SOCKET" send-keys -t "$SESSION" Down Enter
sleep 0.4
tmux -L "$SOCKET" send-keys -t "$SESSION" Enter
sleep 0.4
tmux -L "$SOCKET" capture-pane -t "$SESSION" -e -p -N > /tmp/kmaniac-shot-detail.ansi

tmux -L "$SOCKET" send-keys -t "$SESSION" Escape
sleep 0.2
tmux -L "$SOCKET" send-keys -t "$SESSION" C-n
sleep 0.3
tmux -L "$SOCKET" capture-pane -t "$SESSION" -e -p -N > /tmp/kmaniac-shot-picker.ansi

tmux -L "$SOCKET" send-keys -t "$SESSION" Escape
sleep 0.2
tmux -L "$SOCKET" send-keys -t "$SESSION" q
sleep 0.3
tmux -L "$SOCKET" kill-server >/dev/null 2>&1 || true

FONT_ARGS=()
if [[ -f /usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf ]]; then
  FONT_ARGS=(--font.file /usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf)
elif [[ -f /usr/share/fonts/TTF/DejaVuSansMono.ttf ]]; then
  FONT_ARGS=(--font.file /usr/share/fonts/TTF/DejaVuSansMono.ttf)
fi

mkdir -p docs
for name in topics detail picker; do
  sed $'s/\x1b\\[49m/\x1b[0m/g' "/tmp/kmaniac-shot-${name}.ansi" \
    | go run "github.com/charmbracelet/freeze@${FREEZE_VERSION}" \
      -o "docs/${name}.png" \
      "${FONT_ARGS[@]}" \
      --font.size 11 \
      --window \
      --padding 12 \
      --margin 0 \
      --background "#0b0d12" \
      --border.radius 8 \
      --shadow.blur 0
  chmod 644 "docs/${name}.png"
done
