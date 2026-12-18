# kmaniac

[![test](https://github.com/armitageee/kmaniac/actions/workflows/test.yml/badge.svg)](https://github.com/armitageee/kmaniac/actions/workflows/test.yml)
[![release](https://github.com/armitageee/kmaniac/actions/workflows/release.yml/badge.svg)](https://github.com/armitageee/kmaniac/actions/workflows/release.yml)
[![Go Version](https://img.shields.io/github/go-mod/go-version/armitageee/kmaniac)](go.mod)

Keyboard-driven Kafka TUI written in Go: k9s-style contexts, independent tab sessions, pure-Go Sarama client (no `librdkafka`, no CGO), Kerberos/GSSAPI, topic CRUD, paginated history browsing with optional live tail, and Schema Registry decoding.

![kmaniac topics view with multiple cluster tabs](docs/topics.png)

## Highlights

- **Multi-cluster tabs:** open many contexts at once (or several tabs on the same cluster), each with its own filters, scrollback, and consumers. Live tabs are marked with `●`.
- **Authentication & TLS:** PLAINTEXT, TLS/mTLS, SASL/PLAIN, SCRAM-SHA-256/512, and Kerberos/GSSAPI (keytab, password, or an existing `FILE:` credential cache) via Sarama + `gokrb5`.
- **Topic management:** create topics, inspect effective configs, increase partition counts, edit mutable configs with a preview diff, and delete with exact-name confirmation.
- **History-first message browser:** opening a topic loads the latest 500 messages in one shot and closes consumers. Page backward/forward in chunks of 500, jump to any offset (`<N>` or `<partition>:<N>`) or timestamp, or toggle live tail on demand — resuming seamlessly after the loaded window without consumer groups or offset commits.
- **Readable message details:** pretty-printed JSON, YAML, XML, Raw, Base64, Hex, and Confluent Schema Registry (Avro, JSON Schema, Protobuf with references). Decoding runs asynchronously with a timeout; terminal control sequences in payloads are escaped on display.
- **Custom decoders:** plug in external commands via a JSON-lines protocol with per-decoder timeouts, bound per context/topic/key/value.
- **Safe clipboard & export:** asynchronous system clipboard (`xclip`, `xsel`, `wl-copy`, `pbcopy`, `clip.exe`) or OSC 52 over SSH, plus `0600` file export.

## Screenshots

| Fuzzy context picker (`ctrl+n`) | JSON message detail |
|---|---|
| ![Fuzzy context picker overlay](docs/picker.png) | ![JSON message detail view](docs/detail.png) |

Screenshots are generated from the real TUI running against the local simulation stand: `just screenshots` (requires `tmux`, Docker, and Go; uses `charmbracelet/freeze`).

## Installation

### Prebuilt binaries (GitHub Releases)

Each [release](https://github.com/armitageee/kmaniac/releases) publishes static (`CGO_ENABLED=0`) archives and `checksums.txt` for:

- **Linux x86_64:** `kmaniac_<version>_linux_amd64.tar.gz`
- **macOS Apple Silicon:** `kmaniac_<version>_darwin_arm64.tar.gz`

```bash
# Example for Linux amd64 (replace v0.1.0 with the desired tag)
VERSION=v0.1.0
curl -fsSLO "https://github.com/armitageee/kmaniac/releases/download/${VERSION}/kmaniac_${VERSION#v}_linux_amd64.tar.gz"
curl -fsSLO "https://github.com/armitageee/kmaniac/releases/download/${VERSION}/checksums.txt"
sha256sum --ignore-missing -c checksums.txt
tar -xzf "kmaniac_${VERSION#v}_linux_amd64.tar.gz" kmaniac
sudo install -m 0755 kmaniac /usr/local/bin/kmaniac
```

> On macOS, Gatekeeper may quarantine downloaded binaries until signed/notarized; you can also build from source below.

### Go install

Requires Go 1.27+:

```bash
go install github.com/armitageee/kmaniac/cmd/kmaniac@latest
```

### Build from source

```bash
git clone https://github.com/armitageee/kmaniac.git
cd kmaniac
just build          # or: CGO_ENABLED=0 go build -o kmaniac ./cmd/kmaniac
```

## Quick start

```bash
mkdir -p ~/.config/kmaniac
cp config.example.toml ~/.config/kmaniac/config.toml

kmaniac config check                       # validate configuration
kmaniac probe --context local              # check broker connectivity without TUI
kmaniac                                    # start TUI (or: kmaniac --context local)
```

By default `kmaniac` reads `~/.config/kmaniac/config.toml` (`$XDG_CONFIG_HOME/kmaniac/config.toml`). Pass `--config <path>` to use another file.

## Configuration

Each named context defines `brokers`, optional `client_id`, `auth`, `tls`, `schema_registry`, `custom_decoders`, and `decoder_bindings`. Passwords are referenced via `password_env` or `password_file` rather than stored in plaintext TOML.

### SASL/PLAIN and SCRAM

```toml
default_context = "local"

[contexts.local]
brokers = ["localhost:9092"]

[contexts.local.auth]
type = "scram"                # "none" | "plain" | "scram" | "kerberos"
username = "app"
mechanism = "SCRAM-SHA-512"   # or SCRAM-SHA-256
password_env = "KAFKA_APP_PASSWORD"   # or password_file = "/run/secrets/kafka-password"
```

### Kerberos / GSSAPI

```toml
[contexts.secure]
brokers = ["kafka-01.example.com:9093"]

[contexts.secure.auth]
type = "kerberos"
principal = "kmaniac@EXAMPLE.COM"
service_name = "kafka"
krb5_conf = "/etc/krb5.conf"
keytab = "/etc/security/keytabs/kmaniac.keytab"
# Alternative: password_env = "KRB5_PASSWORD"
# Existing ticket cache from kinit:
# ccache = "FILE:/tmp/krb5cc_1000"   # or set KRB5CCNAME
# disable_pafx_fast = true           # for KDCs that reject PA-FX-FAST
```

Only `FILE:` credential caches are supported; export KCM/KEYRING caches to a file first. `kmaniac` does not run `kinit` automatically.

### TLS / mTLS and Schema Registry

```toml
[contexts.secure.tls]
enabled = true
ca_file = "/etc/kmaniac/ca.pem"
# cert_file = "/etc/kmaniac/client.pem"
# key_file = "/etc/kmaniac/client-key.pem"
# server_name = "kafka-01.example.com"
# insecure_skip_verify = false

[contexts.secure.schema_registry]
url = "https://schema-registry.example.com"
username = "kmaniac"
password_env = "KMANIAC_SR_PASSWORD"
# TLS settings use the same [contexts.<name>.schema_registry.tls] fields.
```

Schema Registry is read-only: browse subjects with `s` and decode Confluent wire-format payloads (Avro, JSON Schema, Protobuf with references) automatically in `auto` mode.

### Custom external decoders

```toml
[contexts.secure.custom_decoders.envelope]
command = ["/usr/local/bin/kmaniac-envelope-decoder"]
timeout_seconds = 2

[contexts.secure.decoder_bindings.orders]   # "*" matches all topics
key = "json"
value = "envelope"
```

The command is executed directly (no shell). It receives a single JSON line on stdin:

```json
{"topic":"orders","partition":0,"offset":12,"timestamp":"2026-12-17T12:00:00Z","part":"value","key_base64":"...","value_base64":"...","headers":{}}
```

Stdout may be either `{"text":"...","language":"json"}` or plain text. On error or timeout, the raw/Base64 payload remains available along with the error message.

## Keybindings

Press `?` inside the TUI for the full built-in help.

### Global & tabs

| Key | Action |
|---|---|
| `ctrl+n` / `:ctx` | Fuzzy context picker (opens in a new tab) |
| `:context <name>` | Open a context directly by name |
| `ctrl+←` / `ctrl+→`, `[` / `]` | Switch between tabs |
| `ctrl+w` / `:close` | Close active tab (stops its consumers) |
| `:` | Command mode: `:refresh`, `:schemas`, `:tail [...]`, `:q` |
| `q` / `ctrl+c` | Quit |

### Topics

| Key | Action |
|---|---|
| `enter` | Browse topic messages (history mode, live off) |
| `n` / `e` / `d` | Create / edit (partitions & configs with diff) / delete topic |
| `i` | Topic details and effective configs (`j`/`k` scroll) |
| `s` | Schema Registry subjects |
| `/` / `r` | Filter topics / refresh list |

### Messages

Opening a topic performs a one-shot fetch of the last 500 messages (`newest - 500/partitions`, clamped to `oldest`) and closes consumers. Newest messages appear at the top; the newest row is selected by default.

| Key | Action |
|---|---|
| `space` / `l` | Toggle live tail (resumes right after the loaded window) |
| `PgDn` / `ctrl+d` | Load 500 older messages (`j` on the last row also loads older) |
| `PgUp` / `ctrl+u` | Load 500 newer messages at the top, or scroll up |
| `o` | Jump to offset: `12345` (all partitions) or `2:12345` (partition 2) |
| `t` | Jump to timestamp (Unix ms/seconds, RFC3339, or `2006-01-02 15:04:05`) |
| `b` / `g` / `r` | Earliest 500 / newest 500 / reload newest 500 |
| `G` | Jump to bottom of loaded messages (up to 5,000 kept in history) |
| `/` | Filter loaded keys/values |
| `enter` / `d` | Open message detail |
| `y` | Copy raw value |

In message detail: `f` cycles formats, `y`/`Y`/`x` copy formatted value / raw value / raw key, `w` saves to `kmaniac-<topic>-<partition>-<offset>.txt` (`0600`), `j`/`k`/`PgUp`/`PgDn` scroll, `esc` closes.

## Multi-cluster simulation

`testdata/simulation/` ships a Docker Compose environment with three KRaft clusters:

- `plain` — `localhost:19092`, no authentication;
- `scram` — `localhost:19093`, SASL/SCRAM-SHA-512 (`simulator` user);
- `kerberos` — `localhost:19094`, SASL/GSSAPI backed by MIT KDC (`127.0.0.1:88`), principal `kmaniac/ci@EXAMPLE.TEST`.

The setup script generates a local SCRAM password and keytabs (git-ignored), seeds topics (`orders`, `payments`, `audit-events`, `yaml-events`, `xml-events`, `raw-bytes`), and can continuously produce JSON, text, YAML, XML, and binary messages.

```bash
just build
./scripts/simulate.sh up
./kmaniac --config testdata/simulation/config.simulation.toml

./scripts/simulate.sh produce -interval 500ms   # continuous produce (Ctrl+C to stop)
./scripts/simulate.sh produce -count 5          # five produce cycles
./scripts/simulate.sh produce -context kerberos # single cluster only
./scripts/simulate.sh verify                    # read one message from every topic
./scripts/simulate.sh probe                     # probe plain, scram, and kerberos
./scripts/simulate.sh down                      # stop, keep volumes
./scripts/simulate.sh reset                     # stop and delete volumes/keytabs
```

Equivalent `just` recipes: `just sim-up`, `just sim-produce`, `just sim-verify`, `just sim-down`, `just sim-reset`.

## Development & CI/CD

Run `just` with no arguments to list all recipes:

```bash
just validate           # unit tests, race detector, go vet, CGO_ENABLED=0 build
just lint               # golangci-lint
just test-integration   # Docker Apache Kafka: probe, CRUD, live read, browse windows
just test-gssapi-e2e    # Docker MIT KDC + Kafka: keytab and password auth
just screenshots        # regenerate docs/*.png from the simulation stand
```

GitHub Actions workflows (`.github/workflows/`):

- **`test.yml`** (push to `main`, PRs): unit tests, race detector, `go vet`, `golangci-lint`, Docker integration & Kerberos e2e suites, cross-compilation for `linux/amd64` and `darwin/arm64`, and a GoReleaser snapshot build.
- **`release-bump.yml`** (manual): Actions → `release-bump` → choose `patch` / `minor` / `major`. Verifies green CI on `main`, computes and pushes the next `v*` tag (starting at `v0.0.1` if no tags exist), and dispatches `release.yml`.
- **`release.yml`** (tag `v*` or manual dispatch): runs GoReleaser (`.goreleaser.yaml`) to build static `linux/amd64` and `darwin/arm64` binaries, package `.tar.gz` archives with `README.md` and `config.example.toml`, generate `checksums.txt` and a changelog, and publish the GitHub Release. No extra secrets are required beyond `GITHUB_TOKEN`.

## Project layout

- `cmd/kmaniac` — CLI entry point, `probe`, `config check`, and TUI launcher.
- `cmd/kmaniac-sim` — simulation seeder/producer/verifier.
- `internal/app` — Bubble Tea model, tabs, history/live navigation, forms, and views.
- `internal/kafka` — Sarama config, GSSAPI, topic admin, window browsing, and service lifecycle.
- `internal/consume` — partition live streams and bounded range fetches.
- `internal/decode` — formatters and external command decoders.
- `internal/sr` — Schema Registry client and Avro/JSON Schema/Protobuf decoders.
- `internal/clipboard` — async-safe system clipboard, OSC 52, and `0600` export.
