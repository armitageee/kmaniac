set shell := ["bash", "-cu"]

_default:
    @just --list

# Run all unit tests
test:
    go test ./...

# Run race detector on concurrent packages
race:
    go test -race ./internal/app ./internal/consume ./internal/decode

# Run go vet
vet:
    go vet ./...

# Run golangci-lint
lint:
    go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0 run ./...

# Build the kmaniac binary without CGO
build:
    CGO_ENABLED=0 go build -o kmaniac ./cmd/kmaniac

# Install the binary to ~/.local/bin (version = current commit)
install:
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$(git rev-parse --short HEAD)" -o "{{ home_directory() }}/.local/bin/kmaniac" ./cmd/kmaniac
    @kmaniac version

# Run unit tests, race detector, vet and build
validate: test race vet build

# Run Apache Kafka integration tests in Docker
test-integration:
    ./scripts/test-integration.sh

# Run Kerberos/GSSAPI e2e tests with MIT KDC in Docker
test-gssapi-e2e:
    ./scripts/test-gssapi-e2e.sh

# Start the 3-cluster simulation stand and seed topics
sim-up:
    ./scripts/simulate.sh up

# Create mock ACLs (idempotent; plain cluster has an authorizer, others are skipped)
sim-acls:
    ./scripts/simulate.sh acls

# Produce sample messages to all simulation clusters
sim-produce:
    ./scripts/simulate.sh produce

# Read back sample messages from every simulation topic
sim-verify:
    ./scripts/simulate.sh verify

# Stop the simulation stand (keep data volumes)
sim-down:
    ./scripts/simulate.sh down

# Stop the simulation stand and delete volumes/keytabs
sim-reset:
    ./scripts/simulate.sh reset

# Regenerate README screenshots in docs/ from the live simulation stand
screenshots:
    ./scripts/screenshots.sh
