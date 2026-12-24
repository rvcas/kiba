# Kiba command orchestration
set shell := ["bash", "-euo", "pipefail", "-c"]

bin_dir := "bin"
engine_src := "src"
engine_bin := bin_dir + "/kiba-engine"
gateway_bin := bin_dir + "/kiba-gateway"
cli_bin := bin_dir + "/kibactl"
operator_bin := bin_dir + "/kiba-operator"

# Show available recipes
default:
    @just --list

# Build all binaries (dev)
build: build-engine build-gateway build-cli build-operator

# Build all binaries (release / optimized)
build-release: build-engine-release build-gateway-release build-cli-release build-operator-release

# Build the Odin OLAP engine (dev)
build-engine:
    mkdir -p {{bin_dir}}
    odin build {{engine_src}} -out:{{engine_bin}} -o:minimal -vet

# Build the Odin OLAP engine (optimized)
build-engine-release:
    mkdir -p {{bin_dir}}
    odin build {{engine_src}} -out:{{engine_bin}} -o:speed -no-bounds-check -microarch:native

# Build the Go services gateway with embedded Web UI (dev)
build-gateway: ui-build
    mkdir -p {{bin_dir}}
    go build -o {{gateway_bin}} ./cmd/kiba-gateway

# Build the Go services gateway with embedded Web UI (optimized, stripped)
build-gateway-release: ui-build
    mkdir -p {{bin_dir}}
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o {{gateway_bin}} ./cmd/kiba-gateway

# Build the kibactl CLI (dev)
build-cli:
    mkdir -p {{bin_dir}}
    go build -o {{cli_bin}} ./cmd/kibactl

# Build the kibactl CLI (optimized, stripped)
build-cli-release:
    mkdir -p {{bin_dir}}
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o {{cli_bin}} ./cmd/kibactl

# Install Vite+ Web UI dependencies via pnpm
ui-install:
    cd ui && pnpm install --frozen-lockfile

# Run the Vite+ Web UI dev server (proxies /v1/*, /healthz, /metrics to localhost:8080)
ui-dev:
    cd ui && pnpm run dev

# Format, lint, and type-check the Vite+ Web UI (Oxlint + Oxfmt + tsrs)
ui-check:
    cd ui && pnpm run check

# Build the Vite+ Web UI into internal/ui/dist for //go:embed
ui-build:
    cd ui && pnpm run build

# Build the Go Kubernetes operator (dev)
build-operator:
    mkdir -p {{bin_dir}}
    cd deploy/operator && go build -o ../../{{operator_bin}} ./cmd/kiba-operator

# Build the Go Kubernetes operator (optimized, stripped)
build-operator-release:
    mkdir -p {{bin_dir}}
    cd deploy/operator && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o ../../{{operator_bin}} ./cmd/kiba-operator

# Run all unit test suites (Odin engine, Go services/SDK, K8s operator, and TS/Python SDKs)
test: test-engine test-services test-operator test-sdks

# Run Odin engine tests across all packages
test-engine:
    odin test {{engine_src}} -all-packages -vet

# Run Go services tests
test-services:
    go test -race -count=1 ./...

# Run Kubernetes operator tests
test-operator:
    cd deploy/operator && go test -race -count=1 ./...

# Run TypeScript and Python KPLN v1 SDK parity & client tests
test-sdks:
    cd sdk/typescript && node --experimental-strip-types --test test/kplan.test.ts
    cd sdk/python && python3 -m unittest discover -s tests -v

# Build Odin engine and run live 3-shard Go gateway <-> Odin shard cluster integration tests
test-cluster: build-engine
    KIBA_ENGINE_BIN=$PWD/{{engine_bin}} go test -v -race -count=1 ./internal/cluster/... ./cmd/kiba-gateway/...

# Run live Kubernetes end-to-end tests in a local kind cluster (requires docker, kind, kubectl, helm, jq)
test-k8s:
    ./deploy/scripts/e2e-kind.sh

# Type-check Odin, vet Go, and run Vite+ UI checks without emitting binaries
check:
    odin check {{engine_src}} -vet
    go vet ./...
    cd deploy/operator && go vet ./...
    cd ui && pnpm run check

# Run the Odin engine binary
run-engine *args: build-engine
    ./{{engine_bin}} {{args}}

# Run the Go gateway binary
run-gateway *args: build-gateway
    ./{{gateway_bin}} {{args}}

# Run the release-optimized .kseg v1 benchmark (default: 1,000,000 rows)
bench rows="1000000": build-engine-release
    ./{{engine_bin}} bench {{rows}}

# Run the durable on-disk WAL + mmap multi-segment shard benchmark (default: 1,000,000 rows)
bench-shard rows="1000000": build-engine-release
    ./{{engine_bin}} bench-shard {{rows}}

# Run the KQL / KPLN v1 query engine benchmark (default: 1,000,000 rows)
bench-kql rows="1000000": build-engine-release
    ./{{engine_bin}} bench-kql {{rows}}

# Remove build artifacts
clean:
    rm -rf {{bin_dir}}
    find internal/ui/dist -mindepth 1 ! -name '.gitkeep' -delete 2>/dev/null || true
