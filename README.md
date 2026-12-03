# Fleet Management Platform (Real-Time Telemetry & Control)

A real-time fleet management system that ingests telemetry from thousands of
simulated vehicles over persistent gRPC streams, routes live control commands
to individual vehicles, and merges fleet-wide metrics into one view for
dashboard clients.

Built to explore distributed systems, gRPC streaming, and async backends
using **Rust** and **Go**.

## Demo

![Fleet TUI Demo](./demo.gif)

---

## Architecture

```
                     ┌──────────────────────────────────────────┐
                     │ fleet-tui / any HTTP client              │
                     │   GET  /vehicles/stream      (SSE)       │
                     │   GET  /metrics/stream        (SSE)       │
                     │   POST /vehicles/:id/command              │
                     └────────────────┬─────────────────────────┘
                                      │ HTTP
                     ┌────────────────▼─────────────────────────┐
                     │ control-api (Go, :8080)                  │
                     │   commands: try nodes until one has it   │
                     │   streams:  receive from all, merge,     │
                     │             drop stale, dedup by id      │
                     └───────┬──────────────────────┬───────────┘
                             │ gRPC                  │ gRPC
                 ┌───────────▼──────────┐   ┌────────▼───────────┐
  vehicles ──────▶ ingestion-1 (Rust)   │   │ ingestion-2 (Rust) │
  gRPC streams   │  :50051  metrics     │   │  :50052  metrics   │
                 │  in-memory state     │   │  in-memory state   │
                 └───────────▲──────────┘   └────────▲───────────┘
                             │                        │
                     ┌───────┴────────────────────────┴───────┐
                     │ vehicle-simulator (Go): 1000 vehicles   │
                     │ rendezvous-hash placement, jittered     │
                     │ reconnect backoff                       │
                     └─────────────────────────────────────────┘

  observability: prometheus :9091  ◀─ scrapes both nodes + control-api
                 grafana    :3000  ◀─ dashboards provisioned from repo
                 alertmanager :9093 ◀─ firing rules (dead node, stalled
                                       telemetry, command failures)
                 jaeger     :16686 ◀─ OTLP/gRPC traces, one waterfall
                                       across HTTP → gRPC
```

**Components**

| Component | Language | Role |
|---|---|---|
| `ingestion-server` | Rust (tokio) | Accepts one bidirectional stream per vehicle, keeps vehicle state, computes fleet metrics, exposes `/metrics` |
| `control-api` | Go (echo) | HTTP edge: command fan-out, metrics/vehicles fan-in, SSE endpoints, Prometheus, tracing |
| `vehicle-simulator` | Go | 1000 simulated vehicles: telemetry loop, HRW node placement, reconnect logic |
| `fleet-tui` | Go (bubbletea) | Terminal dashboard fed by the two SSE streams |
| `proto/` | Protobuf | Shared contract: `vehicle`, `control`, `metrics` services — codegen for both languages via `make generate` |

---

## Architectural decisions

### Rust for the ingestion hot path, Go for everything else

The ingestion server holds thousands of long-lived streams and updates state
on every telemetry tick — that's the hot path, and tokio/Rust gives
predictable latency with no GC pauses. The control API, simulator and TUI are
I/O-glue and UI code where Go's iteration speed and stdlib win.

**Trade-off:** two toolchains means protoc codegen for both sides and a
two-job CI matrix. **Alternative considered:** all-Go — simpler, one build,
and the honest answer is that Go could carry this load too. The polyglot split
was kept because it's the realistic shape of this kind of system (a perf-
sensitive data plane written close to the metal, a fast-moving control plane)
and it forces a clean gRPC contract between the two.

### gRPC bidirectional streaming for vehicles ↔ ingestion

One long-lived stream per vehicle carries telemetry up and commands down in
band. No polling, commands reach a vehicle in the same connection it already
has open.

**Alternatives:**
- **MQTT** — right protocol for this, but adds a broker as a piece of infra
  the project would then have to operate and integrate.
- **Kafka** — wrong shape: telemetry here is ephemeral state, not an event
  log worth replaying, and commands are point-to-point, not a topic.
- **HTTP polling** — simpler, but pays for itself nowhere: higher latency,
  constant request overhead, and no server-initiated commands.

**Trade-off:** persistent connections mean connection state, reconnects and
backoff — all of which the simulator implements (see below).

### SSE for dashboard clients, not WebSocket

The client-side data flow is server → client only; commands go over a plain
`POST`. SSE is just HTTP: works through proxies, `EventSource` reconnects for
free, no frame protocol to get wrong.

**Trade-off:** no client→server channel on the same connection — which this
app doesn't need. WebSocket would be the pick if commands were high-frequency
and interactive.

### Rendezvous (HRW) hashing for node placement

Each vehicle ranks nodes by `hrw(vehicle_id, node)` and connects to its
first choice, falling down the list on failure. No central allocator, no
shared placement table — every vehicle computes its own placement from the
node list alone.

**Why not the alternatives:**
- **Modulo hashing** (`id % n`) reshuffles almost every vehicle when the node
  count changes — a node death would move nearly the whole fleet.
- **Sticky load balancer** — adds a piece of infra whose own failure becomes
  your outage.
- **Consistent hashing** — equivalent properties, but HRW is ~15 lines,
  trivially correct, and hands you the full fallback order for free (the
  "try the next node" behavior falls out of the sort).

The cost of a node death is exactly its own share (~1/N of the fleet).

### Control API: try-each fan-out, per-node fan-in — no broker

- **Commands** are sent down each node's control stream in HRW order until
  one reports the vehicle found. Correct without any node knowing where any
  other node's vehicles are.
- **Metrics and vehicles** are streamed from every node simultaneously and
  merged into one view for each SSE client.

**Why no gRPC load balancer in front of the nodes:** a typical LB picks one
backend per connection — but fan-in *needs to see every node at once* to
merge them, and fan-out *needs to try nodes until one holds the vehicle*.
Routing each request to a single random backend would either hide half the
fleet or make command delivery a coin flip. The per-node connection pool with
HRW ordering is the load balancer here, implemented at the layer that has the
required knowledge. **When an LB becomes the right answer:** if the edge only
ever needed *a* healthy node (e.g. a stateless query API with no cross-node
merge), a gRPC/HTTP LB plus health checks would delete this whole section —
and it's what I'd reach for first at that point.

**Why no message broker (NATS/Kafka) or shared store (Redis/etcd):** the
fan-in is ~100 lines of Go with no external dependency to operate. A broker
would be justified by cross-node communication patterns the system doesn't
have yet — this is the smallest thing that's correct.

**The merge is where the bugs live**, and two real ones were found and fixed
under live failover testing:
1. a dead node's last snapshot stayed in the merge forever, double-counting
   its vehicles for the entire outage — now dropped the moment its stream
   breaks;
2. node snapshots were concatenated without dedup, so a vehicle present in
   both stores appeared twice — now deduped by id, online copy wins, then
   newest telemetry.

Both have regression tests (`TestFanInDropsNodeThatStopsSending`,
`TestMergeVehiclesDeduplicatesAcrossNodes`), proven to fail with the fix
removed.

### In-memory state, no persistence

Vehicle state lives in a `HashMap` per node; a restart is a clean slate.
**Trade-off:** no durability, no history. Acceptable for a telemetry demo —
if history mattered, the next step is an append-only log or a real store
behind the same interface, not a rewrite.

### Observability is part of the design

- **Metrics**: Prometheus histograms/counters on both services (request
  latency, stream reconnects, active connections, command results)
- **Tracing**: OpenTelemetry context propagates HTTP → gRPC into Jaeger; the
  exporter fails softly — Jaeger down means no traces, not a dead service
- **Logs**: structured key/value; every request line carries `request_id`
  and `trace_id` so a log line ties back to a trace
- **Alerting**: Prometheus rules + Alertmanager for dead services, stalled
  telemetry and command failures
- **Dashboards as code**: the Grafana dashboard is provisioned from the repo,
  not hand-built in the UI

### Self-healing on failure

When a node dies: vehicles reconnect to their next HRW choice with jittered
exponential backoff (500 ms → 30 s cap, full jitter — avoids a thundering
herd when the node comes back); commands skip dead nodes; SSE clients keep
receiving the surviving merge. When it returns, vehicles stay where they are
until their stream breaks — a live fleet isn't reshuffled for symmetry.

---

## Features

- **Bidirectional gRPC streaming**: telemetry up, commands down, per vehicle
- **Live command routing**: `PING`, `UPDATE_RATE`, `SHUTDOWN` to any vehicle
- **Fleet metrics**: active vehicles, low battery, avg speed, avg engine temp
- **SSE streaming**: `/metrics/stream`, `/vehicles/stream` for any HTTP client
- **Two-node ingestion** with rendezvous hashing and automatic failover
- **Observability**: Prometheus, Grafana, Jaeger, Alertmanager — all in compose
- **Graceful shutdown**: connection draining and resource cleanup
- **CI**: `rustfmt` + `clippy -D warnings` + `cargo test`, and `gofmt`/`vet`/
  `test` across all three Go modules

---

## Getting Started

### Prerequisites

- Rust toolchain, Go, `protoc` with the Go plugins:

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```

Regenerate protobuf code after editing `proto/`:

```bash
make generate
```

### 1. Start the ingestion server

```bash
cd ingestion-server && cargo run
```

- gRPC: `0.0.0.0:50051`, metrics: `http://0.0.0.0:9090/metrics`
- `RUST_LOG` changes the log level (defaults to `info`)

### 2. Start the control API

```bash
cd control-api && go run .
```

Listens on `:8080`.

### 3. Start the vehicle simulator

```bash
cd vehicle-simulator && go run .
```

Ramps up 1000 vehicles in batches.

### 4. Start the TUI (optional)

```bash
cd fleet-tui && go run .
```

### 5. Observability stack

```bash
docker compose up -d
```

- **Prometheus**: http://localhost:9091
- **Grafana**: http://localhost:3000 (admin/admin)
- **Jaeger**: http://localhost:16686
- **Alertmanager**: http://localhost:9093

Traces export over OTLP/gRPC to `localhost:4317`. With Jaeger down the
services still run — they just stop producing traces.

`make run` starts ingestion, control-api, simulator and TUI in one go
(macOS/Linux only — it uses `lsof`/`kill`).

---

## Running with two ingestion nodes

Both the control API and the simulator take a comma-separated node list
(see `.env.example`):

```bash
export INGESTION_NODES=localhost:50051,localhost:50052
```

Defaults to `localhost:50051`, so the single-node flow above is unchanged.

```bash
docker compose up -d --build ingestion-1 ingestion-2
INGESTION_NODES=localhost:50051,localhost:50052 go run ./control-api
INGESTION_NODES=localhost:50051,localhost:50052 go run ./vehicle-simulator
```

Prometheus scrapes both containers (`ingestion-1:9090`, `ingestion-2:9090`),
so a host-run ingestion server is not scraped.

### Failover demo

```bash
docker stop ingestion-1
```

- vehicles reconnect to `ingestion-2` within the backoff window
- commands still return 200 (fan-out skips the dead node)
- the `IngestionDown` alert fires after 1 minute
- the TUI keeps showing the full fleet (fan-in drops the dead node's stale
  snapshot instead of double-counting it)

```bash
docker start ingestion-1
```

Vehicles already streaming on `ingestion-2` stay there; stop `ingestion-2`
next and the whole fleet migrates back to `ingestion-1`.

---

## Testing

```bash
# Rust
cd ingestion-server && cargo fmt --check && cargo clippy -- -D warnings && cargo test

# Go (each module)
cd <control-api|vehicle-simulator|fleet-tui> && gofmt -l . && go vet ./... && go test ./...
```

CI runs the same on every push to `main`.

---

## Known limitations

- **No persistence** — restarting a node loses its vehicle state (by design,
  see above; stale rows are dropped at the merge, not at the source).
- **Single control-api instance** — no replicas, so it's a single point of
  failure for dashboards and commands.
- **Simulator quirks**: vehicle batteries drain and the fleet silently
  attritions in minutes, and `main` deadlocks (`select {}`) once the fleet is
  empty instead of exiting cleanly. Both are pre-existing simulator issues,
  not platform issues.
- **No auth** — nothing stops a client from posting commands; fine for a
  demo, not for production.

## What I'd add next

- Persistence behind the ingestion state store (append-only log or RocksDB)
- Control-api replicas with shared fan-in state, or move fan-in to the edge
- An eviction policy in the ingestion store so stale rows die at the source
- Simple token auth on the command endpoint
