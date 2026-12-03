# Fleet Management Platform (Real-Time Telemetry & Control)

A real-time fleet management system that ingests telemetry from thousands of simulated vehicles, allows live control commands, and streams aggregated fleet metrics to clients.

Built to explore distributed systems, gRPC streaming, and async backends using **Rust** and **Go**.

## Demo

![Fleet TUI Demo](./demo.gif)

---

## Features

### Bidirectional gRPC Streaming
- **Vehicles stream telemetry** to the ingestion server.
- **Server streams commands** back to individual vehicles.

### Live Command Routing
- Target a specific vehicle with the following commands:
  - `PING`
  - `UPDATE_RATE`
  - `SHUTDOWN`

### Vehicle Registry
- Tracks connected vehicles using async-safe structures.

### Fleet-Wide Metrics
- **Active vehicles**
- **Low battery vehicles**
- **Average speed and engine temperature**

### Metrics Streaming via SSE
- HTTP clients receive live fleet updates via Server-Sent Events (SSE).

### Observability
- **Metrics** from both services: Prometheus histograms and counters (ingestion + control API)
- **Structured logging**: key/value logs; every control-api request line carries `request_id` and `trace_id`
- **Distributed tracing**: OpenTelemetry → Jaeger, one waterfall across HTTP → gRPC
- **Alerting**: Prometheus rules + Alertmanager covering dead services, stalled telemetry and command failures
- **Dashboards as code**: the Grafana dashboard is provisioned from the repo, not hand-built in the UI
- **Health endpoints**: `GET /health` on every service

### Graceful Shutdown
- **Clean server termination** with proper connection draining
- **Resource cleanup** preventing memory leaks

### Self-Healing Fleet
- **Reconnect with jittered exponential backoff** when an ingestion node dies
- **Rendezvous hashing** places each vehicle on a preferred node; a dead node only moves its own share
- **Command fan-out**: the control API tries every node until one has the vehicle
- **Stream fan-in**: metrics from all nodes are merged into one fleet view for SSE clients

### Multi-Language System
- **Rust**: Ingestion and metrics server
- **Go**: Vehicle simulator and control API

### System Components
- **Rust** → Ingestion + metrics engine (high-performance async processing)
- **Go** → Vehicle simulator + control API
- **Go (TUI)** → Real-time terminal dashboard for monitoring and control

---

## Example Metrics

- Active vehicles
- Low battery vehicles
- Average speed
- Average engine temperature

---

## Getting Started

Follow these steps to get the system running locally:

## 1. Install golang grpc packages

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```

### 2. Start Ingestion Server
To run the ingestion server (written in **Rust**), execute the following command:

```bash
cargo run
```

The server will start on:
- **gRPC server**: `0.0.0.0:50051`
- **Metrics server**: `http://0.0.0.0:9090/metrics`

### 3. Start Control API
To run the control API (written in Go), execute the following command:

```bash
go run main.go
```

### 4. Start Vehicle Simulator
To start the vehicle simulator (also written in Go), execute the following command:

```bash
go run main.go
```

### 5. Monitor with Prometheus, Grafana, Jaeger & Alertmanager

```bash
docker-compose up -d
```

Access the dashboards:
- **Prometheus**: http://localhost:9091
- **Grafana**: http://localhost:3000 (admin/admin)
- **Jaeger** (traces): http://localhost:16686
- **Alertmanager**: http://localhost:9093

Traces are exported over OTLP/gRPC to `localhost:4317`. The exporter fails
softly: with Jaeger down the services still run, they just stop producing traces.
Set `RUST_LOG` to change the ingestion log level (defaults to `info`).

---

## Running with two ingestion nodes

Both the control API and the simulator take a comma-separated node list:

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
- the TUI keeps showing the full fleet (fan-in merges what's left)

```bash
docker start ingestion-1
```

Vehicles already streaming on `ingestion-2` stay there; stop `ingestion-2`
next and the whole fleet migrates back to `ingestion-1`.

