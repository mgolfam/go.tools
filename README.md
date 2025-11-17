# Go.Tools - Advanced Observability & Monitoring Platform

A comprehensive Go library implementing 100+ advanced monitoring, telemetry, observability, and reliability patterns for mission-critical systems (airlines, banking, exchanges, trading platforms, payment gateways).

## Features

### A. Observability Architecture (Tasks 1-20)
- Unified observability platform (metrics, logs, traces, events, profiles)
- OpenTelemetry pipeline with custom collectors
- High-cardinality-safe metrics ingestion
- Adaptive sampling algorithms
- Multi-tenant telemetry isolation
- Real-time anomaly detection
- Distributed event logging with causal ordering
- Service dependency graph generation

### B. Metrics Engineering (Tasks 21-35)
- Per-request latency histograms
- Custom aggregations (quantile, EWMA, sliding windows)
- High-load metric push gateway (>500k metrics/sec)
- Runtime metrics enhancement
- SLA evaluation with historical replay
- CPU throttling detection

### C. Logging & Event Pipelines (Tasks 36-55)
- Structured logging standard
- PII/PCI/GDPR log redaction
- Log storm handling
- Dynamic log routing and sampling
- Tamper-evident logging (hash chains)
- Log correlation via trace IDs

### D. Distributed Tracing (Tasks 56-75)
- End-to-end distributed tracing
- Trace-based latency heatmaps
- Baggage propagation (gRPC, HTTP2, HTTP3, MQ)
- N+1 query detection
- Multi-region trace synchronization
- Trace-driven load balancing

### E. SLO & Reliability (Tasks 76-90)
- Per-endpoint SLO tracking
- Error budget management
- Synthetic monitoring
- Chaos engineering experiments
- MTBF/MTTR modeling
- SLO burn-rate alerts

### F. Performance & Capacity (Tasks 91-100)
- p99/p99.9 latency prediction
- Load-aware autoscaling
- Memory fragmentation monitoring
- Network jitter detection
- Real-time system pressure index

## Project Structure

```
go.tools/
├── observability/      # Tasks 1-20: Observability platform
├── metrics/           # Tasks 21-35: Metrics engineering
├── logging/           # Tasks 36-55: Logging pipelines
├── tracing/           # Tasks 56-75: Distributed tracing
├── reliability/       # Tasks 76-90: SLO & reliability
├── performance/       # Tasks 91-100: Performance monitoring
├── pkg/              # Shared utilities
├── cmd/              # CLI tools and demos
└── examples/         # Usage examples
```

## Installation

```bash
go get github.com/mgolfam/go.tools
```

## Quick Start

See `/examples` directory for detailed usage examples.

## Testing

```bash
# Run all tests
go test ./...

# Run with race detector
go test -race ./...

# Run benchmarks
go test -bench=. ./...
```

## License

MIT
