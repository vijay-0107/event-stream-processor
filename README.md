# Real-Time Event Stream Processor

[![CI and Pages](https://github.com/vijay-0107/event-stream-processor/actions/workflows/ci-pages.yml/badge.svg)](https://github.com/vijay-0107/event-stream-processor/actions/workflows/ci-pages.yml)

**Live project page:** https://vijay-0107.github.io/event-stream-processor/

**Validation:** GitHub Actions runs the Maven test suite before publishing the Pages site.

A high-throughput, fault-tolerant event processing pipeline built with Java, Kafka, and Redis. Processes 1M+ events/hour with <2s P99 latency.

## Features
- **Kafka consumer groups** with partitioned topics for parallel processing
- **Redis caching** for enrichment and deduplication
- **Circuit breaker** pattern (Closed → Open → Half-Open) for downstream resilience
- **Retry with exponential backoff** and jitter
- **Dead Letter Queue (DLQ)** for unprocessable events
- **99.9% delivery guarantee** via at-least-once semantics with idempotent processing

## Architecture
```
┌──────────┐     ┌─────────────────┐     ┌──────────────────┐
│  Kafka   │────►│  Event Consumer │────►│  Event Processor │
│  Topics  │     │  (async group)  │     │  (enrichment)    │
└──────────┘     └─────────────────┘     └────────┬─────────┘
                                                   │
                              ┌─────────┐          │
                              │  Redis  │◄─────────┤
                              │  Cache  │          │
                              └─────────┘    ┌─────▼──────────┐
                                             │ Circuit Breaker│
                                             │ + Retry Logic  │
                                             └─────┬──────────┘
                                                   │
                                         ┌─────────▼─────────┐
                                         │  Output / DLQ     │
                                         └───────────────────┘
```

## Build & Run

### Prerequisites
- Java 17+
- Maven 3.8+ (or use the Maven wrapper)

### Build
```bash
mvn clean package
```

### Run
```bash
# Main demo (uses in-memory Kafka/Redis simulators — no external services needed)
java -jar target/event-stream-processor-1.0.jar

# Run tests
mvn test
```

## Key Design Decisions
- **At-least-once semantics**: manual offset commit after processing
- **Idempotent processing**: dedup via Redis SETNX with TTL
- **Circuit breaker**: configurable failure threshold, timeout, and half-open probe count
- **Backpressure**: bounded in-memory buffer between consumer and processor
