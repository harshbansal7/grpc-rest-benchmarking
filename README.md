# gRPC vs REST Benchmark (Go)

A Go implementation that compares four transport modes using the **NASA Meteorite Landings** dataset (~1 000 records, ~247 KB JSON / ~180 KB Protobuf).  

Inspired by the .NET reference in `../RESTvsGRPC`, this project benchmarks complete end‑to‑end latency and wire payload size across four transport modes.

---

## Transport modes

| Mode                     | Protocol      | Encoding | Port |
|--------------------------|---------------|----------|------|
| REST HTTP/1.1 JSON       | HTTP/1.1      | JSON     | 8081 |
| REST HTTP/2 + TLS JSON   | HTTP/2 (TLS)  | JSON     | 8443 |
| REST HTTP/2 + TLS Protobuf| HTTP/2 (TLS) | Protobuf | 8443 |
| gRPC + TLS Protobuf      | gRPC (HTTP/2 TLS) | Protobuf | 50052 |

---

## Metrics recorded per iteration

| Metric | Description |
|--------|-------------|
| **Total** | Wall‑clock time from request start → first usable byte of the response. *Only this value is reported; serialization, network, and deserialization sub‑events are no longer broken out.* |
| **Wire**  | Number of bytes sent on the wire for the request (POST bodies) or the response. For POSTs this is the size of the request payload; for GETs it is the size of the response body. |

> **Why no SerTime / DeserTime / NetworkTime?**  
> At the user’s request those per‑component measurements were removed. The benchmark now focuses on *whole‑operation* latency and payload size only.

---

## Cache‑busting (UUID)

To prevent any URL‑keyed or in‑memory cache from collapsing distinct runs into a single hit, every request carries a unique **16‑character hex UUID** (`rid=` for GET, `X-Request-ID` header for POST/gRPC). The server echoes this value back as `X-Request-ID` so you can verify each response is fresh.

---

## Prerequisites

- Go 1.21+  
- `protoc` (only needed if you regenerate `.proto` files)

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```

---

## Quick start

### 1 – Start the server

```bash
cd examples/benchmark
go run ./server --data=data/meteorite_landings.json
```

Expected output:

```
server: loaded 1000 landings  |  JSON 246.94 KB  |  Proto 179.xx KB
server: HTTP/1.1 listening on :8081
server: HTTP/2 + TLS listening on :8443
server: gRPC listening on :50052
```

### 2 – Run the benchmark (in a separate terminal)

```bash
cd examples/benchmark
go run ./benchmark --warmup=5 --iterations=50 --concurrency=4
```

#### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--warmup` | `5` | Sequential iterations discarded before measuring. |
| `--iterations` | `50` | Measured iterations per mode. |
| `--concurrency` | `1` | How many goroutines fire requests *simultaneously*. |
| `--data` | `data/meteorite_landings.json` | Path to the JSON dataset. |
| `--csv` | `benchmark_results.csv` | CSV output path (empty to skip). |
| `--server` | `localhost` | Hostname of the server. |
| `--no-charts` | `false` | Skip `ntcharts` braille graphs (CI / narrow terminals). |

---

## CLI latency charts

After the summary tables, a braille time‑series chart is printed for each **operation** (`GET` and `POST`) using [`ntcharts`](https://github.com/NimbleMarkets/ntcharts).  

- **X axis**: synthetic clock advancing 1 second per iteration (time‑resolution of the chart).  
- **Y axis**: end‑to‑end latency in milliseconds.  

Use `--no-charts` when stdout is not Unicode‑capable or you only need numeric results.

---

## Fair comparison between modes

The benchmark employs a fresh connection for every transport mode:

- **HTTP/1.1 & HTTP/2+TLS**: `http.Client.CloseIdleConnections()` is called before each mode so the next request builds a *new* TCP+TLS+HTTP/2 session.  
- **gRPC**: the client connection is closed and redialed before each gRPC benchmark so POST never reuses GET’s HTTP/2 stream.

This guarantees that early‑mode handshakes cannot be amortised across later modes.

---

## Sample output

```
GET large payload  |  1000 records  |  50 iterations  |  concurrency 4

╔═════════════════════════════════════╦════════════╦════════════╦════════════╦════════════╦════════════╦═══════════╗
║ Mode                               ║ Mean Total ║ p50 Total  ║ p95 Total  ║ Min        ║ Max        ║ Wire Size ║
╠═════════════════════════════════════╬════════════╬════════════╬════════════╬════════════╬════════════╬═══════════╣
║ HTTP/1.1  JSON                     ║  7.23 ms   ║  7.09 ms   ║  8.68 ms   ║  5.78 ms   ║  9.48 ms   ║ 230.20 KB ║
║ HTTP/2+TLS JSON                    ║  7.17 ms   ║  7.21 ms   ║  7.41 ms   ║  6.66 ms   ║  7.41 ms   ║ 230.20 KB ║
║ HTTP/2+TLS Protobuf                ║  2.98 ms   ║  2.27 ms   ║  3.86 ms   ║  2.27 ms   ║  3.86 ms   ║ 95.54 KB  ║
║ gRPC+TLS Protobuf                  ║  2.80 ms   ║  2.64 ms   ║  3.51 ms   ║  2.64 ms   ║  3.51 ms   ║ 95.54 KB  ║
╚═════════════════════════════════════╩════════════╩════════════╩════════════╩════════════╩════════════╩═══════════╝

POST large payload  |  1000 records  |  50 iterations  |  concurrency 4

╔═════════════════════════════════════╦════════════╦════════════╦════════════╦════════════╦════════════╦═══════════╗
║ Mode                               ║ Mean Total ║ p50 Total  ║ p95 Total  ║ Min        ║ Max        ║ Wire Size ║
╠═════════════════════════════════════╬════════════╬════════════╬════════════╬════════════╬════════════╬═══════════╣
║ HTTP/1.1  JSON                     ║  7.64 ms   ║  6.55 ms   ║  9.48 ms   ║  5.98 ms   ║  9.48 ms   ║ 230.20 KB ║
║ HTTP/2+TLS JSON                    ║  8.81 ms   ║  8.55 ms   ║  9.24 ms   ║  8.02 ms   ║  9.24 ms   ║ 230.20 KB ║
║ HTTP/2+TLS Protobuf                ║  2.83 ms   ║  3.26 ms   ║  3.31 ms   ║  1.60 ms   ║  3.31 ms   ║ 95.54 KB  ║
║ gRPC+TLS Protobuf                  ║  3.00 ms   ║  2.71 ms   ║  3.29 ms   ║  2.71 ms   ║  3.29 ms   ║ 95.54 KB  ║
╚════════════════════════════════════╩════════════╩════════════╩════════════╩════════════╩════════════╩═══════════╝
```

All times are **end‑to‑end**; latency values are displayed in milliseconds, and wire size is shown in a human‑readable format (B, KB, MB).

---

## Regenerating the protobuf files

```bash
cd examples/benchmark
protoc --proto_path=proto \
  --go_out=. --go_opt=module=google.golang.org/grpc/examples/benchmark \
  --go-grpc_out=. --go-grpc_opt=module=google.golang.org/grpc/examples/benchmark \
  proto/meteorite.proto
```

---

## Project structure

```
benchmark/
├── go.mod
├── README.md
├── data/
│   └── meteorite_landings.json                # NASA open dataset (~1 000 records)
├── proto/
│   └── meteorite.proto                        # Protobuf schema
├── pb/
│   └── meteorite/
│       ├── meteorite.pb.go                   # Generated message types
│       └── meteorite_grpc.pb.go              # Generated service stubs
├── internal/
│   ├── model/
│   │   └── meteorite.go                     # JSON‑compatible Go structs
│   └── loader/
│       └── loader.go                        # JSON loading + proto conversion
├── server/
│   └── main.go                               # HTTP/1.1 + HTTP/2 + gRPC servers
└── benchmark/
    └── main.go                               # Benchmark runner + metrics output
```
