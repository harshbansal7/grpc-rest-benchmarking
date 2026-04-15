# gRPC vs REST Benchmark (Go)

A Go implementation of the transport comparison benchmark using the **NASA Meteorite Landings** dataset (~1 000 records, ~247 KB JSON / ~180 KB Protobuf).

Inspired by the .NET reference in `../RESTvsGRPC`, this project adds per-iteration metrics for **serialisation time**, **deserialisation time**, **network time**, and **wire payload size** across four transport modes.

## Transport modes

| Mode | Protocol | Encoding | Port |
|---|---|---|---|
| REST HTTP/1.1 JSON | HTTP/1.1 plaintext | JSON | 8081 |
| REST HTTP/2 JSON | HTTP/2 cleartext (h2c) | JSON | 8082 |
| REST HTTP/2 Protobuf | HTTP/2 cleartext (h2c) | Protocol Buffers | 8082 |
| gRPC Protobuf | HTTP/2 (gRPC framing) | Protocol Buffers | 50052 |

## Metrics recorded per iteration

| Metric | Description |
|---|---|
| `SerTime` | Time to `json.Marshal` / `proto.Marshal` the **request** body |
| `NetworkTime` | Wall time from first byte sent → last byte received |
| `DeserTime` | Time to `json.Unmarshal` / `proto.Unmarshal` the **response** body |
| `TotalTime` | `SerTime + NetworkTime + DeserTime` |
| `WireBytes` | Response body length in bytes (request body for POST) |

> **gRPC note:** gRPC handles serialisation internally.  
> `SerTime` and `DeserTime` are approximated by running `proto.Marshal` /
> `proto.Unmarshal` manually outside the call — the values are accurate
> for the same data but not measured inside the gRPC stack.  
> `WireBytes` is captured via a `grpc/stats` handler (`InPayload.WireLength`).

## Prerequisites

- Go 1.21+
- `protoc` (only needed to regenerate the proto files)

```
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```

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
server: HTTP/2 h2c listening on :8082
server: gRPC listening on :50052
```

### 2 – Run the benchmark (in a separate terminal)

```bash
cd examples/benchmark
go run ./benchmark --warmup=5 --iterations=50
```

### Flags

| Flag | Default | Description |
|---|---|---|
| `--warmup` | `5` | Iterations discarded before measuring |
| `--iterations` | `50` | Measured iterations per mode |
| `--data` | `data/meteorite_landings.json` | Dataset path |
| `--csv` | `benchmark_results.csv` | CSV output path (empty to skip) |
| `--server` | `localhost` | Server hostname |
| `--no-charts` | `false` | Skip [ntcharts](https://github.com/NimbleMarkets/ntcharts) braille graphs (CI / narrow terminals) |

## CLI latency charts

After the summary tables, the benchmark prints one **braille time-series** chart per mode (GET and POST sections) using [`ntcharts`](https://github.com/NimbleMarkets/ntcharts) (`linechart/timeserieslinechart`). The **Y** axis is end-to-end latency in milliseconds. The **X** axis uses a synthetic clock with **one second per iteration** (the library’s time axis has second resolution; iteration index still lines up 1:1 with each sample).

Use `--no-charts` when stdout is not a Unicode-capable terminal or you only need the numeric table and CSV.

## Fair comparison between modes

The benchmark uses one shared `http.Client` per scheme (HTTP/1.1 and HTTPS/HTTP2). Without resetting, the **second** HTTPS mode (e.g. HTTP/2 + TLS Protobuf) could reuse the TCP+TLS+HTTP/2 connection built for the first (HTTP/2 + TLS JSON), making Protobuf look artificially fast on early iterations.

Before **each** mode, the runner calls `http.Client.CloseIdleConnections()` so the next request establishes a **new** connection (warmup then amortizes handshake within that mode only). For gRPC, the client is **closed and redialed** before each gRPC benchmark so POST does not reuse GET’s HTTP/2 connection.

## Sample output

```
  GET large payload  |  1000 records  |  50 measured iterations

╔══════════════════════════╦════════════╦════════════╦════════════╦════════════╦════════════╦════════════╦═══════════╗
║ Mode                     ║ Mean Total ║ p50 Total  ║ p95 Total  ║ Mean Net   ║ Mean Ser   ║ Mean Deser ║ Wire Size ║
╠══════════════════════════╬════════════╬════════════╬════════════╬════════════╬════════════╬════════════╬═══════════╣
║ HTTP/1.1  JSON           ║  12.34 ms  ║  11.20 ms  ║  18.50 ms  ║   9.20 ms  ║   0.00 ms  ║   3.14 ms  ║ 246.94 KB ║
║ HTTP/2    JSON           ║  10.12 ms  ║   9.80 ms  ║  14.20 ms  ║   7.80 ms  ║   0.00 ms  ║   2.32 ms  ║ 246.94 KB ║
║ HTTP/2    Protobuf       ║   8.45 ms  ║   8.10 ms  ║  11.40 ms  ║   7.20 ms  ║   0.00 ms  ║   1.25 ms  ║ 179.xx KB ║
║ gRPC      Protobuf       ║   7.92 ms  ║   7.60 ms  ║  10.20 ms  ║   6.90 ms  ║   0.05 ms  ║   1.02 ms  ║ 179.xx KB ║
╚══════════════════════════╩════════════╩════════════╩════════════╩════════════╩════════════╩════════════╩═══════════╝
```

Results are also written to `benchmark_results.csv` for charting.

## Regenerating the protobuf files

```bash
cd examples/benchmark
protoc --proto_path=proto \
  --go_out=. --go_opt=module=google.golang.org/grpc/examples/benchmark \
  --go-grpc_out=. --go-grpc_opt=module=google.golang.org/grpc/examples/benchmark \
  proto/meteorite.proto
```

## Project structure

```
benchmark/
├── go.mod
├── README.md
├── data/
│   └── meteorite_landings.json       # NASA open dataset (~1 000 records)
├── proto/
│   └── meteorite.proto               # Protobuf schema
├── pb/
│   └── meteorite/
│       ├── meteorite.pb.go           # Generated message types
│       └── meteorite_grpc.pb.go      # Generated service stubs
├── internal/
│   ├── model/
│   │   └── meteorite.go              # JSON-compatible Go structs
│   └── loader/
│       └── loader.go                 # JSON loading + proto conversion
├── server/
│   └── main.go                       # HTTP/1.1 + HTTP/2 + gRPC servers
└── benchmark/
    └── main.go                       # Benchmark runner + metrics output
```
