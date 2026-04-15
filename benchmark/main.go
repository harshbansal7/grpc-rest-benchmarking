// Command benchmark measures and compares four transport modes side-by-side:
//
//	REST HTTP/1.1      JSON       (plaintext)
//	REST HTTP/2 + TLS  JSON       (ALPN-negotiated HTTP/2 over TLS)
//	REST HTTP/2 + TLS  Protobuf   (ALPN-negotiated HTTP/2 over TLS)
//	gRPC        + TLS  Protobuf   (gRPC HTTP/2 over TLS)
//
// Correctness principles
//
//  1. CONCURRENCY: measured iterations run concurrently (--concurrency N).
//     HTTP/2 and gRPC are multiplexed protocols — a sequential loop
//     neutralises their biggest advantage.  HTTP/1.1 gets the same treatment
//     so the comparison is fair.  Warmup always runs sequentially so the
//     connection can settle before measurements begin.
//
//  2. WIRE SIZE: gRPC wire bytes come from the stats handler for both GET
//     (InPayload) and POST (OutPayload), which includes gRPC framing.
//     The handler is context-keyed so concurrent RPCs never share counters.
//
//  3. STREAMING DECODE: HTTP GET responses are decoded without buffering the
//     entire body first.  JSON uses json.NewDecoder (truly streaming).
//     Protobuf pre-allocates a single []byte from Content-Length then calls
//     io.ReadFull to avoid the incremental growth inside io.ReadAll.
//
//  4. CONNECTION ISOLATION: CloseIdleConnections / gRPC redial before each
//     mode so a later mode cannot reuse a warm connection from an earlier one
//     on the same host.
//
// Usage:
//
//	go run ./benchmark --warmup=5 --iterations=50 --concurrency=10 --csv=results.csv
//
// Latency-over-iteration charts use github.com/NimbleMarkets/ntcharts (braille
// time-series).  Disable with --no-charts (e.g. narrow terminals or CI).
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/NimbleMarkets/ntcharts/linechart/timeserieslinechart"
	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	grpcstats "google.golang.org/grpc/stats"
	"google.golang.org/protobuf/proto"

	"google.golang.org/grpc/examples/benchmark/internal/loader"
	"google.golang.org/grpc/examples/benchmark/internal/model"
	pb "google.golang.org/grpc/examples/benchmark/pb/meteorite"
)

// ── flags ─────────────────────────────────────────────────────────────────────

var (
	warmupFlag      = flag.Int("warmup", 5, "warmup iterations (sequential, not measured)")
	iterationsFlag  = flag.Int("iterations", 50, "measured iterations per mode")
	concurrencyFlag = flag.Int("concurrency", 1, "number of goroutines firing requests simultaneously (1 = sequential)")
	dataFlag        = flag.String("data", "data/meteorite_landings.json", "path to meteorite landings JSON")
	csvFlag         = flag.String("csv", "benchmark_results.csv", "CSV output path (empty to skip)")
	serverFlag      = flag.String("server", "localhost", "server hostname")
	noChartsFlag    = flag.Bool("no-charts", false, "skip ntcharts latency graphs (e.g. CI or narrow terminal)")
)

// Chart viewport size for ntcharts (width × height in terminal cells).
const chartViewportW, chartViewportH = 150, 14

// chartTimeBase is a fixed UTC anchor; each iteration advances the synthetic
// clock by one second so ntcharts' X axis stays one-to-one with iteration index.
var chartTimeBase = time.Date(2020, 6, 15, 12, 0, 0, 0, time.UTC)

// ── metric types ──────────────────────────────────────────────────────────────

// Sample holds the measurements for a single benchmark iteration.
type Sample struct {
	Total time.Duration // complete end-to-end latency
	Wire  int64         // payload bytes on the wire
}

// Result aggregates samples for one benchmark mode + operation.
type Result struct {
	Mode      string
	Operation string // "GET" or "POST"
	Samples   []Sample

	// Computed by analyse().
	Mean time.Duration
	P50  time.Duration
	P95  time.Duration
	P99  time.Duration
	Min  time.Duration
	Max  time.Duration
	Wire int64 // mean wire bytes
}

// analyse fills the computed statistics from the raw samples.
func (r *Result) analyse() {
	n := len(r.Samples)
	if n == 0 {
		return
	}
	totals := make([]time.Duration, n)
	var sum time.Duration
	var sumWire int64

	for i, s := range r.Samples {
		totals[i] = s.Total
		sum += s.Total
		sumWire += s.Wire
	}
	sort.Slice(totals, func(i, j int) bool { return totals[i] < totals[j] })

	r.Mean = sum / time.Duration(n)
	r.Wire = sumWire / int64(n)
	r.Min = totals[0]
	r.Max = totals[n-1]
	r.P50 = percentile(totals, 50)
	r.P95 = percentile(totals, 95)
	r.P99 = percentile(totals, 99)
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(float64(len(sorted))*p/100)) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// ── gRPC stats handler ────────────────────────────────────────────────────────

// wireCounterKey is the context key for per-RPC wire byte counts.
type wireCounterKey struct{}

// wireCounter tracks the in/out wire bytes for a single RPC.
// It uses atomic fields so concurrent HandleRPC callbacks are safe.
type wireCounter struct {
	in  atomic.Int64
	out atomic.Int64
}

// grpcStatsHandler is now stateless.  Each RPC embeds its own *wireCounter in
// the context before the call; HandleRPC looks it up and accumulates into it.
// This means multiple concurrent RPCs on the same connection each have their
// own isolated counter — no shared mutex, no Reset/Get ceremony.
type grpcStatsHandler struct{}

func (h *grpcStatsHandler) TagRPC(ctx context.Context, _ *grpcstats.RPCTagInfo) context.Context {
	return ctx // the caller embeds *wireCounter in ctx before dialling
}

func (h *grpcStatsHandler) HandleRPC(ctx context.Context, s grpcstats.RPCStats) {
	wc, ok := ctx.Value(wireCounterKey{}).(*wireCounter)
	if !ok {
		return
	}
	switch v := s.(type) {
	case *grpcstats.InPayload:
		wc.in.Add(int64(v.WireLength))
	case *grpcstats.OutPayload:
		// WireLength includes the 5-byte gRPC length-prefixed message header.
		wc.out.Add(int64(v.WireLength))
	}
}

func (h *grpcStatsHandler) TagConn(ctx context.Context, _ *grpcstats.ConnTagInfo) context.Context {
	return ctx
}
func (h *grpcStatsHandler) HandleConn(_ context.Context, _ grpcstats.ConnStats) {}

// ── HTTP client constructors ──────────────────────────────────────────────────

// newHTTP11Client forces HTTP/1.1 by disabling all HTTP/2 upgrade paths.
func newHTTP11Client() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			ForceAttemptHTTP2: false,
			TLSNextProto:      make(map[string]func(string, *tls.Conn) http.RoundTripper),
		},
	}
}

// newHTTP2TLSClient speaks HTTP/2 over TLS with ALPN ("h2").
// InsecureSkipVerify is intentional — the server uses an in-memory self-signed cert.
func newHTTP2TLSClient() *http.Client {
	return &http.Client{
		Transport: &http2.Transport{
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true, //nolint:gosec — self-signed benchmark cert
			},
		},
	}
}

// ── request ID ───────────────────────────────────────────────────────────────

// newRequestID returns a 16-character random hex string generated from a
// single math/rand.Uint64 call (no system call, automatically seeded in
// Go 1.20+).  It is appended to GET URLs as ?rid=<id> and sent as the
// X-Request-ID header on POST requests so that every call is unique,
// preventing any URL-keyed cache, proxy, or network appliance from coalescing
// repeated identical requests into a single upstream hit.
func newRequestID() string {
	return fmt.Sprintf("%016x", rand.Uint64())
}

// ── countingReader ────────────────────────────────────────────────────────────

// countingReader wraps an io.Reader and counts the bytes that pass through it.
// Used to capture wire size while streaming a response body into a decoder,
// avoiding the need to buffer the entire body and then call len().
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// ── GET sample functions ──────────────────────────────────────────────────────

// sampleHTTPJSONGet times a GET /meteorite call with streaming JSON decode.
// json.NewDecoder reads directly from the network buffer into Go structs with no
// intermediate []byte, eliminating the large heap allocation that io.ReadAll
// would require and reducing GC pressure on the hot path.
// A unique ?rid= query parameter is appended so every URL is distinct,
// preventing any URL-keyed cache from returning a stale response.
func sampleHTTPJSONGet(client *http.Client, baseURL string) (Sample, error) {
	t0 := time.Now()
	resp, err := client.Get(baseURL + "/meteorite?rid=" + newRequestID())
	if err != nil {
		return Sample{}, fmt.Errorf("GET: %w", err)
	}
	defer resp.Body.Close()

	cr := &countingReader{r: resp.Body}
	var landings []model.MeteoriteLanding
	if err := json.NewDecoder(cr).Decode(&landings); err != nil {
		return Sample{}, fmt.Errorf("json decode: %w", err)
	}
	return Sample{Total: time.Since(t0), Wire: cr.n}, nil
}

// sampleHTTPProtoGet times a GET /meteorite/proto call.
// proto.Unmarshal requires a complete []byte, so we cannot stream.  Instead we
// honour Content-Length (always set by our server) to make a single exact-sized
// allocation and io.ReadFull into it, avoiding the incremental growth that
// io.ReadAll performs through bytes.Buffer.
// A unique ?rid= query parameter is appended for cache busting (see sampleHTTPJSONGet).
func sampleHTTPProtoGet(client *http.Client, baseURL string) (Sample, error) {
	t0 := time.Now()
	resp, err := client.Get(baseURL + "/meteorite/proto?rid=" + newRequestID())
	if err != nil {
		return Sample{}, fmt.Errorf("GET proto: %w", err)
	}
	defer resp.Body.Close()

	var body []byte
	if cl := resp.ContentLength; cl > 0 {
		// Single allocation — no incremental growth, no GC churn.
		body = make([]byte, cl)
		if _, err := io.ReadFull(resp.Body, body); err != nil {
			return Sample{}, fmt.Errorf("read body: %w", err)
		}
	} else {
		// Fallback for chunked / unknown-length responses.
		body, err = io.ReadAll(resp.Body)
		if err != nil {
			return Sample{}, fmt.Errorf("read body: %w", err)
		}
	}

	var list pb.MeteoriteLandingList
	if err := proto.Unmarshal(body, &list); err != nil {
		return Sample{}, fmt.Errorf("proto unmarshal: %w", err)
	}
	return Sample{Total: time.Since(t0), Wire: int64(len(body))}, nil
}

// sampleGRPCGet times a gRPC GetLargePayload call.
// Wire size comes from the InPayload stats event (includes gRPC framing).
// The *wireCounter is embedded in the context so this call is safe to run
// concurrently with other gRPC calls sharing the same connection.
// A unique x-request-id metadata entry is injected into every outgoing call
// so each RPC carries distinct HTTP/2 HEADERS data.
func sampleGRPCGet(client pb.MeteoriteLandingServiceClient) (Sample, error) {
	wc := &wireCounter{}
	ctx := context.WithValue(context.Background(), wireCounterKey{}, wc)
	ctx = metadata.AppendToOutgoingContext(ctx, "x-request-id", newRequestID())
	t0 := time.Now()
	_, err := client.GetLargePayload(ctx, &pb.EmptyRequest{})
	total := time.Since(t0)
	if err != nil {
		return Sample{}, fmt.Errorf("grpc GetLargePayload: %w", err)
	}
	return Sample{Total: total, Wire: wc.in.Load()}, nil
}

// ── POST sample functions ─────────────────────────────────────────────────────

// sampleHTTPJSONPost times marshal + POST + response drain.
// The POST response is trivially small so io.ReadAll is fine there.
// An X-Request-ID header carrying a unique value is added to every request so
// each POST is distinguishable at every layer of the stack.
func sampleHTTPJSONPost(client *http.Client, baseURL string, landings []model.MeteoriteLanding) (Sample, error) {
	t0 := time.Now()
	body, err := json.Marshal(landings)
	if err != nil {
		return Sample{}, fmt.Errorf("json marshal: %w", err)
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+"/meteorite", bytes.NewReader(body))
	if err != nil {
		return Sample{}, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-ID", newRequestID())
	resp, err := client.Do(req)
	if err != nil {
		return Sample{}, fmt.Errorf("POST: %w", err)
	}
	defer resp.Body.Close()
	if _, err := io.ReadAll(resp.Body); err != nil {
		return Sample{}, fmt.Errorf("read response: %w", err)
	}
	return Sample{Total: time.Since(t0), Wire: int64(len(body))}, nil
}

// sampleHTTPProtoPost times marshal + POST + response drain.
// An X-Request-ID header is added for the same cache-busting reason as the JSON POST.
func sampleHTTPProtoPost(client *http.Client, baseURL string, protoList *pb.MeteoriteLandingList) (Sample, error) {
	t0 := time.Now()
	body, err := proto.Marshal(protoList)
	if err != nil {
		return Sample{}, fmt.Errorf("proto marshal: %w", err)
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+"/meteorite/proto", bytes.NewReader(body))
	if err != nil {
		return Sample{}, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("X-Request-ID", newRequestID())
	resp, err := client.Do(req)
	if err != nil {
		return Sample{}, fmt.Errorf("POST proto: %w", err)
	}
	defer resp.Body.Close()
	if _, err := io.ReadAll(resp.Body); err != nil {
		return Sample{}, fmt.Errorf("read response: %w", err)
	}
	return Sample{Total: time.Since(t0), Wire: int64(len(body))}, nil
}

// sampleGRPCPost times a gRPC PostLargePayload call.
// Wire size comes from OutPayload (includes the 5-byte gRPC frame header) so
// the reported size is directly comparable to the HTTP proto POST wire size.
// No manual proto.Marshal is needed — gRPC handles serialisation internally.
// A unique x-request-id metadata entry is injected for cache busting (see sampleGRPCGet).
func sampleGRPCPost(client pb.MeteoriteLandingServiceClient, protoList *pb.MeteoriteLandingList) (Sample, error) {
	wc := &wireCounter{}
	ctx := context.WithValue(context.Background(), wireCounterKey{}, wc)
	ctx = metadata.AppendToOutgoingContext(ctx, "x-request-id", newRequestID())
	t0 := time.Now()
	_, err := client.PostLargePayload(ctx, protoList)
	total := time.Since(t0)
	if err != nil {
		return Sample{}, fmt.Errorf("grpc PostLargePayload: %w", err)
	}
	return Sample{Total: total, Wire: wc.out.Load()}, nil
}

// ── benchmark runner ──────────────────────────────────────────────────────────

// runBenchmark runs warmup+n iterations of sampleFn and returns a fully
// analysed Result.
//
// Warmup always runs sequentially regardless of concurrency — the goal is to
// let TCP slow-start finish and the TLS+HTTP/2 handshake amortise before
// timing begins.
//
// Measured iterations are dispatched up to `concurrency` goroutines at a time
// using a semaphore channel.  Each goroutine measures its own end-to-end
// latency independently, so the reported percentiles reflect per-request
// latency under concurrent load.
//
// If before is non-nil it runs once before warmup (CloseIdleConnections or
// gRPC redial) to prevent cross-mode connection reuse.
func runBenchmark(mode, op string, warmup, n, concurrency int, before func(), sampleFn func() (Sample, error)) Result {
	if before != nil {
		before()
	}

	fmt.Printf("  %-26s %-5s  warmup=%d concurrency=%d", mode, op, warmup, concurrency)

	// Sequential warmup.
	for i := 0; i < warmup; i++ {
		if _, err := sampleFn(); err != nil {
			log.Fatalf("warmup error (%s %s iter %d): %v", mode, op, i, err)
		}
		fmt.Print(".")
	}
	fmt.Print("  measuring...")

	// Concurrent measured iterations using a semaphore.
	samples := make([]Sample, n)
	sampleErrs := make([]error, n)
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		sem <- struct{}{} // acquire
		wg.Add(1)
		go func(idx int) {
			defer func() {
				<-sem // release
				wg.Done()
			}()
			samples[idx], sampleErrs[idx] = sampleFn()
		}(i)
	}
	wg.Wait()

	for i, err := range sampleErrs {
		if err != nil {
			log.Fatalf("benchmark error (%s %s iter %d): %v", mode, op, i, err)
		}
	}
	fmt.Printf(" done (%d)\n", n)

	r := Result{Mode: mode, Operation: op, Samples: samples}
	r.analyse()
	return r
}

// ── output ────────────────────────────────────────────────────────────────────

func fmtDur(d time.Duration) string {
	if d < time.Millisecond {
		return fmt.Sprintf("%6.2f µs", float64(d)/float64(time.Microsecond))
	}
	return fmt.Sprintf("%6.2f ms", float64(d)/float64(time.Millisecond))
}

func fmtBytes(b int64) string {
	switch {
	case b >= 1<<20:
		return fmt.Sprintf("%.2f MB", float64(b)/float64(1<<20))
	case b >= 1<<10:
		return fmt.Sprintf("%.2f KB", float64(b)/float64(1<<10))
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func printTable(results []Result, recordCount, iterations, concurrency int) {
	top := "╔═════════════════════════════════════╦════════════╦════════════╦════════════╦════════════╦════════════╦════════════╦═══════════╗"
	sep := "╠═════════════════════════════════════╬════════════╬════════════╬════════════╬════════════╬════════════╬════════════╬═══════════╣"
	bot := "╚═════════════════════════════════════╩════════════╩════════════╩════════════╩════════════╩════════════╩════════════╩═══════════╝"
	hdr := "║ %-35s ║ %10s ║ %10s ║ %10s ║ %10s ║ %10s ║ %10s ║ %9s ║"
	row := "║ %-35s ║ %10s ║ %10s ║ %10s ║ %10s ║ %10s ║ %10s ║ %9s ║"

	for _, op := range []string{"GET", "POST"} {
		fmt.Printf("\n  %s large payload  |  %d records  |  %d iterations  |  concurrency %d\n\n",
			op, recordCount, iterations, concurrency)
		fmt.Println(top)
		fmt.Printf(hdr+"\n", "Mode", "Mean", "p50", "p95", "p99", "Min", "Max", "Wire Size")
		fmt.Println(sep)
		for _, r := range results {
			if r.Operation != op {
				continue
			}
			fmt.Printf(row+"\n",
				r.Mode,
				fmtDur(r.Mean),
				fmtDur(r.P50),
				fmtDur(r.P95),
				fmtDur(r.P99),
				fmtDur(r.Min),
				fmtDur(r.Max),
				fmtBytes(r.Wire),
			)
		}
		fmt.Println(bot)
	}
	fmt.Println()
}

// printLatencyCharts renders one braille time-series chart per mode using ntcharts.
// X axis: synthetic time (1 s per iteration). Y axis: latency (ms).
func printLatencyCharts(results []Result) {
	fmt.Println("  === Latency per iteration (ntcharts time series, braille) ===")
	fmt.Println("      X: one clock tick per iteration (synthetic).  Y: latency (ms).")
	fmt.Println()

	for _, op := range []string{"GET", "POST"} {
		headerPrinted := false
		for _, r := range results {
			if r.Operation != op || len(r.Samples) < 2 {
				continue
			}
			if !headerPrinted {
				fmt.Printf("  ─── %s ───\n\n", op)
				headerPrinted = true
			}
			printResultLatencyChart(r)
		}
	}
	fmt.Println()
}

func printResultLatencyChart(r Result) {
	samples := r.Samples
	n := len(samples)
	base := chartTimeBase
	end := base.Add(time.Duration(n) * time.Second)

	var maxY float64
	for _, s := range samples {
		if v := float64(s.Total) / float64(time.Millisecond); v > maxY {
			maxY = v
		}
	}
	if maxY < 0.05 {
		maxY = 1
	}

	m := timeserieslinechart.New(chartViewportW, chartViewportH,
		timeserieslinechart.WithTimeRange(base, end),
		timeserieslinechart.WithYRange(0, maxY*1.08),
		timeserieslinechart.WithXYSteps(4, 3),
		timeserieslinechart.WithXLabelFormatter(timeserieslinechart.HourTimeLabelFormatter()),
		timeserieslinechart.WithYLabelFormatter(func(_ int, v float64) string {
			if v >= 10 {
				return fmt.Sprintf("%.0f", v)
			}
			return fmt.Sprintf("%.1f", v)
		}),
	)
	for i, s := range samples {
		m.Push(timeserieslinechart.TimePoint{
			Time:  base.Add(time.Duration(i) * time.Second),
			Value: float64(s.Total) / float64(time.Millisecond),
		})
	}
	m.DrawBraille()
	fmt.Printf("  %s (n=%d)\n\n", r.Mode, n)
	fmt.Println(m.View())
	fmt.Println()
}

func writeCSV(path string, results []Result) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	_ = w.Write([]string{
		"mode", "operation",
		"mean_us", "p50_us", "p95_us", "p99_us", "min_us", "max_us",
		"mean_wire_bytes",
	})

	us := func(d time.Duration) string {
		return fmt.Sprintf("%.2f", float64(d)/float64(time.Microsecond))
	}
	for _, r := range results {
		_ = w.Write([]string{
			r.Mode, r.Operation,
			us(r.Mean), us(r.P50), us(r.P95), us(r.P99), us(r.Min), us(r.Max),
			fmt.Sprintf("%d", r.Wire),
		})
	}
	w.Flush()
	return w.Error()
}

// ── main ──────────────────────────────────────────────────────────────────────

func main() {
	flag.Parse()

	warmup := *warmupFlag
	iters := *iterationsFlag
	concurrency := *concurrencyFlag
	srv := *serverFlag

	if concurrency < 1 {
		log.Fatal("--concurrency must be >= 1")
	}

	jsonLandings, err := loader.LoadJSON(*dataFlag)
	if err != nil {
		log.Fatalf("load data: %v", err)
	}
	protoList := loader.ToProtoList(jsonLandings)
	log.Printf("Loaded %d meteorite landings", len(jsonLandings))

	http11URL := "http://" + srv + ":8081"
	httpsURL := "https://" + srv + ":8443"
	grpcAddr := srv + ":50052"

	http11Client := newHTTP11Client()
	http2TLSClient := newHTTP2TLSClient()

	// gRPC: InsecureSkipVerify because the server uses a self-signed cert.
	grpcCreds := credentials.NewTLS(&tls.Config{
		InsecureSkipVerify: true, //nolint:gosec — self-signed benchmark cert
		ServerName:         "localhost",
	})
	sh := &grpcStatsHandler{}
	var grpcConn *grpc.ClientConn
	var grpcClient pb.MeteoriteLandingServiceClient

	// resetGRPC closes and redials the gRPC connection so each gRPC benchmark
	// mode starts with a fresh TCP+TLS+HTTP/2 session (same rationale as
	// CloseIdleConnections for the HTTP clients).
	resetGRPC := func() {
		if grpcConn != nil {
			_ = grpcConn.Close()
		}
		var dialErr error
		grpcConn, dialErr = grpc.NewClient(
			grpcAddr,
			grpc.WithTransportCredentials(grpcCreds),
			grpc.WithStatsHandler(sh),
		)
		if dialErr != nil {
			log.Fatalf("grpc dial: %v", dialErr)
		}
		grpcClient = pb.NewMeteoriteLandingServiceClient(grpcConn)
	}
	defer func() {
		if grpcConn != nil {
			_ = grpcConn.Close()
		}
	}()

	fmt.Printf("\nRunning benchmarks  [warmup=%d  iterations=%d  concurrency=%d]\n\n",
		warmup, iters, concurrency)

	var results []Result

	// ── GET ───────────────────────────────────────────────────────────────────
	results = append(results, runBenchmark("HTTP/1.1  JSON", "GET", warmup, iters, concurrency, func() {
		http11Client.CloseIdleConnections()
	}, func() (Sample, error) {
		return sampleHTTPJSONGet(http11Client, http11URL)
	}))
	results = append(results, runBenchmark("HTTP/2+TLS JSON", "GET", warmup, iters, concurrency, func() {
		http2TLSClient.CloseIdleConnections()
	}, func() (Sample, error) {
		return sampleHTTPJSONGet(http2TLSClient, httpsURL)
	}))
	results = append(results, runBenchmark("HTTP/2+TLS Protobuf", "GET", warmup, iters, concurrency, func() {
		http2TLSClient.CloseIdleConnections()
	}, func() (Sample, error) {
		return sampleHTTPProtoGet(http2TLSClient, httpsURL)
	}))
	results = append(results, runBenchmark("gRPC+TLS   Protobuf", "GET", warmup, iters, concurrency, resetGRPC, func() (Sample, error) {
		return sampleGRPCGet(grpcClient)
	}))

	// ── POST ──────────────────────────────────────────────────────────────────
	results = append(results, runBenchmark("HTTP/1.1  JSON", "POST", warmup, iters, concurrency, func() {
		http11Client.CloseIdleConnections()
	}, func() (Sample, error) {
		return sampleHTTPJSONPost(http11Client, http11URL, jsonLandings)
	}))
	results = append(results, runBenchmark("HTTP/2+TLS JSON", "POST", warmup, iters, concurrency, func() {
		http2TLSClient.CloseIdleConnections()
	}, func() (Sample, error) {
		return sampleHTTPJSONPost(http2TLSClient, httpsURL, jsonLandings)
	}))
	results = append(results, runBenchmark("HTTP/2+TLS Protobuf", "POST", warmup, iters, concurrency, func() {
		http2TLSClient.CloseIdleConnections()
	}, func() (Sample, error) {
		return sampleHTTPProtoPost(http2TLSClient, httpsURL, protoList)
	}))
	results = append(results, runBenchmark("gRPC+TLS   Protobuf", "POST", warmup, iters, concurrency, resetGRPC, func() (Sample, error) {
		return sampleGRPCPost(grpcClient, protoList)
	}))

	printTable(results, len(jsonLandings), iters, concurrency)

	if !*noChartsFlag {
		printLatencyCharts(results)
	}

	if *csvFlag != "" {
		if err := writeCSV(*csvFlag, results); err != nil {
			log.Printf("CSV write error: %v", err)
		} else {
			log.Printf("Results written to %s", *csvFlag)
		}
	}
}
