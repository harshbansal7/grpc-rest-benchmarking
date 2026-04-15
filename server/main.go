// Command server starts three concurrent servers for the benchmark suite:
//
//	:8081  – HTTP/1.1 plaintext  (JSON endpoints)
//	:8443  – HTTP/2 over TLS     (JSON + Protobuf endpoints, ALPN "h2")
//	:50052 – gRPC over TLS       (Protobuf, ALPN "h2")
//
// A self-signed ECDSA P-256 certificate is generated in memory at startup and
// shared across both TLS servers, so no certificate files are needed.
// Data is loaded once and pre-serialised in both formats so that server-side
// encoding cost never pollutes the benchmark measurements.
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"google.golang.org/grpc/examples/benchmark/internal/loader"
	"google.golang.org/grpc/examples/benchmark/internal/model"
	pb "google.golang.org/grpc/examples/benchmark/pb/meteorite"
)

var dataPath = flag.String("data", "data/meteorite_landings.json", "path to the meteorite landings JSON file")

// ── TLS ───────────────────────────────────────────────────────────────────────

// generateTLSConfig builds an in-memory self-signed ECDSA P-256 certificate
// for "localhost" valid for 24 hours.  Using ECDSA keeps handshake time low
// and avoids RSA key-generation latency at startup.
func generateTLSConfig() (*tls.Config, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate key: %w", err)
	}

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{Organization: []string{"gRPC Benchmark"}},
		// Cover both the DNS name and loopback IPs so clients can connect
		// via "localhost", "127.0.0.1", or "::1".
		DNSNames:    []string{"localhost"},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
		// Add one minute of back-dated validity to absorb minor clock skew.
		NotBefore:   time.Now().Add(-time.Minute),
		NotAfter:    time.Now().Add(24 * time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &priv.PublicKey, priv)
	if err != nil {
		return nil, fmt.Errorf("create certificate: %w", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return nil, fmt.Errorf("marshal EC key: %w", err)
	}

	cert, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	)
	if err != nil {
		return nil, fmt.Errorf("key pair: %w", err)
	}

	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}, nil
}

// ── gRPC server ───────────────────────────────────────────────────────────────

type grpcServer struct {
	pb.UnimplementedMeteoriteLandingServiceServer
	list *pb.MeteoriteLandingList
}

// echoRequestID reads x-request-id from incoming gRPC metadata and echoes it
// as a response header so the caller can confirm the response is fresh.
func echoRequestID(ctx context.Context) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if ids := md.Get("x-request-id"); len(ids) > 0 {
			_ = grpc.SetHeader(ctx, metadata.Pairs("x-request-id", ids[0]))
		}
	}
}

// GetLargePayload returns the full pre-loaded meteorite list.
func (s *grpcServer) GetLargePayload(ctx context.Context, _ *pb.EmptyRequest) (*pb.MeteoriteLandingList, error) {
	echoRequestID(ctx)
	return s.list, nil
}

// PostLargePayload accepts the full list and returns an "ok" status.
// The body is decoded to exercise the server-side deserialisation path.
func (s *grpcServer) PostLargePayload(ctx context.Context, req *pb.MeteoriteLandingList) (*pb.StatusResponse, error) {
	echoRequestID(ctx)
	_ = req
	return &pb.StatusResponse{Status: "ok"}, nil
}

// ── HTTP handlers ─────────────────────────────────────────────────────────────

// newMux builds the http.ServeMux shared by both HTTP servers.
// Pre-serialised payloads are passed in so server-side encoding never
// affects benchmark measurements.
func newMux(
	jsonLandings []model.MeteoriteLanding,
	jsonPayload []byte,
	protoPayload []byte,
) *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("/meteorite", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			// Echo the ?rid= cache-busting token back so the caller can verify
			// it received a fresh response and not a cached one.
			if rid := r.URL.Query().Get("rid"); rid != "" {
				w.Header().Set("X-Request-ID", rid)
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(jsonPayload)))
			w.Write(jsonPayload) //nolint:errcheck

		case http.MethodPost:
			// Echo the request-ID header so the client can correlate responses.
			if rid := r.Header.Get("X-Request-ID"); rid != "" {
				w.Header().Set("X-Request-ID", rid)
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, "read error", http.StatusBadRequest)
				return
			}
			var incoming []model.MeteoriteLanding
			if err := json.Unmarshal(body, &incoming); err != nil {
				http.Error(w, "decode error", http.StatusBadRequest)
				return
			}
			_ = incoming
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"status":"ok"}`)) //nolint:errcheck

		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/meteorite/proto", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			if rid := r.URL.Query().Get("rid"); rid != "" {
				w.Header().Set("X-Request-ID", rid)
			}
			w.Header().Set("Content-Type", "application/x-protobuf")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(protoPayload)))
			w.Write(protoPayload) //nolint:errcheck

		case http.MethodPost:
			if rid := r.Header.Get("X-Request-ID"); rid != "" {
				w.Header().Set("X-Request-ID", rid)
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, "read error", http.StatusBadRequest)
				return
			}
			var incoming pb.MeteoriteLandingList
			if err := proto.Unmarshal(body, &incoming); err != nil {
				http.Error(w, "decode error", http.StatusBadRequest)
				return
			}
			_ = len(incoming.Landings)
			resp, _ := proto.Marshal(&pb.StatusResponse{Status: "ok"})
			w.Header().Set("Content-Type", "application/x-protobuf")
			w.Write(resp) //nolint:errcheck

		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	_ = jsonLandings
	return mux
}

// ── main ──────────────────────────────────────────────────────────────────────

func main() {
	flag.Parse()

	// ── Load & pre-serialise data ─────────────────────────────────────────────

	jsonLandings, err := loader.LoadJSON(*dataPath)
	if err != nil {
		log.Fatalf("server: load data: %v", err)
	}
	jsonPayload, err := json.Marshal(jsonLandings)
	if err != nil {
		log.Fatalf("server: marshal JSON: %v", err)
	}
	protoList := loader.ToProtoList(jsonLandings)
	protoPayload, err := proto.Marshal(protoList)
	if err != nil {
		log.Fatalf("server: marshal proto: %v", err)
	}
	log.Printf("server: loaded %d landings  |  JSON %s  |  Proto %s",
		len(jsonLandings), humanBytes(len(jsonPayload)), humanBytes(len(protoPayload)))

	// ── TLS certificate ───────────────────────────────────────────────────────

	baseTLSCfg, err := generateTLSConfig()
	if err != nil {
		log.Fatalf("server: generate TLS config: %v", err)
	}
	log.Printf("server: self-signed TLS certificate generated for localhost (valid 24 h)")

	mux := newMux(jsonLandings, jsonPayload, protoPayload)

	// ── HTTP/1.1 plaintext server (port 8081) ─────────────────────────────────
	// No TLS — a plain http.Server never negotiates HTTP/2 via ALPN, so any
	// client connecting here always uses HTTP/1.1.
	http11Srv := &http.Server{
		Addr:    ":8081",
		Handler: mux,
	}
	go func() {
		log.Println("server: HTTP/1.1 plaintext  listening on :8081")
		if err := http11Srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server: HTTP/1.1: %v", err)
		}
	}()

	// ── HTTP/2 + TLS server (port 8443) ───────────────────────────────────────
	// http2.ConfigureServer registers the HTTP/2 handler and — critically —
	// appends "h2" to NextProtos in the TLS config.  When the TLS handshake
	// completes, ALPN selects "h2" and the connection carries HTTP/2 frames.
	// Both JSON and Protobuf endpoints are served on this single port.
	http2TLSSrv := &http.Server{
		Addr:      ":8443",
		Handler:   mux,
		TLSConfig: baseTLSCfg.Clone(),
	}
	if err := http2.ConfigureServer(http2TLSSrv, &http2.Server{}); err != nil {
		log.Fatalf("server: configure HTTP/2: %v", err)
	}
	tlsLis, err := tls.Listen("tcp", ":8443", http2TLSSrv.TLSConfig)
	if err != nil {
		log.Fatalf("server: TLS listen :8443: %v", err)
	}
	go func() {
		log.Println("server: HTTP/2 + TLS (ALPN h2) listening on :8443")
		if err := http2TLSSrv.Serve(tlsLis); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server: HTTP/2+TLS: %v", err)
		}
	}()

	// ── gRPC + TLS server (port 50052) ────────────────────────────────────────
	// gRPC's HTTP/2 transport expects the ALPN token "h2".  Setting it
	// explicitly in NextProtos ensures correct negotiation even when the
	// client presents multiple protocols.
	grpcTLSCfg := baseTLSCfg.Clone()
	grpcTLSCfg.NextProtos = []string{"h2"}
	grpcLis, err := net.Listen("tcp", ":50052")
	if err != nil {
		log.Fatalf("server: gRPC listen: %v", err)
	}
	grpcSrv := grpc.NewServer(grpc.Creds(credentials.NewTLS(grpcTLSCfg)))
	pb.RegisterMeteoriteLandingServiceServer(grpcSrv, &grpcServer{list: protoList})
	go func() {
		log.Println("server: gRPC + TLS (ALPN h2) listening on :50052")
		if err := grpcSrv.Serve(grpcLis); err != nil {
			log.Fatalf("server: gRPC: %v", err)
		}
	}()

	// ── Graceful shutdown ─────────────────────────────────────────────────────
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("server: shutting down…")
	grpcSrv.GracefulStop()
	http11Srv.Shutdown(context.Background())   //nolint:errcheck
	http2TLSSrv.Shutdown(context.Background()) //nolint:errcheck
}

// humanBytes formats a byte count as a human-readable string (KB / MB).
func humanBytes(n int) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.2f MB", float64(n)/float64(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.2f KB", float64(n)/float64(1<<10))
	default:
		return fmt.Sprintf("%d B", n)
	}
}
