package main

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	grpcgo "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"
)

type recordingHTTPShutdown struct {
	mu    sync.Mutex
	calls int
}

func (s *recordingHTTPShutdown) Shutdown(context.Context) error {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	return nil
}

func (s *recordingHTTPShutdown) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func TestShutdownForcesIdleGRPCStreamAndAlwaysShutsDownHTTP(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	server := grpcgo.NewServer()
	healthServer := health.NewServer()
	healthpb.RegisterHealthServer(server, healthServer)
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	go func() { _ = server.Serve(listener) }()

	connection, err := grpcgo.NewClient(
		"passthrough:///bufnet",
		grpcgo.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpcgo.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	client := healthpb.NewHealthClient(connection)
	stream, err := client.Watch(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("initial health watch response: %v", err)
	}

	httpServer := &recordingHTTPShutdown{}
	coordinator := &shutdownCoordinator{
		grpcSrv:  server,
		httpSrv:  httpServer,
		deadline: 75 * time.Millisecond,
	}
	start := time.Now()
	if err := coordinator.shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if elapsed < 50*time.Millisecond || elapsed > time.Second {
		t.Fatalf("shutdown duration = %v", elapsed)
	}
	if httpServer.callCount() != 1 {
		t.Fatalf("HTTP shutdown calls = %d, want 1", httpServer.callCount())
	}
	if _, err := stream.Recv(); err == nil {
		t.Fatal("idle stream survived forced shutdown")
	}
}
