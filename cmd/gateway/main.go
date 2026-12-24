package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"klepec/internal/gateway"
	pb "klepec/proto/klepec"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	addr := flag.String("addr", envOrDefault("GATEWAY_ADDR", ":50051"), "gRPC listen address")
	cleanupInterval := flag.Duration("cleanup-interval", 2*time.Second, "interval for pruning stale inference nodes")
	flag.Parse()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", *addr, err)
	}

	gw := gateway.NewGateway()

	grpcServer := grpc.NewServer()
	pb.RegisterGatewayServer(grpcServer, gw)
	reflection.Register(grpcServer) // uporabno za grpcurl / lokalni debug

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *cleanupInterval > 0 {
		go func() {
			ticker := time.NewTicker(*cleanupInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					gw.PruneExpired(time.Now())
				}
			}
		}()
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("gateway gRPC server listening on %s", *addr)
		// sprejemanje zahtev
		if err := grpcServer.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		log.Println("shutdown signal received, stopping gateway...")
		stopped := make(chan struct{})
		go func() {
			grpcServer.GracefulStop()
			close(stopped)
		}()

		select {
		case <-stopped:
			log.Println("gateway stopped cleanly")
		case <-time.After(5 * time.Second):
			log.Println("graceful stop timed out, forcing stop")
			grpcServer.Stop()
		}
	case err := <-errCh:
		if err != nil {
			log.Fatalf("gateway server error: %v", err)
		}
	}
}

func envOrDefault(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}