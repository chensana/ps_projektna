package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os/signal"
	"syscall"
	"time"

	"klepec/internal/inference"
	pb "klepec/proto/klepec"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// mockLLMClient je začasen odjemalec za testiranje brez pravega modela.
type mockLLMClient struct{}

func (m *mockLLMClient) Generate(_ context.Context, _ *pb.GetHistoryResponse, userPrompt string) (string, int32, int32, error) {
	reply := "Mock odgovor na: " + userPrompt
	promptTokens := int32(len(userPrompt) / 4)
	answerTokens := int32(len(reply) / 4)
	return reply, promptTokens, answerTokens, nil
}

func main() {
	nodeID := flag.String("id", "inference-1", "unique inference node ID")
	addr := flag.String("addr", ":50053", "listen address for ChatService gRPC server")
	publicAddr := flag.String("public-addr", "localhost:50053", "address advertised to Gateway")
	gatewayAddr := flag.String("gateway", "localhost:50051", "Gateway gRPC address")
	storageAddr := flag.String("storage", "localhost:50052", "Storage gRPC address")
	heartbeatInterval := flag.Duration("heartbeat", 5*time.Second, "heartbeat interval")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 1. Inicializacija vozlišča, registracija pri Gatewayu in heartbeat
	node, err := inference.NewNode(inference.Config{
		NodeID:            *nodeID,
		Address:           *publicAddr,
		GatewayAddress:    *gatewayAddr,
		HeartbeatInterval: *heartbeatInterval,
	})
	if err != nil {
		log.Fatalf("failed to create inference node: %v", err)
	}

	state, err := node.Register(ctx)
	if err != nil {
		log.Fatalf("failed to register node with gateway: %v", err)
	}

	targetStorageAddr := *storageAddr
	if state != nil && state.GetStorage() != nil && state.GetStorage().GetAddress() != "" {
		targetStorageAddr = state.GetStorage().GetAddress()
	}

	go node.StartHeartbeat(ctx)

	// 2. Povezava na Storage
	storageConn, err := grpc.NewClient(targetStorageAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to connect to storage (%s): %v", targetStorageAddr, err)
	}
	defer storageConn.Close()

	storageClient := pb.NewStorageClient(storageConn)

	// 3. Mock LLM odjemalec
	llmClient := &mockLLMClient{}

	// 4. gRPC strežnik za ChatService
	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", *addr, err)
	}

	grpcServer := grpc.NewServer()
	chatService := inference.NewChatService(storageClient, llmClient, *nodeID)
	pb.RegisterChatServiceServer(grpcServer, chatService)

	serverErr := make(chan error, 1)
	go func() {
		log.Printf("[%s] ChatService listening on %s (storage=%s, gateway=%s)", *nodeID, *addr, targetStorageAddr, *gatewayAddr)
		if err := grpcServer.Serve(lis); err != nil {
			serverErr <- err
		}
	}()

	// 5. Čakanje na signal za zaustavitev ali napako strežnika
	select {
	case <-ctx.Done():
		log.Printf("[%s] shutting down...", *nodeID)
	case err := <-serverErr:
		log.Printf("[%s] grpc server failed: %v", *nodeID, err)
		stop()
	}

	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		log.Printf("[%s] graceful stop timed out, forcing stop", *nodeID)
		grpcServer.Stop()
	}
}