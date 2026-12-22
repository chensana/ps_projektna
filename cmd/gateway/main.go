package main

import (
	"log"
	"net"

	"google.golang.org/grpc"
	"klepec/internal/gateway"
	pb "klepec/proto/klepec"
)

func main() {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("listen failed: %v", err)
	}

	srv := grpc.NewServer()
	pb.RegisterGatewayServer(srv, gateway.NewGateway())

	log.Println("Gateway listening on :50051")
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("serve failed: %v", err)
	}
}