package inference

import (
	"context"
	"time"
	"log"
	"fmt"

	pb "klepec/proto/klepec"
	
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type Config struct {
	NodeID  			string
	Address 			string
	GatewayAddress 		string
	HeartbeatInterval 	time.Duration
	RPCTimeout 			time.Duration
}

type Node struct {
	config 		Config
	gwConn 		*grpc.ClientConn
	gwClient 	pb.GatewayClient
}

func NewNode(config Config) (*Node, error) {
	if config.HeartbeatInterval <= 0 {
		return nil, fmt.Errorf("heartbeat interval must be positive")
	}
	if config.RPCTimeout <= 0 {
		return nil, fmt.Errorf("RPC timeout must be positive")
	}

	gwConn, err := grpc.NewClient(config.GatewayAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to gateway: %w", err)
	}

	gwClient := pb.NewGatewayClient(gwConn)

	return &Node{
		config:     config,
		gwConn:     gwConn,
		gwClient:   gwClient,
	}, nil
}

func (n *Node) Close() error {
	if n.gwConn == nil {
		return nil
	}
	return n.gwConn.Close()
}

func (n *Node) Register(ctx context.Context) (*pb.ClusterState, error) {
	regCtx, cancel := context.WithTimeout(ctx, n.config.RPCTimeout)
	defer cancel()

	request := &pb.RegisterRequest{
		Node: &pb.NodeInfo{
			NodeId:  n.config.NodeID,
			Address: n.config.Address,
			Type: pb.NodeType_NODE_TYPE_INFERENCE,
		},
	}

	reqDone, err :=n.gwClient.Register(regCtx, request)
	if err != nil {
		return nil, fmt.Errorf("failed to register node with gateway: %w", err)
	}
	
	return reqDone, nil
}

func (n *Node) Heartbeat(ctx context.Context) error {
	heartbeatCtx, cancel := context.WithTimeout(ctx, n.config.RPCTimeout)
	defer cancel()

	request := &pb.HeartbeatRequest{
		NodeId: n.config.NodeID,
	}
	
	_, err := n.gwClient.Heartbeat(heartbeatCtx, request)
	if err != nil {
		return fmt.Errorf("failed to send heartbeat: %w", err)
	}
	return nil
}

func (n *Node) StartHeartbeat(ctx context.Context) {	
	ticker := time.NewTicker(n.config.HeartbeatInterval)

	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := n.Heartbeat(ctx); err != nil {
					if status.Code(err) == codes.NotFound {
						log.Printf("node not registered, attempting to re-register...")
						if _, regErr := n.Register(ctx); regErr != nil {
							log.Printf("failed to re-register node: %v", regErr)
						}
						continue
					}
					log.Printf("failed to send heartbeat: %v", err)
				}
			}
		}
	}()
}