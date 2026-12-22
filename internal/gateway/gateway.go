package gateway

import (
	"context"
	"sync"
	"time"
	"hash/fnv"
	"encoding/binary"

	pb "klepec/proto/klepec"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/hankcheah/rendezvous" // hash
)

type Gateway struct {
	pb.UnimplementedGatewayServer

	mu				sync.RWMutex
	storage			pb.NodeInfo	// a se je shramba ze prijavila na gateway
	hasStorage		bool
	inferenceLast	map[string]time.Time 	// node_id -> zadnji heartbeat
	inferenceInfo	map[string]pb.NodeInfo		// node_id -> podatki vozlisca
}

func NewGateway() *Gateway {
	return &Gateway{
		hasStorage:		false,
		inferenceLast:	make(map[string]time.Time),
		inferenceInfo:	make(map[string]pb.NodeInfo),
	}
}

// TO DO
func (g *Gateway) CreateUser(req pb.CreateUserRequest) (int64, error) {
	g.mu.RLock()

	if len(g.inferenceInfo) == 0 {
		g.mu.RUnlock()
		return 0, status.Error(codes.Unavailable, "no inference available")
	}

	if !g.hasStorage {
		g.mu.RUnlock()
		return 0, status.Error(codes.Unavailable, "no storage available")
	}

	address := g.storage.Address
	g.mu.RUnlock()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return 0, status.Errorf(codes.Unavailable, "failed to connect to storage: %v", err)
	}
	defer conn.Close()

	client := pb.NewStorageClient(conn)
	user, err := client.CreateUser(ctx, &pb.CreateUserRequest{
		Name:      req.Name,
		RequestId: req.RequestId,
	})
	if err != nil {
		return 0, err
	}

	return user.GetId(), nil
}

hash := rendezvous.New()

func (g *Gateway) GetServingNode(req pb.ServingNodeRequest) (pb.NodeInfo, error) {
	id := req.Node.Node_id
	if id == "" {
		return pb.NodeInfo{}, status.Error(codes.InvalidArgument, "node is required")
	}

	g.mu.RLock()
	defer g.mu.RUnlock()

	if len(g.inferenceInfo) == 0 {
		return pb.NodeInfo{}, status.Error(codes.Unavailable, "no inference available")
	}

	referenceID := hash.Resolve(id)

	if referenceID == "" {
		return pb.NodeInfo{}, status.Error(codes.NotFound, "unknown node ID")
	}

	// nism zih kaj se zgodi, ce tega streznika ni vec, treba pogledat
	theChosenOne, ok := g.inferenceInfo[referenceID]
	if !ok {
		return pb.NodeInfo{}, status.Error(codes.NotFound, "unknown node")
	}

	return theChosenOne, nil
}

func (g *Gateway) Register(req pb.RegisterRequest) (pb.ClusterState, error) { 
	if req.Node == nil {
		return pb.ClusterState{}, status.Error(codes.InvalidArgument, "node is required")
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	switch req.Node.Type {
	case 1: 
		id := req.Node.Node_id
		g.inferenceInfo[id] = req.Node
		g.inferenceLast[id] = time.Now()
		hash.AddNode(id)
	case 2: 
		g.storage = req.Node
		g.hasStorage = true
	default:
		return pb.ClusterState{}, status.Error(codes.InvalidArgument, "unknown node type")
	}

	nodes := make([]pb.NodeInfo, 0, len(g.inferenceInfo))
	for _, info := range g.inferenceInfo {
		nodes = append(nodes, info)
	}

	return pb.ClusterState{Storage: g.storage, Inference_nodes: nodes}, nil
}

const inferenceTTL = 5 * time.Second

func (g *Gateway) Heartbeat(req pb.HeartbeatRequest) (pb.ClusterState, error) {
	id := req.Node_id
	if id == "" {
		return pb.ClusterState{}, status.Error(codes.InvalidArgument, "node is required")
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	now := time.Now()

	_, ok := g.inferenceInfo[req.Node_id]
	if !ok {
		return pb.ClusterState{}, status.Error(codes.NotFound, "node not registered")
	}	
	
	g.inferenceLast[id] = now

	nodes := make([]pb.NodeInfo, 0, len(g.inferenceInfo))

	for nodeID, last := range g.inferenceLast {
		if now.Sub(last) > inferenceTTL {
			delete(g.inferenceInfo, nodeID)
			delete(g.inferenceLast, nodeID)
			hash.RemoveNode(nodeID)
			continue
		} 

		nodeInfo, ok := g.inferenceInfo[nodeID]
		if !ok {
			delete(g.inferenceLast, nodeID)
			hash.RemoveNode(nodeID)
			continue
		}

		nodes = append(nodes, nodeInfo)
	}

	return pb.ClusterState{Storage: g.storage, Inference_nodes: nodes}, nil
}