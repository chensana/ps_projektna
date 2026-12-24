package gateway

import (
	"context"
	"sync"
	"time"

	"strconv"

	pb "klepec/proto/klepec"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/hankcheah/rendezvous" // hash
)

type rendezvousRouter interface {
	AddNode(node string)
	RemoveNode(node string)
	Resolve(key string) string
}

type Gateway struct {
	pb.UnimplementedGatewayServer

	mu				sync.RWMutex
	storage			*pb.NodeInfo	// a se je shramba ze prijavila na gateway
	inferenceLast	map[string]time.Time 	// node_id -> zadnji heartbeat
	inferenceInfo	map[string]*pb.NodeInfo	// node_id -> podatki vozlisca
	hash			rendezvousRouter
}

func NewGateway() *Gateway {
	return &Gateway{
		inferenceLast:	make(map[string]time.Time),
		inferenceInfo:	make(map[string]*pb.NodeInfo),
		hash:			rendezvous.New(),
	}
}

// TO DO
func (g *Gateway) CreateUser(ctx context.Context, req *pb.CreateUserRequest) (*pb.User, error) {
	if req.RequestId == "" {
		return nil, status.Error(codes.InvalidArgument, "request_id is required")
	}

	g.mu.RLock()

	if  g.storage == nil || g.storage.Address == "" {
		g.mu.RUnlock()
		return nil, status.Error(codes.Unavailable, "no storage available")
	}

	address := g.storage.Address
	g.mu.RUnlock()

	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "failed to connect to storage: %v", err)
	}
	defer conn.Close()

	client := pb.NewStorageClient(conn)
	user, err := client.CreateUser(reqCtx, &pb.CreateUserRequest{
		Name:      req.Name,
		RequestId: req.RequestId,
	})
	if err != nil {
		return nil, err
	}

	return user, nil
}

func (g *Gateway) GetServingNode(ctx context.Context, req *pb.ServingNodeRequest) (*pb.ServingNodeResponse, error) {
	id := req.UserId
	if id == 0 {
		return nil, status.Error(codes.InvalidArgument, "node is required")
	}

	g.mu.RLock()
	defer g.mu.RUnlock()

	if len(g.inferenceInfo) == 0 {
		return nil, status.Error(codes.Unavailable, "no inference available")
	}

	referenceID := g.hash.Resolve(strconv.FormatInt(id, 10))

	if referenceID == "" {
		return nil, status.Error(codes.NotFound, "unknown node ID")
	}

	// nism zih kaj se zgodi, ce tega streznika ni vec, treba pogledat
	theChosenOne, ok := g.inferenceInfo[referenceID]
	if !ok {
		return nil, status.Error(codes.NotFound, "unknown node")
	}
	return &pb.ServingNodeResponse{
		Node: theChosenOne,
	}, nil
}

func (g *Gateway) Register(ctx context.Context, req *pb.RegisterRequest) (*pb.ClusterState, error) { 
	if req.Node == nil {
		return nil, status.Error(codes.InvalidArgument, "node is required")
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	switch req.Node.Type {
	case 1: 
		id := req.Node.NodeId
		if id == "" {
			return nil, status.Error(codes.InvalidArgument, "node_id is required")
		}
		g.inferenceInfo[id] = req.Node
		g.inferenceLast[id] = time.Now()
		g.hash.AddNode(id)
	case 2: 
		g.storage = req.Node
	default:
		return nil, status.Error(codes.InvalidArgument, "unknown node type")
	}

	nodes := make([]*pb.NodeInfo, 0, len(g.inferenceInfo))
	for _, info := range g.inferenceInfo {
		nodes = append(nodes, info)
	}

	return &pb.ClusterState{Storage: g.storage, InferenceNodes: nodes}, nil
}

const inferenceTTL = 5 * time.Second

// zdej se strezniki brisejo tut ce ne poslejo heartbeat
func (g *Gateway) PruneExpired(now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()

	for nodeID, last := range g.inferenceLast {
		if now.Sub(last) > inferenceTTL {
			delete(g.inferenceInfo, nodeID)
			delete(g.inferenceLast, nodeID)
			g.hash.RemoveNode(nodeID)
		}
	}
}

func (g *Gateway) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.ClusterState, error) {
	id := req.NodeId
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "node is required")
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	now := time.Now()

	_, ok := g.inferenceInfo[req.NodeId]
	if !ok {
		return nil, status.Error(codes.NotFound, "node not registered")
	}	
	
	g.inferenceLast[id] = now

	nodes := make([]*pb.NodeInfo, 0, len(g.inferenceInfo))

	for nodeID := range g.inferenceLast {
		nodeInfo, ok := g.inferenceInfo[nodeID]
		if !ok {
			delete(g.inferenceLast, nodeID)
			g.hash.RemoveNode(nodeID)
			continue
		}

		nodes = append(nodes, nodeInfo)
	}

	return &pb.ClusterState{Storage: g.storage, InferenceNodes: nodes}, nil
}