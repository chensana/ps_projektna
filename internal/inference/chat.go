package inference

import (
	"context"
	"log"

	pb "klepec/proto/klepec"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// LLMClient je vmesnik za model; prilagodi tip zgodovine glede na klepec.pb.go (npr. *pb.GetHistoryResponse ali []*pb.Turn).
type LLMClient interface {
	Generate(ctx context.Context, history *pb.GetHistoryResponse, userPrompt string) (reply string, promptTokens int32, answerTokens int32, err error)
}

type ChatService struct {
	pb.UnimplementedChatServiceServer
	storage pb.StorageClient
	llm     LLMClient
	nodeID  string
}

func NewChatService(storage pb.StorageClient, llm LLMClient, nodeID string) *ChatService {
	return &ChatService{
		storage: storage,
		llm:     llm,
		nodeID:  nodeID,
	}
}

func (c *ChatService) Connect(req *pb.ConnectRequest, stream grpc.ServerStreamingServer[pb.ConversationEvent]) error {
	if req == nil || req.UserId == 0 {
		return status.Error(codes.InvalidArgument, "user_id is required")
	}

	log.Printf("[%s] client connected: user=%d", c.nodeID, req.UserId)
	<-stream.Context().Done()
	log.Printf("[%s] client disconnected: user=%d", c.nodeID, req.UserId)
	return nil
}

func (c *ChatService) GetHistory(ctx context.Context, req *pb.GetHistoryRequest) (*pb.GetHistoryResponse, error) {
	if req == nil || req.UserId == 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}

	resp, err := c.storage.GetHistory(ctx, req)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get history: %v", err)
	}
	return resp, nil
}

func (c *ChatService) SendMessage(ctx context.Context, req *pb.SendMessageRequest) (*pb.SendMessageResponse, error) {
	if req == nil || req.UserId == 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}

	// 1. Zgodovina za kontekst
	histResp, err := c.storage.GetHistory(ctx, &pb.GetHistoryRequest{
		UserId: req.UserId,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to load history: %v", err)
	}

	// 2. Generiraj odgovor z LLM (prilagodi ime polja za prompt po klepec.pb.go, npr. req.GetMessage() ali req.GetText())
	reply, promptTokens, answerTokens, err := c.llm.Generate(ctx, histResp, req.Text)	
	if err != nil {
		return nil, status.Errorf(codes.Internal, "llm generation failed: %v", err)
	}

	// 3. Zapiši celoten turn v storage (preden se klic vrne)
	appendResp, err := c.storage.AppendTurn(ctx, &pb.AppendTurnRequest{
		UserId:        req.UserId,
		RequestId:     req.RequestId,
		UserText:      req.Text,
		AssistantText: reply,
		PromptTokens:  promptTokens,
		AnswerTokens:  answerTokens,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to append turn: %v", err)
	}

	_ = appendResp
	return &pb.SendMessageResponse{
		Turn:  appendResp.Turn,
		Usage: appendResp.Usage,
	}, nil
}

func (c *ChatService) ResetConversation(ctx context.Context, req *pb.ResetConversationRequest) (*emptypb.Empty, error) {
	if req == nil || req.UserId == 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}

	if _, err := c.storage.ResetConversation(ctx, req); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to reset conversation: %v", err)
	}
	return &emptypb.Empty{}, nil
}