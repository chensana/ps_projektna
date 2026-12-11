package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"

	"klepec/internal/storage"
	"klepec/proto/klepec"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func main() {
	pPtr := flag.Int("p", 9876, "port number")
	flag.Parse()

	grpcServer := grpc.NewServer()

	storageServer := NewServerStorage()

	klepec.RegisterStorageServer(grpcServer, storageServer)

	hostName, err := os.Hostname()
	if err != nil {
		panic(err)
	}

	url := fmt.Sprintf(":%v", *pPtr)
	listener, err := net.Listen("tcp", url)
	if err != nil {
		panic(err)
	}
	fmt.Printf("gRPC server listening at %v%v\n", hostName, url)

	if err := grpcServer.Serve(listener); err != nil {
		panic(err)
	}
}

type serverStorage struct {
	klepec.UnimplementedStorageServer
	storage *storage.Storage
}

func NewServerStorage() *serverStorage {
	storage := storage.NewStorage()
	return &serverStorage{storage: storage}
}

func toStatus(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, storage.ErrUserNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, storage.ErrUserExists):
		return status.Error(codes.AlreadyExists, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

func (s *serverStorage) CreateUser(ctx context.Context, in *klepec.CreateUserRequest) (*klepec.User, error) {
	request := storage.CreateUserRequest{
		Name:      in.Name,
		RequestId: in.RequestId,
	}

	userId, err := s.storage.CreateUser(request)
	if err != nil {
		return nil, toStatus(err)
	}

	return &klepec.User{Id: userId, Name: in.Name}, nil
}

func (s *serverStorage) AppendTurn(ctx context.Context, in *klepec.AppendTurnRequest) (*klepec.AppendTurnResponse, error) {
	request := storage.AppendTurnRequest{
		UserId:        in.UserId,
		RequestId:     in.RequestId,
		UserText:      in.UserText,
		AssistantText: in.AssistantText,
		PromptTokens:  in.PromptTokens,
		AnswerTokens:  in.AnswerTokens,
	}

	turnS, tokenUsage, duplicate, err := s.storage.AppendTurn(request)
	if err != nil {
		return nil, toStatus(err)
	}

	turn := &klepec.Turn{
		Seq:           turnS.Sequence,
		UserText:      turnS.UserText,
		AssistantText: turnS.AssistantText}

	usage := &klepec.TokenUsage{
		PromptTokens: tokenUsage.PromptTokens,
		AnswerTokens: tokenUsage.AnswerTokens,
		TotalTokens:  tokenUsage.TotalTokens}

	return &klepec.AppendTurnResponse{Turn: turn, Usage: usage, Duplicate: duplicate}, nil
}

func (s *serverStorage) ResetConversation(ctx context.Context, in *klepec.ResetConversationRequest) (*emptypb.Empty, error) {
	err := s.storage.ResetConversation(in.UserId)
	return &emptypb.Empty{}, toStatus(err)
}

func (s *serverStorage) GetHistory(ctx context.Context, in *klepec.GetHistoryRequest) (*klepec.GetHistoryResponse, error) {
	turns, err := s.storage.GetHistory(in.UserId)
	if err != nil {
		return nil, toStatus(err)
	}

	response := &klepec.GetHistoryResponse{}

	for _, t := range turns {
		response.Turns = append(response.Turns, &klepec.Turn{
			Seq:           t.Sequence,
			UserText:      t.UserText,
			AssistantText: t.AssistantText,
		})
	}

	return response, nil
}
