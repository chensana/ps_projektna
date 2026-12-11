package storage

import (
	"errors"
	"strings"
	"sync"
)

type User struct {
	Id               int64
	Name             string
	Conversation     []Turn
	TokenUsage       TokenUsage
	requestIdToIndex map[string]int64
	sequence         int64
}

type TokenUsage struct {
	PromptTokens int32
	AnswerTokens int32
	TotalTokens  int64
}

type Turn struct {
	RequestId     string
	Sequence      int64
	UserText      string
	AssistantText string
}

type CreateUserRequest struct {
	Name      string
	RequestId string
}

type AppendTurnRequest struct {
	UserId        int64
	RequestId     string
	UserText      string
	AssistantText string
	PromptTokens  int32
	AnswerTokens  int32
}

type Storage struct {
	mu                 sync.RWMutex
	userToId           map[string]int64
	users              map[int64]*User
	nextID             int64
	createUserRequests map[string]int64
}

func NewStorage() *Storage {
	return &Storage{
		userToId:           make(map[string]int64),
		users:              make(map[int64]*User),
		nextID:             0,
		createUserRequests: make(map[string]int64), //maps requestId used in CreateUserRequest to userId
	}
}

var ErrUserNotFound = errors.New("user does not exist")
var ErrUserExists = errors.New("user already exists")
var ErrInvalidRequestID = errors.New("invalid request ID")

func (s *Storage) CreateUser(req CreateUserRequest) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if strings.TrimSpace(req.RequestId) == "" {
		return -1, ErrInvalidRequestID
	}

	if _, ok := s.createUserRequests[req.RequestId]; ok {
		return s.createUserRequests[req.RequestId], nil
	}

	if _, ok := s.userToId[req.Name]; ok {
		return -1, ErrUserExists
	}

	s.nextID = s.nextID + 1
	s.userToId[req.Name] = s.nextID
	s.users[s.nextID] = &User{
		Id:               s.nextID,
		Name:             req.Name,
		requestIdToIndex: make(map[string]int64)}

	s.createUserRequests[req.RequestId] = s.nextID

	return s.nextID, nil
}

func (s *Storage) AppendTurn(req AppendTurnRequest) (Turn, TokenUsage, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if strings.TrimSpace(req.RequestId) == "" {
		return Turn{}, TokenUsage{}, false, ErrInvalidRequestID
	}

	user, ok := s.users[req.UserId]
	if !ok {
		return Turn{}, TokenUsage{}, false, ErrUserNotFound
	}

	index, ok := user.requestIdToIndex[req.RequestId]
	if ok {
		return user.Conversation[index], user.TokenUsage, true, nil
	}

	index = int64(len(user.Conversation))
	user.requestIdToIndex[req.RequestId] = index

	user.sequence = user.sequence + 1
	turn := Turn{
		RequestId:     req.RequestId,
		Sequence:      user.sequence,
		UserText:      req.UserText,
		AssistantText: req.AssistantText}
	user.Conversation = append(user.Conversation, turn)

	user.TokenUsage.PromptTokens += req.PromptTokens
	user.TokenUsage.AnswerTokens += req.AnswerTokens
	user.TokenUsage.TotalTokens += int64(req.AnswerTokens) + int64(req.PromptTokens)

	return user.Conversation[index], user.TokenUsage, false, nil
}

func (s *Storage) ResetConversation(userId int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	user, ok := s.users[userId]
	if !ok {
		return ErrUserNotFound
	}

	user.Conversation = make([]Turn, 0)
	user.requestIdToIndex = make(map[string]int64)
	// FIXME: preveri ali se prompt/answer tokens resetirajo
	user.TokenUsage.PromptTokens = 0
	user.TokenUsage.AnswerTokens = 0

	return nil
}

func (s *Storage) GetHistory(userId int64) ([]Turn, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	user, ok := s.users[userId]
	if !ok {
		return nil, ErrUserNotFound
	}

	turns := make([]Turn, len(user.Conversation))
	copy(turns, user.Conversation)

	return turns, nil
}
