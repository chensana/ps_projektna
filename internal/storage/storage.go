package storage

import (
	"errors"
	"sync"
)

// FIXME: handling of request ids, empty request ids

// FIXME: get and return struct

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

type Storage struct {
	mu       sync.RWMutex
	userToId map[string]int64
	users    map[int64]*User
	nextID   int64
}

func NewStorage() *Storage {
	return &Storage{
		userToId: make(map[string]int64),
		users:    make(map[int64]*User),
		nextID:   0,
	}
}

var UserNotFoundError = errors.New("User does not exist")
var UserExistsError = errors.New("User already exists")

func (s *Storage) CreateUser(name string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.userToId[name]; ok {
		return -1, UserExistsError
	}

	s.nextID = s.nextID + 1
	s.userToId[name] = s.nextID
	s.users[s.nextID] = &User{Id: s.nextID, Name: name, requestIdToIndex: make(map[string]int64)}

	return s.nextID, nil
}

func (s *Storage) AppendTurn(userId int64, requestId string, userText string, assistantText string, promptTokens int32, answerTokens int32) (Turn, TokenUsage, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	user, ok := s.users[userId]
	if !ok {
		return Turn{}, TokenUsage{}, false, UserNotFoundError
	}

	index, ok := user.requestIdToIndex[requestId]
	if ok {
		return user.Conversation[index], user.TokenUsage, true, nil
	}

	index = int64(len(user.Conversation))
	user.requestIdToIndex[requestId] = index

	user.sequence = user.sequence + 1
	turn := Turn{RequestId: requestId, Sequence: user.sequence, UserText: userText, AssistantText: assistantText}
	user.Conversation = append(user.Conversation, turn)

	user.TokenUsage.PromptTokens += promptTokens
	user.TokenUsage.AnswerTokens += answerTokens
	user.TokenUsage.TotalTokens += int64(answerTokens) + int64(promptTokens)

	return user.Conversation[index], user.TokenUsage, false, nil
}

func (s *Storage) ResetConversation(userId int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	user, ok := s.users[userId]
	if !ok {
		return UserNotFoundError
	}

	user.Conversation = make([]Turn, 0)
	user.requestIdToIndex = make(map[string]int64)
	user.TokenUsage.PromptTokens = 0
	user.TokenUsage.AnswerTokens = 0
	user.TokenUsage.TotalTokens = 0

	return nil
}

func (s *Storage) GetHistory(userId int64) ([]Turn, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	user, ok := s.users[userId]
	if !ok {
		return nil, UserNotFoundError
	}

	turns := make([]Turn, len(user.Conversation))
	copy(turns, user.Conversation)

	return turns, nil
}
