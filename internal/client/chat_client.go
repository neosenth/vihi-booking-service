package client

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/chat/v1/chatv1connect"
)

const (
	headerServiceName = "X-Service-Name"
	headerActingUser  = "X-Acting-User-ID"
	headerTargetUser  = "X-Target-User-ID"
)

// ChatClient calls InternalChatService for conversation management (service-to-service).
type ChatClient struct {
	client  chatv1connect.InternalChatServiceClient
	timeout time.Duration
}

// NewChatClient creates a client for InternalChatService at baseURL.
func NewChatClient(baseURL string, timeout time.Duration) *ChatClient {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := chatv1connect.NewInternalChatServiceClient(
		httpClient,
		strings.TrimRight(baseURL, "/"),
		connect.WithGRPC(),
	)
	return &ChatClient{
		client:  client,
		timeout: timeout,
	}
}

// GetOrCreateConversation creates (or retrieves) a direct conversation between two users.
// posterID is the acting user (set via X-User-Id header); bidderID is the other party.
// jobID is optional; when creating a new conversation for a job, pass it so the conversation is tagged.
// Returns the conversation ID.
func (c *ChatClient) GetOrCreateConversation(ctx context.Context, posterID, bidderID string, jobID string) (string, error) {
	reqMsg := &chatv1.GetOrCreateConversationRequest{OtherUserId: bidderID}
	if jobID != "" {
		reqMsg.JobId = &jobID
	}
	req := connect.NewRequest(reqMsg)
	req.Header().Set(headerServiceName, serviceName)
	req.Header().Set(headerActingUser, posterID)

	resp, err := c.client.GetOrCreateConversationInternal(ctx, req)
	if err != nil {
		return "", fmt.Errorf("chat internal GetOrCreateConversationInternal: %w", err)
	}
	if resp.Msg.Conversation == nil {
		return "", fmt.Errorf("chat internal GetOrCreateConversationInternal: nil conversation")
	}
	return resp.Msg.Conversation.Id, nil
}

// SendTextMessage sends a text message to a specific recipient in a conversation.
func (c *ChatClient) SendTextMessage(ctx context.Context, conversationID, senderID, recipientID, content string) (string, error) {
	req := connect.NewRequest(&chatv1.SendMessageRequest{
		ConversationId: conversationID,
		Content:        content,
		MessageType:    chatv1.MessageType_MESSAGE_TYPE_TEXT,
	})
	req.Header().Set(headerServiceName, serviceName)
	req.Header().Set(headerActingUser, senderID)
	req.Header().Set(headerTargetUser, recipientID)

	resp, err := c.client.SendMessageInternal(ctx, req)
	if err != nil {
		return "", fmt.Errorf("chat internal SendMessageInternal: %w", err)
	}
	if resp.Msg.Message == nil {
		return "", fmt.Errorf("chat internal SendMessageInternal: nil message")
	}
	return resp.Msg.Message.Id, nil
}

// SendSmartMessage sends a job smart message (MESSAGE_TYPE_SMART) into the conversation.
// smartMessageType is the job proto type name (e.g. "job_card", "hire_confirmation").
func (c *ChatClient) SendSmartMessage(ctx context.Context, conversationID, senderID, recipientID, smartMessageType, payloadJSON, jobID string) (string, error) {
	req := connect.NewRequest(&chatv1.SendMessageRequest{
		ConversationId:      conversationID,
		Content:             "", // Optional summary; payload carries the data
		MessageType:         chatv1.MessageType_MESSAGE_TYPE_SMART,
		SmartMessageType:    smartMessageType,
		SmartMessagePayload: payloadJSON,
		JobId:               jobID,
	})
	req.Header().Set(headerServiceName, serviceName)
	req.Header().Set(headerActingUser, senderID)
	req.Header().Set(headerTargetUser, recipientID)

	resp, err := c.client.SendMessageInternal(ctx, req)
	if err != nil {
		return "", fmt.Errorf("chat internal SendMessageInternal (smart): %w", err)
	}
	if resp.Msg.Message == nil {
		return "", fmt.Errorf("chat internal SendMessageInternal (smart): nil message")
	}
	return resp.Msg.Message.Id, nil
}
