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
	headerUserID      = "X-User-ID"
	headerAuthd       = "X-Authenticated"
)

// ChatClient calls InternalChatService for conversation management (service-to-service).
type ChatClient struct {
	client     chatv1connect.InternalChatServiceClient
	chatClient chatv1connect.ChatServiceClient
	timeout    time.Duration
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
	chatClient := chatv1connect.NewChatServiceClient(
		httpClient,
		strings.TrimRight(baseURL, "/"),
		connect.WithGRPC(),
	)
	return &ChatClient{
		client:     client,
		chatClient: chatClient,
		timeout:    timeout,
	}
}

// GetOrCreateConversation creates (or retrieves) a direct conversation between two users.
// posterID is the acting user (set via X-User-Id header); quoterID is the other party.
// gigID is optional; when creating a new conversation for a gig, pass it so the conversation is tagged.
// Returns the conversation ID.
func (c *ChatClient) GetOrCreateConversation(ctx context.Context, posterID, quoterID string, gigID string) (string, error) {
	reqMsg := &chatv1.GetOrCreateConversationRequest{OtherUserId: quoterID}
	if gigID != "" {
		reqMsg.GigId = &gigID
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

func (c *ChatClient) UpsertWorkflowProjection(
	ctx context.Context,
	actorID string,
	eventID string,
	projection *chatv1.ConversationWorkflowProjection,
	milestone *chatv1.WorkflowMilestoneEnvelope,
) (*chatv1.UpsertWorkflowProjectionResponse, error) {
	reqMsg := &chatv1.UpsertWorkflowProjectionRequest{
		Projection: projection,
		EventId:    strings.TrimSpace(eventID),
		Milestone:  milestone,
	}
	req := connect.NewRequest(reqMsg)
	req.Header().Set(headerServiceName, serviceName)
	if strings.TrimSpace(actorID) != "" {
		req.Header().Set(headerActingUser, strings.TrimSpace(actorID))
	}
	if projection != nil && strings.TrimSpace(projection.GetViewerId()) != "" {
		req.Header().Set(headerTargetUser, strings.TrimSpace(projection.GetViewerId()))
	}
	if milestone != nil && strings.TrimSpace(milestone.GetVisibleToUserId()) != "" {
		req.Header().Set(headerTargetUser, strings.TrimSpace(milestone.GetVisibleToUserId()))
	}
	resp, err := c.client.UpsertWorkflowProjectionInternal(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("chat internal UpsertWorkflowProjectionInternal: %w", err)
	}
	if resp.Msg == nil {
		return nil, fmt.Errorf("chat internal UpsertWorkflowProjectionInternal: nil message")
	}
	return resp.Msg, nil
}

// InitiateMediaUpload requests a presigned URL in chat-service under user context.
func (c *ChatClient) InitiateMediaUpload(
	ctx context.Context,
	userID string,
	filename string,
	fileSize int64,
	contentType string,
	messageType chatv1.MessageType,
) (*chatv1.InitiateMediaUploadResponse, error) {
	req := connect.NewRequest(&chatv1.InitiateMediaUploadRequest{
		Filename:    filename,
		FileSize:    fileSize,
		ContentType: contentType,
		MessageType: messageType,
	})
	req.Header().Set(headerUserID, userID)
	req.Header().Set(headerAuthd, "true")
	resp, err := c.chatClient.InitiateMediaUpload(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("chat InitiateMediaUpload: %w", err)
	}
	return resp.Msg, nil
}

// ConfirmMediaUpload confirms upload in chat-service under user context.
func (c *ChatClient) ConfirmMediaUpload(
	ctx context.Context,
	userID string,
	uploadID string,
	etag string,
) (*chatv1.ConfirmMediaUploadResponse, error) {
	req := connect.NewRequest(&chatv1.ConfirmMediaUploadRequest{
		UploadId: uploadID,
		Etag:     etag,
	})
	req.Header().Set(headerUserID, userID)
	req.Header().Set(headerAuthd, "true")
	resp, err := c.chatClient.ConfirmMediaUpload(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("chat ConfirmMediaUpload: %w", err)
	}
	return resp.Msg, nil
}
